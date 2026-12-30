//! A run's tool calls held to a clock (docs/agent-control.md, 「A run's tool calls are held to a clock」). The
//! lines the watcher writes name the call, its pid, its duration and its outcome.

mod background;
mod cuts;
mod door_sends;
mod ended;
mod resting;
mod silence;

use std::collections::BTreeMap;
use std::io::Write as _;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agency_jobs::job_checks::{Checkouts, Ledger};
use agency_server::door::execution::Identity;
use agency_server::door::looks::GoneConfirm;
use agency_server::door::resident::{Ending, ResidentRun, Seat, Timings, Watch};
use agency_server::door::stall::{Progress, StallChange, StallClock};
use agency_server::door::stand::Interrupt;
use agency_server::door::tool_clock::{
  BackgroundCall, BackgroundClock, CallVerdict, Counts, NoQuestion, Owns, QuestionWait, RestCall,
  RestClock, SilentCall, SilentClock, ToolClock, WaitedWork, Watch as ToolWatch, end_processes,
  task_processes,
};
use agency_server::job_run::claude::send::work_clocks;
use agency_server::places::Ground;
use agent_session::JobMark;
use harness_providers::Machine;
use harness_providers::claude_code::ClaudeCode;
use run_log::notes::ClockNote;
use serde_json::{Value, json};

use crate::support::common;
use crate::support::common::Scratch;
use crate::support::common::herdr::HerdrModel;
use crate::support::program::child_runs;

// A program of the test's own, in a process group of its own so every process it starts is taken down with
// it.
struct Program {
  child: Child,
  pid: i32,
}

impl Program {
  fn spawn(script: &str) -> Self {
    Self::spawn_args(&["bash", "-c", script])
  }

  fn spawn_args(args: &[&str]) -> Self {
    let child = Command::new(args[0])
      .args(&args[1..])
      .process_group(0)
      .stdin(Stdio::null())
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .unwrap();
    let pid = child.id() as i32;

    Self { child, pid }
  }

  // A program making a shell call as the send's program makes one: the call a shell of its own under it,
  // its standard output and standard error on a file of its own.
  fn spawn_writing(script: &str, output: &Path) -> Self {
    let file = std::fs::File::create(output).unwrap();
    let child = Command::new("bash")
      .args(["-c", "bash -c \"$0\" & wait", script])
      .process_group(0)
      .stdin(Stdio::null())
      .stdout(file.try_clone().unwrap())
      .stderr(file)
      .spawn()
      .unwrap();
    let pid = child.id() as i32;

    Self { child, pid }
  }
}

impl Drop for Program {
  fn drop(&mut self) {
    // SAFETY: a signal sent to the process group this test started.
    unsafe {
      libc::kill(-self.pid, libc::SIGKILL);
    }

    let _ = self.child.wait();
  }
}

fn clock(min_ms: i64, stall_ms: i64, stop_stall_ms: i64) -> ToolClock {
  ToolClock {
    min_ms,
    stall_ms,
    look_ms: 20,
    in_process_ms: 400,
    in_process_grace_ms: 2_000,
    in_process_cut: "The tool call {tool} was cut after {seconds} seconds; go on without it.".to_owned(),
    in_process_grace_cut: "cut at its bound after a tool call did not take its cut".to_owned(),
    log_after_ms: 100,
    still_every_ms: 100,
    stop_stall_ms,
    stop_bound_ms: 5_000,
    silent: unasked(),
  }
}

// A silent rule whose window no test's call reaches, for the tests of the first rule.
fn unasked() -> SilentClock {
  SilentClock {
    window_ms: i64::MAX / 4,
    idle_cpu_percent: 5,
    ask_chars: 400,
    cut: "The tool call {tool} was cut on the supervisor's call after {seconds} seconds: {why}.".to_owned(),
    cut_background: "Your background command {tool} was cut: {why}. Go on, read what it wrote.".to_owned(),
  }
}

fn stamp(ms: i64) -> String {
  chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms).unwrap().to_rfc3339()
}

fn used(id: &str, command: &str, at: i64) -> Value {
  json!({
    "type": "assistant", "timestamp": stamp(at),
    "message": { "content": [
      { "type": "tool_use", "id": id, "name": "Bash", "input": { "command": command } }
    ] }
  })
}

fn pid_of(line: &str) -> i32 {
  line
    .split("pid=")
    .nth(1)
    .and_then(|rest| rest.split_whitespace().next())
    .and_then(|pid| pid.parse().ok())
    .unwrap_or(0)
}

// The longest a test waits on a condition before it fails; a wait ends as soon as its condition holds.
const PATIENCE: Duration = Duration::from_secs(30);

async fn until(what: &str, mut holds: impl FnMut() -> bool) {
  let began = Instant::now();

  while !holds() {
    assert!(began.elapsed() < PATIENCE, "waited in vain: {what}");
    tokio::time::sleep(Duration::from_millis(10)).await;
  }
}

// Waits until what `read` measures has grown by `by` since this was called.
async fn grows(what: &str, by: u64, read: impl Fn() -> u64) {
  let from = read();

  until(what, || read() >= from + by).await;
}

async fn written(path: &Path, text: &str) {
  until(&format!("{text} in {}", path.display()), || {
    std::fs::read_to_string(path).is_ok_and(|held| held.contains(text))
  })
  .await;
}

fn size_of(path: &Path) -> u64 {
  std::fs::metadata(path).map_or(0, |meta| meta.len())
}

// How long a process has run and how long it has waited for a processor, in nanoseconds.
fn processor_ns(pid: i32) -> (u64, u64) {
  let line = std::fs::read_to_string(format!("/proc/{pid}/schedstat")).unwrap_or_default();
  let mut fields = line.split_whitespace().map(|field| field.parse().unwrap_or(0));

  (fields.next().unwrap_or(0), fields.next().unwrap_or(0))
}

async fn gone(pid: i32) -> bool {
  let began = Instant::now();

  while Path::new(&format!("/proc/{pid}")).exists() {
    if began.elapsed() >= PATIENCE {
      return false;
    }

    tokio::time::sleep(Duration::from_millis(10)).await;
  }

  true
}

// A child of the program blocked reading a pipe nothing writes to: the script opens a fifo read-write and
// hands it to `cat`, which then waits on a read that never comes.
const BLOCKED: &str = "f=$(mktemp -u); mkfifo \"$f\"; exec 3<>\"$f\"; cat <&3";

// The processes of the program's own tree whose command line is `line`. The tree is the program's process group:
// another run of the suite on the machine starts processes of the same command lines, which are not this test's.
fn running(program: &Program, line: &str) -> Vec<i32> {
  let Ok(all) = procfs::process::all_processes() else { return vec![] };

  all
    .flatten()
    .filter(|process| process.stat().is_ok_and(|stat| stat.pgrp == program.pid))
    .filter(|process| process.cmdline().is_ok_and(|args| args.join(" ") == line))
    .map(|process| process.pid)
    .collect()
}

// Waits for the program's process whose command line is `line`.
async fn started(program: &Program, line: &str) -> i32 {
  let mut found = None;

  until(&format!("a process came up as {line}"), || {
    found = running(program, line).first().copied();
    found.is_some()
  })
  .await;

  found.unwrap()
}

// Waits until a `sleep` of the task's own shell is asleep, so none of its starting is read as the command moving.
async fn sleeping(program: &Program, task: &str) {
  until(&format!("the sleep of {task} is up"), || {
    task_processes(program.pid, &[task.to_owned()]).into_iter().any(|pid| {
      procfs::process::Process::new(pid)
        .and_then(|process| process.stat())
        .is_ok_and(|stat| stat.comm == "sleep" && stat.state == 'S')
    })
  })
  .await;
}

// The sentences a watcher's notes read as.
fn sentences(notes: Vec<ClockNote>) -> Vec<String> {
  notes.iter().map(ClockNote::sentence).collect()
}

fn with_tasks(dir: &Path, tasks: &[(&str, &str)]) -> Program {
  std::fs::create_dir_all(dir.join("tasks")).unwrap();

  let shells: String = tasks
    .iter()
    .map(|(task, script)| format!("( {script} ) >{}/tasks/{task}.output 2>&1 & ", dir.display()))
    .collect();

  Program::spawn(&format!("{shells} sleep 1000 & wait"))
}

// A round's commands read at rest, held to the same clock as a call the send works (docs/agent-control.md,
// 「A command the round rests on is held to the same clock」). The window and the span are the test's own, so a
// second or two of the machine's clock carries a whole rule.
fn resting_clock(window_ms: i64) -> ToolClock {
  ToolClock {
    min_ms: 0,
    silent: SilentClock {
      window_ms,
      ..unasked()
    },
    ..clock(0, i64::MAX / 4, 0)
  }
}

fn resting(window_ms: i64, after_ms: i64) -> RestClock {
  RestClock::taken_up(
    resting_clock(window_ms),
    StallClock {
      after_ms,
      end_at_rest_ms: i64::MAX / 4,
      end_working_ms: i64::MAX / 4,
      idle_cpu_percent: 30,
      recent: 16,
      lines: 5,
      chars: 300,
    },
  )
}

fn rested(task: &str, command: &str, at: Option<i64>) -> RestCall {
  RestCall {
    task: task.to_owned(),
    command: command.to_owned(),
    description: None,
    started_at: at,
  }
}
