//! A call gone silent and idle is handed over to be asked about, but not while it polls the log of the job's own work
//! that still lives.

use super::*;

// A silent rule a test's call reaches within a second: its idle share is generous, since a loaded machine
// spends more on starting a process than the policy's share allows.
fn asking(min_ms: i64, window_ms: i64) -> ToolClock {
  ToolClock {
    silent: SilentClock {
      window_ms,
      idle_cpu_percent: 30,
      ..unasked()
    },
    ..clock(min_ms, 60_000, 100)
  }
}

// A wait that polls as a job's does: one line said, then a loop that sleeps and looks for a file that never
// comes, beginning a process on every pass and writing nothing.
const POLLING: &str =
  "echo waiting for the other job to close; until [ -e /nonexistent/closed ]; do sleep 0.1; done";

// The clock looked at every 100 ms for up to `steps` looks, until a call is handed over as silent.
async fn looked_until_silent(
  watch: &mut ToolWatch,
  records: &[Value],
  program: i32,
  began: i64,
  steps: i64,
  said: &mut Vec<String>,
) -> Option<(i64, agency_server::door::tool_clock::SilentCall)> {
  for step in 0..steps {
    let now = began + step * 100;

    said.extend(sentences(watch.look("job-41", records, 0, program, now, &mut NoQuestion).await));

    if let Some(silent) = watch.take_silent() {
      return Some((now, silent));
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
  }

  None
}

#[tokio::test]
async fn a_call_that_polls_with_no_new_output_is_asked_about_and_runs_on() {
  let scratch = tempfile::tempdir().unwrap();
  let program = Program::spawn_writing(POLLING, &scratch.path().join("call.output"));
  let mut watch = ToolWatch::new(asking(200, 400));
  let began = agency_server::now_ms();
  let records = vec![used("t1", POLLING, began)];
  let mut said = vec![];
  let (at, silent) = looked_until_silent(&mut watch, &records, program.pid, began, 30, &mut said)
    .await
    .unwrap_or_else(|| panic!("the polling call was handed over as silent: {said:?}"));

  assert!(at - began <= 2_000, "it is asked about within its window: {}ms", at - began);
  assert_eq!(silent.id, "t1");
  assert!(
    silent.tool.starts_with("Bash echo waiting"),
    "the ask carries the command: {}",
    silent.tool
  );
  assert!(
    silent.tool.contains("sleep 0.1"),
    "the whole command, not the line's cut: {}",
    silent.tool
  );
  assert_eq!(silent.started_at, began, "how long it has run is read from its start");
  assert!(silent.output_changed_at < at, "its output last changed before the window");
  assert_eq!(silent.last_line.as_deref(), Some("waiting for the other job to close"));
  assert!(silent.cpu_percent < 30.0, "its share is under the idle share: {}", silent.cpu_percent);
  assert_eq!(silent.window_ms, 400);
  assert!(
    !said.iter().any(|line| line.contains("cut after")),
    "nothing cuts a call that is asked about: {said:?}"
  );

  // An ask stands with no verdict: the call runs on, and the verdict is looked for on the next read.
  let answered = watch.answer("job-41", "t1", CallVerdict::Waiting, at).await;

  assert!(
    sentences(answered.lines.clone()).iter().any(|line| line.contains("asked about")),
    "the ask is written: {answered:?}"
  );
  assert!(answered.words.is_none());
  tokio::time::sleep(Duration::from_millis(100)).await;
  said.extend(sentences(
    watch.look("job-41", &records, 0, program.pid, at + 100, &mut NoQuestion).await,
  ));

  let polled = watch.take_silent().expect("an ask that stands is looked at again");

  assert_eq!(polled.id, "t1");
  assert!(std::path::Path::new(&format!("/proc/{}", program.pid)).exists(), "the call runs on");
  assert!(
    watch.answer("job-41", "t1", CallVerdict::Waiting, at + 100).await.lines.is_empty(),
    "a verdict looked for again writes no second ask"
  );
}

#[tokio::test]
async fn a_call_whose_output_keeps_growing_is_not_asked_about() {
  let scratch = tempfile::tempdir().unwrap();
  let script = "while :; do echo one more pass; sleep 0.1; done";
  let program = Program::spawn_writing(script, &scratch.path().join("call.output"));
  let mut watch = ToolWatch::new(asking(200, 400));
  let began = agency_server::now_ms();
  let records = vec![used("t1", script, began)];
  let mut said = vec![];

  assert!(
    looked_until_silent(&mut watch, &records, program.pid, began, 15, &mut said)
      .await
      .is_none(),
    "a call writing on every pass is left alone: {said:?}"
  );
  assert!(!said.iter().any(|line| line.contains("cut after")), "and is not cut: {said:?}");
}

#[tokio::test]
async fn a_kept_wait_goes_on_and_is_asked_about_again_once_its_keep_runs_out() {
  let scratch = tempfile::tempdir().unwrap();
  let program = Program::spawn_writing(POLLING, &scratch.path().join("call.output"));
  let mut watch = ToolWatch::new(asking(200, 400));
  let began = agency_server::now_ms();
  let records = vec![used("t1", POLLING, began)];
  let mut said = vec![];
  let (at, _) = looked_until_silent(&mut watch, &records, program.pid, began, 30, &mut said)
    .await
    .expect("the polling call was handed over");

  // The supervisor keeps it, with a time to look again.
  let until = at + 600;
  let kept = watch.answer("job-41", "t1", CallVerdict::Kept(until), at).await;

  assert!(
    sentences(kept.lines.clone())
      .iter()
      .any(|line| line.contains("kept on the supervisor's call")),
    "{kept:?}"
  );

  let mut again = None;

  for step in 1..20 {
    let now = at + step * 100;

    tokio::time::sleep(Duration::from_millis(100)).await;
    said.extend(sentences(watch.look("job-41", &records, 0, program.pid, now, &mut NoQuestion).await));

    if let Some(silent) = watch.take_silent() {
      again = Some((now, silent));

      break;
    }

    assert!(
      std::path::Path::new(&format!("/proc/{}", program.pid)).exists(),
      "the kept call runs on"
    );
  }

  let (again_at, again) = again.expect("still silent and idle, it is asked about again");

  assert!(again_at >= until, "not before its keep runs out: {}ms early", until - again_at);
  assert_eq!(again.last_line.as_deref(), Some("waiting for the other job to close"));

  // A cut stops its processes and gives the words for the send with the supervisor's reason.
  let cut = watch
    .answer("job-41", "t1", CallVerdict::Cut("it waits on another job's close".into()), again_at)
    .await;
  let said = sentences(cut.lines);
  let line = said
    .iter()
    .find(|line| line.contains("cut on the supervisor's call"))
    .expect("the cut line");
  let words = cut.words.expect("the words for the send");

  assert!(words.contains("it waits on another job's close") && words.contains("Bash"), "{words}");
  assert!(gone(pid_of(line)).await, "the cut call's process is gone: {line}");
}

// The clock looked at once at `now` on a moment of the test's own, every process read as it stands.
async fn looked_at(
  watch: &mut ToolWatch,
  records: &[Value],
  program: i32,
  now: i64,
  said: &mut Vec<String>,
) -> Option<agency_server::door::tool_clock::SilentCall> {
  said.extend(sentences(watch.look("job-41", records, 0, program, now, &mut NoQuestion).await));
  watch.take_silent()
}

#[tokio::test]
async fn a_call_polling_the_log_of_the_job_s_own_work_is_asked_about_only_once_that_work_has_ended() {
  let scratch = tempfile::tempdir().unwrap();
  let log = scratch.path().join("check.log").to_string_lossy().into_owned();
  // The job's own work, put in the background before the call: a process of the program's tree, not the
  // call's, holding the log open as a check's output; and the call polling that log, writing nothing.
  let poll = format!("while :; do sleep 0.05; done; cat {log}");
  // The call's record is written before its process starts, as a program writes it: a moment taken once the
  // processes stood would leave the call's own shell older than the call by however long a loaded machine took
  // to show it, past the slack a call's processes are read within.
  let began = agency_server::now_ms();
  let program = Program::spawn_args(&[
    "bash",
    "-c",
    "( exec -a held-log sleep 1000 ) > \"$0\" & bash -c \"$1\" & wait",
    &log,
    &poll,
  ]);
  let writer = started(&program, "held-log 1000").await;
  started(&program, &format!("bash -c {poll}")).await;
  let mut watch = ToolWatch::new(ToolClock {
    in_process_ms: 60_000,
    ..asking(1_000, 2_000)
  });
  let records = vec![used("t1", &poll, began)];
  let mut said = vec![];
  let mut now = began;

  // While the work lives, the call is never asked about, though it writes nothing for many windows.
  while now < began + 10_000 {
    let handed = looked_at(&mut watch, &records, program.pid, now, &mut said).await;

    assert!(handed.is_none(), "a wait on the job's own living work is not asked about: {said:?}");
    now += 250;
  }

  let first_line = said.first().cloned().unwrap_or_default();

  assert!(
    pid_of(&first_line) > 0 && pid_of(&first_line) != writer,
    "the call was watched with processes of its own, the work not among them: {said:?}"
  );

  // Once the work ends, the log stands still: the call is asked about a window after the work was last seen.
  let last_seen = now - 250;

  // SAFETY: a signal sent to the process this test started.
  unsafe {
    libc::kill(writer, libc::SIGKILL);
  }
  assert!(gone(writer).await, "the work ended");

  let mut handed = None;

  while now < last_seen + 6_000 {
    if let Some(silent) = looked_at(&mut watch, &records, program.pid, now, &mut said).await {
      handed = Some((now, silent));

      break;
    }

    now += 250;
  }

  let (handed_at, silent) = handed.unwrap_or_else(|| panic!("the stalled wait was asked about: {said:?}"));

  assert!(
    (last_seen + 2_000..=last_seen + 2_500).contains(&handed_at),
    "asked a window after the work was last seen moving, at {}ms",
    handed_at - last_seen
  );

  // The ask counts its silence from the work, as the clock did, and names the file that work wrote.
  assert_eq!(silent.quiet_since, last_seen);
  assert!(silent.output_changed_at < last_seen, "not from the call's own output");
  assert_eq!(
    silent.work,
    Some(WaitedWork {
      path: log.clone(),
      moved_at: last_seen
    })
  );

  let asked = sentences(watch.answer("job-41", "t1", CallVerdict::Waiting, handed_at).await.lines);
  let silent_for = (handed_at - last_seen) / 1_000;

  assert!(
    asked.iter().any(|line| line.ends_with(&format!("silent and idle for {silent_for}s"))),
    "the ask's line says the silence it was opened by: {asked:?}"
  );
}

// A stall span the test's own moments reach in two seconds.
fn stalling() -> Progress {
  Progress::new(StallClock {
    after_ms: 2_000,
    end_at_rest_ms: i64::MAX / 4,
    end_working_ms: i64::MAX / 4,
    idle_cpu_percent: 30,
    recent: 16,
    lines: 5,
    chars: 300,
  })
}

// The stall changes the watch has handed over since this was last asked.
fn stall_changes(watch: &mut ToolWatch) -> Vec<StallChange> {
  std::iter::from_fn(|| watch.take_stall()).collect()
}

#[tokio::test]
async fn a_wait_on_the_job_s_own_work_that_stands_still_is_told_once_as_a_stall_and_not_while_that_work_writes()
 {
  let scratch = tempfile::tempdir().unwrap();
  let log = scratch.path().join("run-clip.txt").to_string_lossy().into_owned();
  let waiting = "every card it may use is taken; asking again every minute";

  std::fs::write(&log, format!("{waiting}\n")).unwrap();

  // The job's own work in the background, alive and holding its log open, writing nothing more; and the call
  // polling that log, which the call clock holds as a wait on moving work for as long as the writer lives.
  let poll = format!("until rg -q '^exit ' {log}; do sleep 30; done");
  // The call's record is written before its process starts, as a program writes it.
  let began = agency_server::now_ms();
  let program = Program::spawn_args(&[
    "bash",
    "-c",
    "( exec -a held-clip sleep 1000 ) >> \"$0\" & bash -c \"$1\" & wait",
    &log,
    &poll,
  ]);

  started(&program, "held-clip 1000").await;
  started(&program, &format!("bash -c {poll}")).await;

  let mut watch = ToolWatch::stalling(
    ToolClock {
      in_process_ms: 60_000,
      ..asking(1_000, i64::MAX / 4)
    },
    stalling(),
  );
  let records = vec![used("t1", &poll, began)];
  let mut said = vec![];
  let mut changes = vec![];
  let mut now = began;

  while now < began + 10_000 {
    assert!(
      looked_at(&mut watch, &records, program.pid, now, &mut said).await.is_none(),
      "the call clock asks nothing of a wait on living work: {said:?}"
    );
    changes.extend(stall_changes(&mut watch));
    now += 250;
  }

  assert_eq!(changes.len(), 1, "told once however long it stands: {changes:?}");

  let StallChange::Stalled(stall) = &changes[0] else { panic!("a stall: {changes:?}") };

  assert_eq!(stall.since, began, "counted from the record's last line");
  assert!(
    (began + 2_000..began + 2_250).contains(&stall.at),
    "told at the first read past the span, {}ms after",
    stall.at - began
  );
  assert_eq!(stall.waits.len(), 1, "{stall:?}");
  assert!(stall.waits[0].tool.contains(&log), "naming the running command: {stall:?}");
  assert_eq!(stall.waits[0].lines, [waiting], "and the last lines of the log it waits on");

  // The work writes new lines: the send moves, said once, and is not told again while the work goes on.
  let mut changes = vec![];

  for step in 0..40u8 {
    let mut file = std::fs::OpenOptions::new().append(true).open(&log).unwrap();

    let clip = format!("{}{}", char::from(b'a' + step / 26), char::from(b'a' + step % 26));

    writeln!(file, "clip {clip} written").unwrap();
    looked_at(&mut watch, &records, program.pid, now, &mut said).await;
    changes.extend(stall_changes(&mut watch));
    now += 250;
  }

  assert_eq!(changes, [StallChange::Resumed], "{said:?}");
}

// Waits, a bounded while, for a child of `parent` whose command line is `line`.
async fn child_named(parent: i32, line: &str) -> i32 {
  for _ in 0..100 {
    let children =
      std::fs::read_to_string(format!("/proc/{parent}/task/{parent}/children")).unwrap_or_default();

    if let Some(pid) = children.split_whitespace().filter_map(|pid| pid.parse::<i32>().ok()).find(|pid| {
      std::fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|read| read == format!("{line}\0").as_bytes())
    }) {
      return pid;
    }

    tokio::time::sleep(Duration::from_millis(20)).await;
  }

  panic!("no child of {parent} came up as {line}");
}

#[tokio::test]
async fn a_call_waiting_on_the_job_s_question_is_neither_asked_about_nor_stopped_until_a_window_after_it() {
  // A wait that burns nothing and begins no process, as the job's ask does while its question waits.
  let program = Program::spawn(BLOCKED);
  let mut watch = ToolWatch::new(ToolClock {
    stall_ms: 1_000,
    in_process_ms: 60_000,
    ..asking(200, 400)
  });
  let began = agency_server::now_ms();
  let records = vec![used("t1", "cat", began)];
  let mut said = vec![];
  let mut handed = 0;
  let mut now = began;

  child_named(program.pid, "cat").await;

  // While the question waits, the policy answers so on every hand-over: no ask, and no stall cut, though
  // the stall passes several times over.
  while now < began + 4_000 {
    if looked_at(&mut watch, &records, program.pid, now, &mut said).await.is_some() {
      handed += 1;

      let answered = watch.answer("job-41", "t1", CallVerdict::Awaiting(now), now).await;

      assert!(answered.lines.is_empty() && answered.words.is_none(), "nothing is asked: {answered:?}");
    }

    now += 100;
  }

  assert!(handed >= 30, "it is looked at again on every read while it waits: {handed}");
  assert!(
    !said.iter().any(|line| line.contains("cut after")),
    "a wait on the question is not cut: {said:?}"
  );

  // Settled, the question holds the call a window from when it was last seen waiting; then the call is
  // asked about, and the stall from that moment stops it.
  let last_seen = now - 100;
  let mut asked_at = None;
  let mut cut_at = None;

  while now < last_seen + 3_000 && cut_at.is_none() {
    if looked_at(&mut watch, &records, program.pid, now, &mut said).await.is_some() {
      let verdict = if now - last_seen < 400 {
        CallVerdict::Awaiting(last_seen)
      } else {
        asked_at.get_or_insert(now);
        CallVerdict::Waiting
      };

      watch.answer("job-41", "t1", verdict, now).await;
    }

    if said.iter().any(|line| line.contains("cut after")) {
      cut_at = Some(now);
    }

    now += 100;
  }

  let asked_at =
    asked_at.unwrap_or_else(|| panic!("the call was asked about once the question was settled: {said:?}"));
  let cut_at = cut_at.unwrap_or_else(|| panic!("the stalled call was stopped: {said:?}"));

  assert!(
    (last_seen + 400..=last_seen + 500).contains(&asked_at),
    "asked a window after, at {}ms",
    asked_at - last_seen
  );
  assert!(
    (last_seen + 1_000..=last_seen + 1_100).contains(&cut_at),
    "stopped a stall after, at {}ms",
    cut_at - last_seen
  );
}
