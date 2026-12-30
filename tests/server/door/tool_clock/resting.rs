//! The same clock over a round at rest (「A command the round rests on is held to the same clock」): its commands are
//! asked about and their round told as stalled, while nothing at rest is cut and a server the job keeps up is never
//! asked about; and the counts read off a run's log.

use super::*;

// The rest clock looked once at `now`, handing over whatever came silent and idle.
async fn looked_at_rest(
  resting: &mut RestClock,
  program: i32,
  calls: &[RestCall],
  now: i64,
  said: &mut Vec<String>,
) -> Option<SilentCall> {
  said.extend(sentences(resting.look("job-42", program, calls, false, now).await));

  resting.take_silent()
}

/// A round resting on a command that only waits, writing nothing and burning nothing: it is handed over to be
/// asked about within the silent window, named as the background command it is, and nothing about the rest cuts
/// it however long it stands.
#[tokio::test]
async fn a_resting_command_that_writes_nothing_is_asked_about_within_the_window_and_runs_on() {
  let dir = tempfile::tempdir().unwrap();
  let program = with_tasks(dir.path(), &[("brest", "while :; do sleep 5; done")]);
  sleeping(&program, "brest").await;
  let began = agency_server::now_ms();
  let calls = [rested(
    "brest",
    "bmo wait log /tmp/never-printed.log --for READY --timeout 1200",
    Some(began),
  )];
  let mut resting = resting(400, i64::MAX / 4);
  let mut said = vec![];
  let mut now = began;
  let mut handed = None;

  while now < began + 6_000 {
    if let Some(silent) = looked_at_rest(&mut resting, program.pid, &calls, now, &mut said).await {
      handed = Some(silent);

      break;
    }

    now += 100;
  }

  let silent = handed.unwrap_or_else(|| panic!("the resting command was asked about: {said:?}"));

  assert_eq!(silent.id, "rest/brest", "keyed by the task the program runs it under");
  assert!(silent.background, "an ask on it is a background command's, not a working call's");
  assert!(
    silent.tool.contains("wait log"),
    "the ask carries the command it waits on: {}",
    silent.tool
  );
  assert!(silent.work.is_none(), "it waits on no other work of the job's own");
  assert!(
    !task_processes(program.pid, &["brest".to_owned()]).is_empty(),
    "nothing at rest is cut by the clock, only asked about"
  );

  let first = said.first().cloned().unwrap_or_default();

  assert!(pid_of(&first) > 0, "the command's start line names its process: {said:?}");
}

/// A command the round rests on whose record names no moment it was moved is counted from when the clock first
/// sees it, so its start line never reads the epoch's age.
#[tokio::test]
async fn a_resting_command_with_no_moment_of_its_own_is_counted_from_when_the_clock_first_sees_it() {
  let dir = tempfile::tempdir().unwrap();
  let program = with_tasks(dir.path(), &[("bnone", "while :; do sleep 0.2; done")]);

  // The one look reads the command only once its shell stands on its output file.
  sleeping(&program, "bnone").await;

  let now = agency_server::now_ms();
  let calls = [rested("bnone", "bmo job close --then x", None)];
  let mut resting = resting(60_000, i64::MAX / 4);
  // What the rest tells is kept by the run's name, so this test takes one no other test looks under.
  let run = "job-rest-without-a-start";
  let mut said = vec![];

  for at in [now, now + 5_000] {
    said.extend(sentences(resting.look(run, program.pid, &calls, false, at).await));

    let told: Vec<i64> = agency_server::run_waits::rests(run).iter().map(|rest| rest.at).collect();

    assert_eq!(told, [now], "the told start is the first look's at every look");
  }

  let start = said
    .iter()
    .find(|line| line.contains("started pid="))
    .unwrap_or_else(|| panic!("a start line: {said:?}"));

  assert!(start.contains("after 0.0s"), "counted from the first look, not from the epoch: {start}");
}

/// A command the round rests on that waits on the job's own work is left alone while that work lives, however
/// long its own output has stood still, and is asked about a window after that work was last seen: the same
/// reading a wait in the foreground is given.
#[tokio::test]
async fn a_resting_command_whose_awaited_work_moves_is_left_alone_until_that_work_stands_still() {
  let dir = tempfile::tempdir().unwrap();
  std::fs::create_dir_all(dir.path().join("tasks")).unwrap();
  let log = dir.path().join("check.log").to_string_lossy().into_owned();
  let output = dir.path().join("tasks/bwait.output").to_string_lossy().into_owned();
  let wait = format!("until grep -q '^exit ' {log}; do sleep 5; done");
  // The job's own work: a process of the program's tree holding its log open as a check's output. Beside it the
  // command the round rests on, polling that log and writing nothing of its own.
  let script = "( exec -a held-check sleep 1000 ) >> \"$0\" 2>&1 & bash -c \"$1\" > \"$2\" 2>&1 & wait";
  let program = Program::spawn_args(&["bash", "-c", script, &log, wait.as_str(), &output]);

  let writer = started(&program, "held-check 1000").await;
  started(&program, &format!("bash -c {wait}")).await;
  started(&program, "sleep 5").await;

  let began = agency_server::now_ms();
  let calls = [rested("bwait", &wait, Some(began))];
  let mut resting = resting(1_000, i64::MAX / 4);
  let mut said = vec![];
  let mut now = began;

  // While the work lives the command is never handed over, though it writes nothing for many windows.
  while now < began + 5_000 {
    let handed = looked_at_rest(&mut resting, program.pid, &calls, now, &mut said).await;

    assert!(handed.is_none(), "a rest on the job's own living work is not asked about: {said:?}");
    now += 100;
  }

  let last_seen = now - 100;

  // SAFETY: a signal sent to the process this test started.
  unsafe {
    libc::kill(writer, libc::SIGKILL);
  }
  assert!(gone(writer).await, "the job's own work ended");

  let mut handed = None;

  while now < last_seen + 4_000 {
    if let Some(silent) = looked_at_rest(&mut resting, program.pid, &calls, now, &mut said).await {
      handed = Some(silent);

      break;
    }

    now += 100;
  }

  let silent = handed.unwrap_or_else(|| panic!("the still wait was asked about: {said:?}"));

  assert!(silent.background, "asked about as a background command");
  assert_eq!(
    silent.work.as_ref().map(|work| work.path.as_str()),
    Some(log.as_str()),
    "the ask names the file the job's own work wrote"
  );
  assert!(
    silent.quiet_since >= last_seen && silent.quiet_since <= now,
    "its silence counts from the moment that work was last seen moving: {:?}",
    silent.quiet_since
  );
}

/// A command the job merely keeps up — a server holding a port — writes nothing and burns nothing once it is up,
/// and nobody is asked whether to wait on it, while a silent wait beside it in the same round is asked about
/// within its window.
#[tokio::test]
async fn a_resting_command_keeping_a_server_up_is_not_asked_about_while_a_wait_beside_it_is() {
  let dir = tempfile::tempdir().unwrap();
  let serve = "bun -e 'Bun.serve({hostname:\"127.0.0.1\",port:0,fetch(){return new Response(\"ok\")}});console.log(\"serving\")'";
  let program = with_tasks(dir.path(), &[("bserve", serve), ("bwait", "while :; do sleep 5; done")]);
  written(&dir.path().join("tasks/bserve.output"), "serving").await;
  sleeping(&program, "bwait").await;
  let began = agency_server::now_ms();
  let calls = [
    rested("bserve", serve, Some(began)),
    rested("bwait", "bmo wait process 999999 --timeout 900", Some(began)),
  ];
  let mut resting = resting(500, i64::MAX / 4);
  let mut said = vec![];
  let mut now = began;
  let mut asked: Vec<String> = vec![];

  while now < began + 5_000 && !asked.contains(&"rest/bwait".to_owned()) {
    if let Some(silent) = looked_at_rest(&mut resting, program.pid, &calls, now, &mut said).await {
      asked.push(silent.id);
    }

    now += 100;
  }

  assert!(asked.contains(&"rest/bwait".to_owned()), "the silent wait was asked about: {said:?}");
  assert!(
    !asked.contains(&"rest/bserve".to_owned()),
    "the server the job keeps up was never asked about, however still it stood: {said:?}"
  );
  assert!(
    !task_processes(program.pid, &["bserve".to_owned()]).is_empty(),
    "the server stands, unheard of"
  );
}

/// A round resting on a command that makes no progress is told once past the stall span, carrying the command and
/// the last lines of what it wrote, and the telling is let go once the command writes again.
#[tokio::test]
async fn a_resting_round_that_stands_still_is_told_as_stalled_once_and_let_go_when_its_command_writes() {
  let dir = tempfile::tempdir().unwrap();
  let program =
    with_tasks(dir.path(), &[("bstall", "echo 'asking the deployment whether it is up'; sleep 1000")]);
  written(&dir.path().join("tasks/bstall.output"), "asking the deployment").await;
  sleeping(&program, "bstall").await;
  let began = agency_server::now_ms();
  let calls = [rested("bstall", "bmo wait log /tmp/deploy.log --for live --timeout 900", Some(began))];
  let mut resting = resting(i64::MAX / 4, 600);
  let mut said = vec![];
  let mut now = began;
  let mut changes: Vec<StallChange> = vec![];

  while now < began + 5_000 && changes.is_empty() {
    resting.note_records(&[], 0, now);

    said.extend(sentences(resting.look("job-42", program.pid, &calls, false, now).await));
    changes.extend(std::iter::from_fn(|| resting.take_stall()));
    now += 100;
  }

  assert_eq!(changes.len(), 1, "one telling of the stall: {changes:?}");

  let StallChange::Stalled(stall) = &changes[0] else {
    panic!("the stall first: {changes:?}")
  };

  assert_eq!(stall.waits.len(), 1, "it waits on the one command: {:?}", stall.waits);
  assert!(
    stall.waits[0].tool.contains("bmo wait log"),
    "named by its command: {:?}",
    stall.waits[0]
  );
  assert!(
    stall.waits[0].lines.iter().any(|line| line.contains("asking the deployment")),
    "carrying the last lines of what the command wrote: {:?}",
    stall.waits[0].lines
  );
  assert!(stall.at - stall.since >= 600, "not before its span: {stall:?}");

  // Told once: it stands still for five more spans and is told no second time.
  for _ in 0..30 {
    now += 100;
    resting.note_records(&[], 0, now);
    resting.look("job-42", program.pid, &calls, false, now).await;

    assert!(resting.take_stall().is_none(), "no second telling while it stands still");
  }

  // The command writes: the round moved, and the standing telling is let go.
  let output = dir.path().join("tasks/bstall.output");

  writeln!(
    std::fs::OpenOptions::new().append(true).open(&output).unwrap(),
    "the deployment answered: 12 passing"
  )
  .unwrap();

  let mut resumed = None;

  while now < began + 12_000 && resumed.is_none() {
    now += 100;
    resting.note_records(&[], 0, now);
    resting.look("job-42", program.pid, &calls, false, now).await;
    resumed = resting.take_stall();
  }

  assert_eq!(resumed, Some(StallChange::Resumed), "the round's move after its stall");
}

/// What the run's own log says is read off the summary lines the lab's runners print, over one shape alone: a
/// suite log holds the lines of the runners it wrapped beside its own, and the runner the log ends under is the
/// one whose counts stand. Where a log prints none of these shapes nothing is said of counts, which is no claim
/// that nothing failed.
#[test]
fn the_counts_of_a_run_are_read_off_the_summary_lines_of_its_own_runner() {
  use agency_server::door::tool_clock::runlog::counts_in;

  let cargo = [
    "running 2228 tests".to_owned(),
    "test result: ok. 2228 passed; 0 failed; 0 ignored".to_owned(),
  ];
  assert_eq!(
    counts_in(&cargo),
    Some(Counts {
      passed: 2228,
      failed: 0
    })
  );

  // One workspace run prints a line per test target: the counts add up over them.
  let workspace = [
    "test result: ok. 122 passed; 0 failed; 0 ignored".to_owned(),
    "test result: FAILED. 12 passed; 1 failed; 0 ignored".to_owned(),
  ];
  assert_eq!(
    counts_in(&workspace),
    Some(Counts {
      passed: 134,
      failed: 1
    })
  );

  let bun = ["3 files".to_owned(), "41 pass".to_owned(), "1 fail".to_owned()];
  assert_eq!(
    counts_in(&bun),
    Some(Counts {
      passed: 41,
      failed: 1
    })
  );

  let suite = ["95 files: 95 ok, 0 failed".to_owned()];
  assert_eq!(
    counts_in(&suite),
    Some(Counts {
      passed: 95,
      failed: 0
    })
  );

  // A suite log wrapping a bun run: the shape whose last line stands furthest down is the one the log ends under.
  let wrapped = ["41 pass".to_owned(), "1 fail".to_owned(), "95 files: 95 ok, 0 failed".to_owned()];
  assert_eq!(
    counts_in(&wrapped),
    Some(Counts {
      passed: 95,
      failed: 0
    })
  );

  let plain = ["Compiling agency v0.1".to_owned(), "Finished in 4.2s".to_owned()];
  assert_eq!(counts_in(&plain), None, "a runner printing no counts is not one with nothing failing");
}

/// A command the round rests on is told by the log its output really reaches rather than the file its program
/// kept for the task: a runner writes a log of its own, and what it counted is what says the run is only failing.
/// Such a command is handed over once over the rest, before its run ends, since a round resting on it is no
/// stalled round and nothing else reads its counts.
#[tokio::test]
async fn a_resting_command_whose_own_log_keeps_failing_is_handed_once_with_that_log() {
  let dir = tempfile::tempdir().unwrap();
  let log = dir.path().join("cargo-run.log");
  let script = format!(
    "exec 3>{}; printf 'test result: FAILED. 122 passed; 1 failed; 0 ignored\\n' >&3; sleep 1000",
    log.display()
  );
  let program = with_tasks(dir.path(), &[("bfail", &script)]);
  written(&log, "1 failed").await;
  sleeping(&program, "bfail").await;
  let began = agency_server::now_ms();
  let calls = [rested("bfail", "bmo-testbed cargo test --workspace", Some(began))];
  let mut resting = resting(i64::MAX / 4, i64::MAX / 4);
  let mut handed = None;
  let mut now = began;

  for _ in 0..60 {
    resting.look("job-42", program.pid, &calls, false, now).await;

    if let Some(one) = resting.take_failing() {
      handed = Some(one);

      break;
    }

    now += 100;
  }

  let one = handed.expect("a run whose own log counts failures is handed over before it ends");

  assert_eq!(one.task, "bfail", "named by the task the program runs it under");
  assert!(
    one.log.path.ends_with("cargo-run.log"),
    "the runner's own log, not the task's file: {:?}",
    one.log.path
  );
  assert_eq!(
    one.log.counts,
    Some(Counts {
      passed: 122,
      failed: 1
    })
  );
  assert!(
    one.log.lines.iter().any(|line| line.contains("1 failed")),
    "its last lines: {:?}",
    one.log.lines
  );

  // Handed once over the rest, however far the run goes on failing.
  for _ in 0..10 {
    now += 100;
    resting.look("job-42", program.pid, &calls, false, now).await;

    assert!(resting.take_failing().is_none(), "the same command is handed over once");
  }

  let gone = resting.take_silent().is_none();

  assert!(gone, "a run whose log grows is not silent, and is asked about by nobody");
}

/// A cut on the ask is the only thing that ends a resting command: its processes are stopped, the words for the
/// resting program say the road it was cut on, and the clock's line keeps the reason.
#[tokio::test]
async fn a_cut_on_a_resting_command_stops_its_processes_and_says_the_resting_road() {
  let dir = tempfile::tempdir().unwrap();
  let program = with_tasks(dir.path(), &[("bcut", "while :; do sleep 5; done")]);
  sleeping(&program, "bcut").await;
  let began = agency_server::now_ms();
  let calls = [rested(
    "bcut",
    "bmo wait log /tmp/never-printed.log --for READY --timeout 1200",
    Some(began),
  )];
  let mut resting = resting(400, i64::MAX / 4);
  let mut said = vec![];
  let mut now = began;
  let mut handed = None;

  while now < began + 6_000 {
    if let Some(silent) = looked_at_rest(&mut resting, program.pid, &calls, now, &mut said).await {
      handed = Some(silent);

      break;
    }

    now += 100;
  }

  let silent = handed.unwrap_or_else(|| panic!("the resting command was asked about: {said:?}"));
  let answered = resting
    .answer(
      "job-42",
      &silent.id,
      CallVerdict::Cut("the line it waits for is never going to be printed".to_owned()),
      now,
    )
    .await;
  let words = answered.words.unwrap_or_default();

  assert!(words.starts_with("Your background command"), "the resting road's words: {words}");
  assert!(
    words.contains("read what it wrote"),
    "they send the program to its own command: {words}"
  );
  assert!(
    task_processes(program.pid, &["bcut".to_owned()]).is_empty(),
    "its processes were stopped"
  );

  let lines = sentences(answered.lines);

  assert!(
    lines.iter().any(|line| line.contains("cut on the supervisor's call")),
    "the clock's line says who cut it: {lines:?}"
  );
}
