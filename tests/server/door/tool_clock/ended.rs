//! A command that ended, handed over with its outcome.

use super::*;

// A shell call's answer carrying text, as the record holds one.
fn answered_with(id: &str, at: i64, is_error: bool, text: &str) -> Value {
  json!({
    "type": "user", "timestamp": stamp(at),
    "message": { "content": [
      { "type": "tool_result", "tool_use_id": id, "is_error": is_error, "content": text }
    ] }
  })
}

/// A shell command of the send that came to its end is handed over with its whole command line, whether its
/// program counted it an error and what its runner counted in its answer, for the job's record of its checks.
#[tokio::test]
async fn a_shell_command_that_ended_is_handed_over_with_its_outcome_and_the_runners_counts() {
  let mut watch = ToolWatch::new(clock(60_000, 60_000, 100));
  let began = agency_server::now_ms();
  let command = "bmo-testbed cargo test -p agency-server 2>&1 | tail -20";
  let mut records = vec![used("t1", command, began)];

  watch
    .look("job-41", &records, 0, std::process::id() as i32, began + 100, &mut NoQuestion)
    .await;
  assert!(watch.take_finished().is_none(), "a call still open has not ended");

  records.push(answered_with(
    "t1",
    began + 900,
    true,
    "running 3 tests\ntest result: FAILED. 120 passed; 2 failed; 0 ignored; 0 measured\n",
  ));
  watch
    .look("job-41", &records, 0, std::process::id() as i32, began + 1_000, &mut NoQuestion)
    .await;

  let done = watch.take_finished().expect("the ended command is handed over");

  assert_eq!(done.command, command, "the whole line, not the line the log cuts");
  assert_eq!((done.rested, done.errored), (false, Some(true)));
  assert_eq!(
    done.counts,
    Some(Counts {
      passed: 120,
      failed: 2
    })
  );
  assert!(done.failed() && !done.passed());
  assert!(watch.take_finished().is_none(), "handed over once");

  // A command with no tool of a shell's name is no command.
  let plain = [
    json!({ "type": "assistant", "timestamp": stamp(began), "message": { "content": [
      { "type": "tool_use", "id": "t2", "name": "Read", "input": { "file_path": "/tmp/x" } }
    ] } }),
    answered_with("t2", began + 10, false, "text"),
  ];
  let mut other = ToolWatch::new(clock(60_000, 60_000, 100));

  other
    .look("job-41", &plain[..1], 0, std::process::id() as i32, began + 5, &mut NoQuestion)
    .await;
  other
    .look("job-41", &plain, 0, std::process::id() as i32, began + 20, &mut NoQuestion)
    .await;
  assert!(other.take_finished().is_none());
}

/// A command the round rested on is read once more as its call retires: a runner prints its summary as it ends,
/// after the last look found its processes standing, so the counts the looks kept are those of a run still going.
/// Its outcome is what its log counted, since the program's own notice of it holds no exit status.
#[tokio::test]
async fn a_rested_command_that_ended_is_handed_over_with_what_its_log_counted_at_the_end() {
  let dir = tempfile::tempdir().unwrap();
  let log = dir.path().join("browser-run.log");
  let script = format!("exec 3>{}; printf 'running the suite\\n' >&3; sleep 1000", log.display());
  let program = with_tasks(dir.path(), &[("bbrowser", &script)]);
  written(&log, "running the suite").await;
  let began = agency_server::now_ms();
  let calls = [rested("bbrowser", "bmo-testbed bun test tests/browser/todo.test.ts", Some(began))];
  let mut resting = resting(i64::MAX / 4, i64::MAX / 4);
  let mut now = began;

  for _ in 0..30 {
    resting.look("job-42", program.pid, &calls, false, now).await;
    now += 100;
  }

  assert!(resting.take_finished().is_none(), "a command still going has not ended");

  std::fs::OpenOptions::new()
    .append(true)
    .open(&log)
    .and_then(|mut file| file.write_all(b"0 pass\n2 fail\n"))
    .unwrap();

  resting.retire(&[], now + 100);

  let done = resting.take_finished().expect("the retired command is handed over");

  assert_eq!(done.command, "bmo-testbed bun test tests/browser/todo.test.ts");
  assert_eq!((done.rested, done.errored), (true, None));
  assert_eq!(
    done.counts,
    Some(Counts {
      passed: 0,
      failed: 2
    })
  );
  assert!(done.failed());
}

/// A command answered with the program's launch into the background has not ended: its answer is no pass, so the
/// call is handed over by neither of the two ways a launch is worded, and what it ran is handed over where the
/// round rests on it.
#[tokio::test]
async fn a_command_answered_with_its_launch_into_the_background_is_not_handed_over_as_ended() {
  let began = agency_server::now_ms();
  let program = std::process::id() as i32;

  for (id, text) in [
    (
      "t1",
      "Command running in background with ID: bk4n8. Output is being written to: /tmp/tasks/bk4n8.output",
    ),
    (
      "t2",
      "running 3 tests\nCommand `bmo-testbed cargo test` was moved to the background (ID: bm3x1)\n",
    ),
  ] {
    let mut watch = ToolWatch::new(clock(60_000, 60_000, 100));
    let mut records = vec![used(id, "bmo-testbed cargo test -p agency-server", began)];

    watch.look("job-43", &records, 0, program, began + 100, &mut NoQuestion).await;
    records.push(answered_with(id, began + 200, false, text));
    watch.look("job-43", &records, 0, program, began + 300, &mut NoQuestion).await;

    assert!(watch.take_finished().is_none(), "a launch is no end: {text}");
  }
}

/// A job that sends its test run to the background, rests while it fails and sends it again, over a checkout it
/// never changes, is marked at the fifth failed run: each send hands over nothing, and each run is handed over
/// once, when the round no longer rests on it, with what its log counted.
#[tokio::test]
async fn a_check_sent_to_the_background_and_failing_each_time_marks_the_job() {
  const MINUTE: i64 = 60_000;

  let dir = tempfile::tempdir().unwrap();
  let command = "bmo-testbed bun test tests/browser/todo.test.ts";
  let tasks: Vec<(String, String)> = (0..5)
    .map(|round| {
      (
        format!("bround{round}"),
        format!(
          "exec 3>{}/round{round}.log; printf 'running the suite\\n' >&3; sleep 1000",
          dir.path().display()
        ),
      )
    })
    .collect();
  let program = with_tasks(
    dir.path(),
    &tasks.iter().map(|(task, script)| (task.as_str(), script.as_str())).collect::<Vec<_>>(),
  );
  for round in 0..5 {
    written(&dir.path().join(format!("round{round}.log")), "running the suite").await;
  }

  let began = agency_server::now_ms();
  let still = Checkouts {
    print: "one".to_owned(),
    changed_at: began,
    stood: vec![],
  };
  let mut ledger = Ledger::default();
  let mut watch = ToolWatch::new(clock(60_000, 60_000, 100));
  let mut resting = resting(i64::MAX / 4, i64::MAX / 4);
  let mut marked = vec![];

  for round in 0..5_i64 {
    let sent = began + round * 3 * MINUTE;
    let id = format!("send{round}");
    let task = format!("bround{round}");
    let calls = [rested(&task, command, Some(sent))];
    let mut records = vec![used(&id, command, sent)];

    watch.look("job-44", &records, 0, program.pid, sent + 100, &mut NoQuestion).await;
    records.push(answered_with(
      &id,
      sent + 200,
      false,
      &format!(
        "Command running in background with ID: {task}. Output is being written to: /tmp/{task}.output"
      ),
    ));
    watch.look("job-44", &records, 0, program.pid, sent + 300, &mut NoQuestion).await;
    assert!(watch.take_finished().is_none(), "the send of round {round} is no run that ended");

    let mut now = sent + 400;

    for _ in 0..30 {
      resting.look("job-44", program.pid, &calls, false, now).await;
      now += 100;
    }

    std::fs::OpenOptions::new()
      .append(true)
      .open(dir.path().join(format!("round{round}.log")))
      .and_then(|mut file| file.write_all(b"0 pass\n2 fail\n"))
      .unwrap();

    resting.retire(&[], now);

    let done = resting
      .take_finished()
      .expect("the run is handed over when the round no longer rests on it");

    assert!(done.failed(), "round {round}: {done:?}");
    marked.push(ledger.record(&done, &still).marked);
  }

  assert!(marked[..4].iter().all(Option::is_none), "four failed runs mark nothing: {marked:?}");
  assert_eq!(
    marked[4].as_ref().map(|looping| looping.runs),
    Some(5),
    "the fifth marks the job: {marked:?}"
  );
}
