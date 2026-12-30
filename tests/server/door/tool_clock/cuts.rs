//! A call blocked on a pipe nothing writes to is cut after it stops burning processor time, a call that keeps burning
//! it is left alone, a blocked call waiting on the job's own question runs on, and a stop cuts a blocked call so its
//! words can be read.

use super::*;

// The job's own question still waiting, counting how often it is read.
struct QuestionWaits {
  read: usize,
}

impl QuestionWait for QuestionWaits {
  async fn waits_on_question(&mut self, _call: &str) -> bool {
    self.read += 1;

    true
  }
}

fn answered(id: &str, at: i64, is_error: bool) -> Value {
  json!({
    "type": "user", "timestamp": stamp(at),
    "message": { "content": [
      { "type": "tool_result", "tool_use_id": id, "is_error": is_error, "content": "killed" }
    ] }
  })
}

#[tokio::test]
async fn a_call_blocked_on_a_pipe_is_cut_and_its_lines_carry_the_pid_and_duration() {
  let program = Program::spawn(BLOCKED);
  let mut watch = ToolWatch::new(clock(300, 400, 100));
  let began = agency_server::now_ms();
  let mut records = vec![used("t1", "cat", began)];
  let mut said = vec![];
  let mut cut = None;

  child_runs(program.pid, "cat").await;

  for step in 0..40 {
    let now = began + step * 100;

    said.extend(sentences(watch.look("job-41", &records, 0, program.pid, now, &mut NoQuestion).await));

    if said.iter().any(|line| line.contains("cut after")) {
      cut = Some(now);

      break;
    }
  }

  let cut = cut.unwrap_or_else(|| panic!("the blocked call was cut within its clock: {said:?}"));

  assert!(cut - began <= 4_000, "the cut is bounded: {}ms", cut - began);

  let start = said.iter().find(|line| line.contains("started pid=")).expect("a start line");
  let still = said.iter().find(|line| line.contains("still running")).expect("a still-running line");
  let cut_line = said.iter().find(|line| line.contains("cut after")).unwrap();

  assert!(
    start.contains("tool Bash") && start.contains("cat"),
    "the start names the call: {start}"
  );
  assert!(pid_of(start) > 1, "the start carries its pid: {start}");
  assert!(still.contains("pid="), "the still-running line carries its pid: {still}");
  assert!(cut_line.contains("pid="), "the cut line carries its pid: {cut_line}");
  assert!(gone(pid_of(cut_line)).await, "the call's process is gone");

  // The harness reports the killed call to the model, and its end is written with its duration and outcome.
  records.push(answered("t1", began + 2_000, true));
  said.extend(sentences(
    watch.look("job-41", &records, 0, program.pid, began + 2_000, &mut NoQuestion).await,
  ));

  let end = said.iter().find(|line| line.contains("ended pid=")).expect("an end line");

  assert!(end.contains("after 2.0s: failed"), "the end names its duration and outcome: {end}");
  assert!(pid_of(end) > 1, "the end carries its pid: {end}");
}

#[tokio::test]
async fn a_call_that_keeps_burning_processor_is_not_cut() {
  let began = agency_server::now_ms();
  let program = Program::spawn("bash -c 'while :; do :; done' & wait");
  let burner = started(&program, "bash -c while :; do :; done").await;
  let mut watch = ToolWatch::new(clock(200, 200, 100));
  let records = vec![used("t1", "loop", began)];
  let mut said = vec![];

  for step in 0..15 {
    said.extend(sentences(
      watch
        .look("job-41", &records, 0, program.pid, began + step * 100, &mut NoQuestion)
        .await,
    ));
    grows("the call burns processor", 20_000_000, || processor_ns(burner).0).await;
  }

  assert!(
    !said.iter().any(|line| line.contains("cut after")),
    "a working call is left to finish: {said:?}"
  );
  assert!(said.iter().any(|line| line.contains("still running")), "it is still reported: {said:?}");
}

// A check waiting on a step run on another machine: its processes here burn next to nothing and begin
// none, but it writes a waiting line every so often. The shell's own `read` with a timeout on a fifo nothing
// writes to stands in for the wait, so no pass begins a process.
const SAYS_IT_WAITS: &str = "f=$(mktemp -u); mkfifo \"$f\"; exec 3<>\"$f\"; rm \"$f\"; \
  while :; do echo still waiting for the placed step; read -t 0.15 -u 3; done";

#[tokio::test]
async fn a_call_whose_output_keeps_growing_is_not_cut_for_its_stall() {
  let scratch = tempfile::tempdir().unwrap();
  let output = scratch.path().join("call.output");
  let began = agency_server::now_ms();
  let program = Program::spawn_writing(SAYS_IT_WAITS, &output);
  written(&output, "still waiting").await;
  let mut watch = ToolWatch::new(clock(200, 400, 100));
  let records = vec![used("t1", SAYS_IT_WAITS, began)];
  let mut said = vec![];

  for step in 0..15 {
    said.extend(sentences(
      watch
        .look("job-41", &records, 0, program.pid, began + step * 100, &mut NoQuestion)
        .await,
    ));
    grows("the call says it waits", 1, || size_of(&output)).await;
  }

  assert!(
    !said.iter().any(|line| line.contains("cut after")),
    "a call whose output grows is left to finish: {said:?}"
  );
  assert!(said.iter().any(|line| line.contains("still running")), "it is still reported: {said:?}");
}

// A call waiting inside the program with no process of its own: the program has no children, so its
// call owns no tree. Past the call's own bound it is cut, and the words that end it are handed out.
#[tokio::test]
async fn a_call_with_no_process_of_its_own_is_cut_at_its_in_process_bound() {
  let program = Program::spawn("exec sleep 100000");
  let mut watch = ToolWatch::new(clock(300, 400, 100));
  let began = agency_server::now_ms();
  let mut records = vec![json!({
    "type": "assistant", "timestamp": stamp(began),
    "message": { "content": [
      { "type": "tool_use", "id": "t1", "name": "WebFetch", "input": { "url": "https://example.invalid/" } }
    ] }
  })];
  let mut said = vec![];
  let mut cut = None;

  for step in 0..40 {
    let now = began + step * 100;

    said.extend(sentences(watch.look("job-41", &records, 0, program.pid, now, &mut NoQuestion).await));

    if let Some(found) = watch.take_in_process_cut() {
      cut = Some((now, found));

      break;
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
  }

  let (at, cut) = cut.unwrap_or_else(|| panic!("the in-process call was cut: {said:?}"));

  assert!(at - began <= 1_500, "the cut is bounded: {}ms", at - began);
  assert!(
    said
      .iter()
      .any(|line| line.contains("cut after") && line.contains("no process of its own")),
    "the cut line says the call had no process: {said:?}"
  );
  assert!(cut.words.contains("WebFetch"), "the words name the call: {}", cut.words);
  assert!(watch.in_process_cut_still(), "the call stands until its result is written");

  // The program takes the words and answers the call, so the clock lets it go.
  records.push(answered("t1", at + 100, true));
  said.extend(sentences(
    watch.look("job-41", &records, 0, program.pid, at + 100, &mut NoQuestion).await,
  ));

  assert!(!watch.in_process_cut_still(), "the answered call is let go");
  assert!(
    said.iter().any(|line| line.contains("ended pid=-") && line.contains("failed")),
    "the end is written with the call's outcome: {said:?}"
  );
}

#[tokio::test]
async fn a_stop_cuts_a_call_blocked_on_a_pipe_within_its_bound() {
  let began = agency_server::now_ms();
  let program = Program::spawn(BLOCKED);
  let mut watch = ToolWatch::new(clock(60_000, 60_000, 100));
  let records = vec![used("t1", "cat", began)];

  child_runs(program.pid, "cat").await;

  // A look first, so the call's process is known.
  watch.look("job-41", &records, 0, program.pid, began, &mut NoQuestion).await;

  let said = sentences(watch.cut_for_stop("job-41", &records, 0, program.pid, began + 300).await);
  let cut = said.iter().find(|line| line.contains("cut for the stop")).unwrap_or_else(|| {
    panic!("the blocked call was cut for the stop: {said:?}");
  });

  assert!(pid_of(cut) > 1, "the cut carries its pid: {cut}");
  assert!(gone(pid_of(cut)).await, "the call's process is gone");
}

// A job's `bmo job ask` waits on its answer burning nothing, as a blocked read does, so its stall falls due
// however the silent rule stands: while the job's question waits the call runs on through stall after stall,
// the question read only when one falls due, and a stop still cuts it.
#[tokio::test]
async fn a_blocked_call_waiting_on_the_job_s_question_runs_on_until_a_stop() {
  let began = agency_server::now_ms();
  let program = Program::spawn(BLOCKED);
  let mut watch = ToolWatch::new(clock(300, 400, 100));
  let records = vec![used("t1", "bmo job ask --talk 7 --ack", began)];
  let mut question = QuestionWaits { read: 0 };
  let mut said = vec![];

  child_runs(program.pid, "cat").await;

  for step in 0..20 {
    let now = began + step * 100;

    said.extend(sentences(watch.look("job-41", &records, 0, program.pid, now, &mut question).await));
  }

  let waiting: Vec<&String> =
    said.iter().filter(|line| line.contains("waits on the job's own question")).collect();

  assert!(
    !said.iter().any(|line| line.contains("cut after")),
    "the waiting call is not cut: {said:?}"
  );
  assert!(waiting.len() >= 2, "each stall falls due and is let go: {said:?}");
  assert_eq!(question.read, waiting.len(), "the question is read only as a stall falls due: {said:?}");
  assert!(waiting.iter().all(|line| pid_of(line) > 1), "the line carries its pid: {waiting:?}");

  let stopped = sentences(watch.cut_for_stop("job-41", &records, 0, program.pid, began + 2_100).await);
  let cut = stopped.iter().find(|line| line.contains("cut for the stop")).unwrap_or_else(|| {
    panic!("a stop cut the waiting call: {stopped:?}");
  });

  assert!(gone(pid_of(cut)).await, "the call's process is gone");
}
