//! The clock through the door's own sends.

use std::path::PathBuf;

use agency_testing::door::{answer, append, handed, own_session, send_end};

use super::*;

// The lines a test's watcher keeps, and the call clock and the send's bound it hands the door.
#[derive(Clone)]
struct Notes(Arc<Mutex<Vec<String>>>, ToolClock, Option<Duration>);

impl Watch for Notes {
  async fn note(&mut self, text: &str) {
    self.0.lock().unwrap().push(text.to_owned());
  }

  fn tool_clock(&self) -> Option<ToolClock> {
    Some(self.1.clone())
  }

  fn send_clock(&self) -> Option<Duration> {
    self.2
  }
}

// The clocks the door is handed for a send of the job named, or of a role session's send where none is, as
// their caller's watch hands them, the call clock's timings shortened so the test waits no real minutes.
fn watched_as(notes: &Arc<Mutex<Vec<String>>>, job: Option<JobMark>) -> Notes {
  let clocks = work_clocks(job);
  let call = ToolClock {
    min_ms: 400,
    stall_ms: 500,
    look_ms: 20,
    // Past any wait for the call's process to come up, so a late one is not cut as a call with none.
    in_process_ms: 60_000,
    in_process_grace_ms: 2_000,
    // The still-running line is written in the look that writes the start, before any cut falls due.
    log_after_ms: 0,
    still_every_ms: 0,
    stop_stall_ms: 100,
    stop_bound_ms: 5_000,
    silent: unasked(),
    ..clocks.call
  };

  Notes(notes.clone(), call, clocks.bound)
}

fn wrote(notes: &Arc<Mutex<Vec<String>>>, text: &str) -> bool {
  notes.lock().unwrap().iter().any(|line| line.contains(text))
}

// Longer than the waits inside a send together, so the one that fails says which it was.
const SEND_BOUND: Duration = Duration::from_secs(180);

// The door's pane running `command`, set at rest so the door may put its prompt in.
async fn door_pane(herdr: &HerdrModel, command: &[String]) -> String {
  let mut found = None;

  until("the door's pane", || {
    found = herdr
      .panes()
      .into_iter()
      .find(|pane| pane.command.as_deref() == Some(command))
      .map(|pane| pane.id);
    found.is_some()
  })
  .await;

  let pane = found.unwrap();

  herdr.agent_status(&pane, "idle");

  pane
}

// A send whose program blocks on a pipe, as the call that held a role's slot for over an hour did: the door cuts
// the call by its clock, the model is handed the failed result, and the send ends with its answer rather than
// waiting for ever. A job's watch still hands the door its send's hard bound beside the call clock; a role's run is
// held to the same call clock with no job and no bound.
#[tokio::test(flavor = "multi_thread")]
async fn the_door_cuts_a_blocked_call_of_a_job_s_send_or_a_role_s_run_and_the_send_ends() {
  let mark = JobMark {
    job: 41,
    item: Some(7),
  };

  for (run, role, job) in [("job-41", "worker", Some(mark)), ("role-helper-1", "helper", None)] {
    let notes = Arc::new(Mutex::new(Vec::new()));
    let bounded = job.is_some();
    let watch = watched_as(&notes, job);

    assert_eq!(watch.2.is_some(), bounded, "{run}: a job's send alone has a hard bound");
    cut_and_answered(run, role, watch, &notes).await;
  }
}

// One send put into a pane whose program makes a call that blocks on a pipe, watched with `watch`: the door
// cuts the call, the program then answers, and the send ends answered with the clock's lines kept.
async fn cut_and_answered(name: &str, role: &str, watch: Notes, notes: &Arc<Mutex<Vec<String>>>) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let config = home.path().join("config");
  let cwd = home.path().join("work");
  std::fs::create_dir_all(&cwd).unwrap();
  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr_model = HerdrModel::stand(config.join("herdr").join("herdr.sock"));

  herdr_model.types_pastes();

  let at = |path: &Path| path.to_string_lossy().into_owned();
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), at(home.path())),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("XDG_CONFIG_HOME".to_owned(), at(&config)),
      ("BMO_DEPLOY_DIR".to_owned(), crate::ROOT.to_owned()),
    ],
    home.path().join("data"),
  );
  let service = common::service(&scratch, &[("AGENCY_SOURCE_DIR", at(&home.path().join("source")))]);
  let ground = Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr_model.socket.clone())));
  let session = &own_session("session-cut-1");
  let record = ClaudeCode::records_under(&config, &cwd, session).swap_remove(0);
  append(&record, &[]);

  let command = vec!["bash".to_owned(), "-c".to_owned(), "the work".to_owned()];
  // The blocked call begins only once the send has made it, as a program's own call does: the script
  // waits for the trigger the test writes with the tool_use.
  let trigger = home.path().join("go");
  let blocked = format!(
    "while [ ! -e {} ]; do sleep 0.05; done; ( {} ) & while :; do sleep 0.05; done",
    trigger.display(),
    BLOCKED
  );
  let program = Program::spawn_args(&["bash", "-c", &blocked, "--session-id", session]);

  let send = ResidentRun {
    name: name.into(),
    title: "the work".into(),
    seat: Seat::Own(herdr::Herdr::there(herdr_model.socket.clone()), None),
    cwd: at(&cwd),
    command: command.clone(),
    env: BTreeMap::from([
      ("CLAUDE_CONFIG_DIR".to_owned(), at(&config)),
      ("HOME".to_owned(), at(home.path())),
    ]),
    prompt: "the work".into(),
    session: session.into(),
    identity: Identity {
      agent: None,
      root: None,
      parent: None,
      role: Some(role.into()),
      model: Some("claude-sonnet-5".into()),
      effort: None,
    },
    line: "worker".into(),
    provider: "claude-code".into(),
    lead: String::new(),
    trusts_folder: true,
    ends_what_it_starts: false,
    clock: None,
    interrupt: Interrupt::Keys(vec!["escape".into()]),
    timings: Timings {
      settle: Duration::ZERO,
      poll: Duration::from_millis(30),
      redraw: Duration::from_millis(500),
      submit: Duration::from_secs(5),
      gone: GoneConfirm::default(),
    },
  };

  // The program the pane plays: the door's pane made working, the prompt seen, a call made, and once the
  // call is cut the result, answer and end written.
  let herdr_for_writer = herdr_model.clone();
  let record_for_writer = record.clone();
  let command_for_writer = command.clone();
  let trigger_for_writer = trigger.clone();
  let notes_for_writer = notes.clone();
  let writing = tokio::spawn(async move {
    let pane = door_pane(&herdr_for_writer, &command_for_writer).await;

    until("the prompt goes in", || !herdr_for_writer.prompts().is_empty()).await;
    herdr_for_writer.agent_status(&pane, "working");
    append(&record_for_writer, &[handed("the work")]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    append(
      &record_for_writer,
      &[json!({ "type": "assistant", "message": { "content": [
        { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "cat" } }
      ] } })],
    );
    std::fs::write(&trigger_for_writer, "").unwrap();
    until("the door cuts the blocked call", || wrote(&notes_for_writer, "cut after")).await;
    append(
      &record_for_writer,
      &[
        json!({ "type": "user", "message": { "content": [
          { "type": "tool_result", "tool_use_id": "t1", "is_error": true, "content": "killed" }
        ] } }),
        answer("the call was cut and the work went on"),
        send_end(),
      ],
    );
    herdr_for_writer.agent_status(&pane, "idle");
  });

  let checking = record.clone();
  let ended = tokio::time::timeout(SEND_BOUND, async {
    let mut watch = watch;

    agency_server::door::resident::put(&ground, &send, &mut watch).await
  })
  .await
  .unwrap_or_else(|_| {
    panic!(
      "the send ends within its bound; notes: {:?}; writer finished: {}; record:\n{}",
      notes.lock().unwrap(),
      writing.is_finished(),
      std::fs::read_to_string(&checking).unwrap_or_default()
    )
  })
  .expect("the send is put in and ended");

  writing.await.unwrap();
  drop(program);

  assert!(
    matches!(ended, Ending::Answered { .. }),
    "the send answered after the call was cut: {ended:?}"
  );
  assert!(wrote(notes, "tool Bash started pid="), "the start line: {:?}", notes.lock().unwrap());
  assert!(wrote(notes, "still running"), "the still-running line: {:?}", notes.lock().unwrap());
  assert!(wrote(notes, "cut after"), "the cut line: {:?}", notes.lock().unwrap());
}

// A job's send whose program waits on a call with no process of its own: the door cuts the call at its
// own bound, puts the words into the working send, and the model is handed the call's result and answers.
#[tokio::test(flavor = "multi_thread")]
async fn the_door_cuts_a_job_send_s_in_process_call_and_the_model_gets_a_result() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let config = home.path().join("config");
  let cwd = home.path().join("work");
  std::fs::create_dir_all(&cwd).unwrap();
  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr_model = HerdrModel::stand(config.join("herdr").join("herdr.sock"));

  herdr_model.types_pastes();

  let at = |path: &Path| path.to_string_lossy().into_owned();
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), at(home.path())),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("XDG_CONFIG_HOME".to_owned(), at(&config)),
      ("BMO_DEPLOY_DIR".to_owned(), crate::ROOT.to_owned()),
    ],
    home.path().join("data"),
  );
  let service = common::service(&scratch, &[("AGENCY_SOURCE_DIR", at(&home.path().join("source")))]);
  let ground = Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr_model.socket.clone())));
  let session = &own_session("session-cut-2");
  let record = ClaudeCode::records_under(&config, &cwd, session).swap_remove(0);
  append(&record, &[]);

  let command = vec!["bash".to_owned(), "-c".to_owned(), "the work".to_owned()];
  // The program has no child of its own, so the call it makes owns no process.
  let program = Program::spawn_args(&["bash", "-c", "while :; do :; done", "--session-id", session]);

  let send = ResidentRun {
    name: "job-42".into(),
    title: "the work".into(),
    seat: Seat::Own(herdr::Herdr::there(herdr_model.socket.clone()), None),
    cwd: at(&cwd),
    command: command.clone(),
    env: BTreeMap::from([
      ("CLAUDE_CONFIG_DIR".to_owned(), at(&config)),
      ("HOME".to_owned(), at(home.path())),
    ]),
    prompt: "the work".into(),
    session: session.into(),
    identity: Identity {
      agent: None,
      root: None,
      parent: None,
      role: Some("worker".into()),
      model: Some("claude-sonnet-5".into()),
      effort: None,
    },
    line: "worker".into(),
    provider: "claude-code".into(),
    lead: String::new(),
    trusts_folder: true,
    ends_what_it_starts: false,
    clock: None,
    interrupt: Interrupt::Keys(vec!["escape".into()]),
    timings: Timings {
      settle: Duration::ZERO,
      poll: Duration::from_millis(30),
      redraw: Duration::from_millis(500),
      submit: Duration::from_secs(5),
      gone: GoneConfirm::default(),
    },
  };
  let notes = Arc::new(Mutex::new(Vec::new()));
  let watch = Notes(
    notes.clone(),
    ToolClock {
      min_ms: 400,
      stall_ms: 500,
      look_ms: 20,
      in_process_ms: 400,
      in_process_grace_ms: 5_000,
      in_process_cut: "The tool call {tool} was cut after {seconds} seconds; go on without it.".to_owned(),
      in_process_grace_cut: "cut at its bound after a tool call did not take its cut".to_owned(),
      log_after_ms: 100,
      still_every_ms: 100,
      stop_stall_ms: 100,
      stop_bound_ms: 5_000,
      silent: unasked(),
    },
    None,
  );

  let herdr_for_writer = herdr_model.clone();
  let record_for_writer = record.clone();
  let command_for_writer = command.clone();
  let writing = tokio::spawn(async move {
    let pane = door_pane(&herdr_for_writer, &command_for_writer).await;

    until("the prompt goes in", || !herdr_for_writer.prompts().is_empty()).await;
    herdr_for_writer.agent_status(&pane, "working");
    append(&record_for_writer, &[handed("the work")]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    append(
      &record_for_writer,
      &[json!({ "type": "assistant", "message": { "content": [
        { "type": "tool_use", "id": "t1", "name": "WebFetch", "input": { "url": "https://example.invalid/" } }
      ] } })],
    );

    // The call has no process to signal, so the door cuts it by putting words into the send.
    until("the door put the cut's words into the working send", || {
      herdr_for_writer.prompts().iter().any(|(_, text)| text.contains("go on without it"))
    })
    .await;

    // The program ends the waiting call on them and hands the model its result.
    append(
      &record_for_writer,
      &[
        json!({ "type": "user", "message": { "content": [
          { "type": "tool_result", "tool_use_id": "t1", "is_error": true, "content": "cut" }
        ] } }),
        answer("the call was cut and the work went on"),
        send_end(),
      ],
    );
    herdr_for_writer.agent_status(&pane, "idle");
  });

  let checking = record.clone();
  let ended = tokio::time::timeout(SEND_BOUND, async {
    let mut watch = watch;

    agency_server::door::resident::put(&ground, &send, &mut watch).await
  })
  .await
  .unwrap_or_else(|_| {
    panic!(
      "the send ends within its bound; notes: {:?}; writer finished: {}; record:\n{}",
      notes.lock().unwrap(),
      writing.is_finished(),
      std::fs::read_to_string(&checking).unwrap_or_default()
    )
  })
  .expect("the send is put in and ended");

  writing.await.unwrap();
  drop(program);

  assert!(
    matches!(ended, Ending::Answered { .. }),
    "the model answered after the in-process call was cut: {ended:?}"
  );
  assert!(
    wrote(&notes, "tool WebFetch started pid=-"),
    "the start line: {:?}",
    notes.lock().unwrap()
  );
  assert!(wrote(&notes, "cut after"), "the cut line: {:?}", notes.lock().unwrap());
  assert!(
    wrote(&notes, "no process of its own"),
    "the cut names the missing process: {:?}",
    notes.lock().unwrap()
  );
}

// What the watcher writes for the program as the door calls it, so each write stands at that point of the
// door's look however slowly the machine runs.
enum Owed {
  Nothing,
  // The answer and the end, once the door has told the send moving again.
  EndOnMove(Turn),
  // A call answered at once, unlike every other, each time the door asks whether to stop; then the end.
  Calls {
    turn: Turn,
    began: Instant,
    made: usize,
  },
}

// The program's side of the send.
struct Turn {
  herdr: HerdrModel,
  record: PathBuf,
  pane: String,
}

impl Turn {
  fn answers_and_ends(&self) {
    append(&self.record, &[answer("the work is done"), send_end()]);
    self.herdr.agent_status(&self.pane, "idle");
  }
}

// Five stall spans.
const WORKS_FOR: Duration = Duration::from_millis(3_000);

// A call and its result as lines bearing no time: the door's first read dates a send's last move by its last
// line's time, so a stamped line a slow look reads first would count the look as standing still.
fn begun(id: &str, command: &str) -> Value {
  json!({ "type": "assistant", "message": { "content": [
    { "type": "tool_use", "id": id, "name": "Bash", "input": { "command": command } }
  ] } })
}

fn resulted(id: &str, text: &str) -> Value {
  json!({ "type": "user", "message": { "content": [
    { "type": "tool_result", "tool_use_id": id, "content": text }
  ] } })
}

// Letters alone, so no two calls read alike once their numbers are taken out.
fn lettered(number: usize) -> String {
  number.to_string().bytes().map(|digit| char::from(b'a' + digit - b'0')).collect()
}

// A job's send watched for its stall as a job's runner watches it, its stall span shortened so the test waits
// no real minutes: the changes the door hands over are kept.
#[derive(Clone)]
struct Stalls {
  notes: Arc<Mutex<Vec<String>>>,
  changes: Arc<Mutex<Vec<StallChange>>>,
  clock: ToolClock,
  owed: Arc<Mutex<Owed>>,
}

impl Watch for Stalls {
  async fn note(&mut self, text: &str) {
    self.notes.lock().unwrap().push(text.to_owned());
  }

  fn tool_clock(&self) -> Option<ToolClock> {
    Some(self.clock.clone())
  }

  fn stall_clock(&self) -> StallClock {
    StallClock {
      after_ms: 600,
      end_at_rest_ms: i64::MAX / 4,
      end_working_ms: i64::MAX / 4,
      idle_cpu_percent: 30,
      recent: 16,
      lines: 5,
      chars: 300,
    }
  }

  async fn stalled(&mut self, change: &StallChange) {
    self.changes.lock().unwrap().push(change.clone());

    let mut owed = self.owed.lock().unwrap();

    if let (StallChange::Resumed, Owed::EndOnMove(turn)) = (change, &*owed) {
      turn.answers_and_ends();
      *owed = Owed::Nothing;
    }
  }

  fn stopping(&mut self) -> bool {
    let mut owed = self.owed.lock().unwrap();

    if let Owed::Calls { turn, began, made } = &mut *owed {
      if began.elapsed() < WORKS_FOR {
        let (id, name) = (format!("w{made}"), lettered(*made));

        append(
          &turn.record,
          &[begun(&id, &format!("cat {name}.rs")), resulted(&id, &format!("the {name} source"))],
        );
        *made += 1;
      } else {
        turn.answers_and_ends();
        *owed = Owed::Nothing;
      }
    }

    false
  }
}

#[derive(Clone, Copy)]
enum Plays {
  // Stands on a call blocked on a pipe, is told, and moves on while still at work.
  StandsThenMoves,
  // Stands the same way, and its result, answer and end land together once its screen is at rest.
  MovesAsItEnds,
  // Makes calls answered at once for several stall spans.
  KeepsWorking,
}

// One job's send put in through the door, its program doing as `plays` says. Answers the changes the door
// handed over.
async fn stall_send(plays: Plays) -> Vec<StallChange> {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let config = home.path().join("config");
  let cwd = home.path().join("work");
  std::fs::create_dir_all(&cwd).unwrap();
  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr_model = HerdrModel::stand(config.join("herdr").join("herdr.sock"));

  herdr_model.types_pastes();

  let at = |path: &Path| path.to_string_lossy().into_owned();
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), at(home.path())),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("XDG_CONFIG_HOME".to_owned(), at(&config)),
      ("BMO_DEPLOY_DIR".to_owned(), crate::ROOT.to_owned()),
    ],
    home.path().join("data"),
  );
  let service = common::service(&scratch, &[("AGENCY_SOURCE_DIR", at(&home.path().join("source")))]);
  let ground = Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr_model.socket.clone())));
  let session = &own_session(match plays {
    Plays::StandsThenMoves => "session-stall",
    Plays::MovesAsItEnds => "session-stall-ends",
    Plays::KeepsWorking => "session-working",
  });
  let record = ClaudeCode::records_under(&config, &cwd, session).swap_remove(0);
  append(&record, &[]);

  let command = vec!["bash".to_owned(), "-c".to_owned(), "the work".to_owned()];
  let trigger = home.path().join("go");
  // Past its blocked call the program starts no process, so none of its own reads as the send moving.
  let script = format!("while [ ! -e {} ]; do sleep 0.05; done; ( {} ) & wait", trigger.display(), BLOCKED);
  let program = Program::spawn_args(&["bash", "-c", &script, "--session-id", session]);
  let owed = Arc::new(Mutex::new(Owed::Nothing));
  let watch = Stalls {
    notes: Arc::new(Mutex::new(Vec::new())),
    changes: Arc::new(Mutex::new(Vec::new())),
    // No call is cut and none asked about, so the stall alone is what the send can show.
    clock: ToolClock {
      min_ms: 200,
      stall_ms: 600_000,
      look_ms: 20,
      in_process_ms: 600_000,
      ..clock(200, 600_000, 100)
    },
    owed: owed.clone(),
  };
  let changes = watch.changes.clone();

  let send = ResidentRun {
    name: "job-41".into(),
    title: "the work".into(),
    seat: Seat::Own(herdr::Herdr::there(herdr_model.socket.clone()), None),
    cwd: at(&cwd),
    command: command.clone(),
    env: BTreeMap::from([
      ("CLAUDE_CONFIG_DIR".to_owned(), at(&config)),
      ("HOME".to_owned(), at(home.path())),
    ]),
    prompt: "the work".into(),
    session: session.into(),
    identity: Identity {
      agent: None,
      root: None,
      parent: None,
      role: Some("worker".into()),
      model: Some("claude-sonnet-5".into()),
      effort: None,
    },
    line: "worker".into(),
    provider: "claude-code".into(),
    lead: String::new(),
    trusts_folder: true,
    ends_what_it_starts: false,
    clock: None,
    interrupt: Interrupt::Keys(vec!["escape".into()]),
    timings: Timings {
      settle: Duration::ZERO,
      poll: Duration::from_millis(30),
      redraw: Duration::from_millis(500),
      // The prompt is seen taken only once the blocked call is up.
      submit: PATIENCE,
      gone: GoneConfirm::default(),
    },
  };

  let herdr = herdr_model.clone();
  let record_for_writer = record.clone();
  let changes_for_writer = changes.clone();
  let writing = tokio::spawn(async move {
    let pane = door_pane(&herdr, &command).await;

    until("the prompt goes in", || !herdr.prompts().is_empty()).await;

    let turn = Turn {
      herdr: herdr.clone(),
      record: record_for_writer.clone(),
      pane: pane.clone(),
    };

    if let Plays::KeepsWorking = plays {
      // Held from before the pane works: the door's next look waits in `stopping` until the calls begin.
      let mut owed = owed.lock().unwrap();

      herdr.agent_status(&pane, "working");
      append(&record_for_writer, &[handed("the work")]);
      *owed = Owed::Calls {
        turn,
        began: Instant::now(),
        made: 0,
      };

      return program;
    }

    let call_at = agency_server::now_ms();

    std::fs::write(&trigger, "").unwrap();

    let blocked = started(&program, "cat").await;

    until("the call stands blocked", || {
      procfs::process::Process::new(blocked)
        .and_then(|process| process.stat())
        .is_ok_and(|stat| stat.state == 'S')
    })
    .await;
    append(&record_for_writer, &[handed("the work"), used("t1", "cat", call_at)]);
    // Only now: a working pane starts the door's watch, which would tell a stall of an empty record.
    herdr.agent_status(&pane, "working");
    until("the stall is told", || !changes_for_writer.lock().unwrap().is_empty()).await;

    if let Plays::StandsThenMoves = plays {
      // The call stands a while past its telling, so a second one would come.
      tokio::time::sleep(Duration::from_millis(1_500)).await;
      *owed.lock().unwrap() = Owed::EndOnMove(turn);
      append(&record_for_writer, &[resulted("t1", "killed")]);
    } else {
      herdr.agent_status(&pane, "idle");
      // Looks enough for the door to leave its watch of the working program and wait for the send's end.
      tokio::time::sleep(Duration::from_millis(500)).await;
      append(&record_for_writer, &[resulted("t1", "killed"), answer("the work is done"), send_end()]);
    }

    program
  });

  let notes = watch.notes.clone();
  let ended = tokio::time::timeout(SEND_BOUND, async {
    let mut watch = watch;

    agency_server::door::resident::put(&ground, &send, &mut watch).await
  })
  .await
  .unwrap_or_else(|_| {
    panic!(
      "the send ends within its bound; changes: {:?}; notes: {:?}",
      changes.lock().unwrap(),
      notes.lock().unwrap()
    )
  })
  .expect("the send is put in and ended");

  drop(writing.await.unwrap());

  assert!(matches!(ended, Ending::Answered { .. }), "the send answered: {ended:?}");

  changes.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_tells_a_job_send_standing_still_once_and_its_move_after_it() {
  let changes = stall_send(Plays::StandsThenMoves).await;

  assert_eq!(changes.len(), 2, "one stall and one move, however long it stood: {changes:?}");

  let StallChange::Stalled(stall) = &changes[0] else {
    panic!("the stall first: {changes:?}")
  };

  assert_eq!(stall.waits.len(), 1, "{stall:?}");
  assert_eq!(stall.waits[0].tool, "Bash cat", "naming the call it stands on");
  assert!(stall.at - stall.since >= 600, "not before its span: {stall:?}");
  assert_eq!(changes[1], StallChange::Resumed, "the call's result moves it");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_tells_the_move_of_a_job_send_whose_last_lines_land_together() {
  let changes = stall_send(Plays::MovesAsItEnds).await;

  assert!(
    matches!(changes[..], [StallChange::Stalled(_), StallChange::Resumed]),
    "the lines that end the send withdraw its stall: {changes:?}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_tells_nothing_of_a_job_send_that_keeps_working() {
  let changes = stall_send(Plays::KeepsWorking).await;

  assert!(
    changes.is_empty(),
    "a send making new calls for five stall spans is not told: {changes:?}"
  );
}
