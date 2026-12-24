//! The clock through the door's own sends.

use super::*;

fn append(path: &Path, lines: &[Value]) {
  std::fs::create_dir_all(path.parent().unwrap()).unwrap();

  let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();

  for line in lines {
    writeln!(file, "{line}").unwrap();
  }
}

// The lines a program writes: the words it was handed, a call it made, the answer to the call, and the end
// of its send.
fn handed(words: &str) -> Value {
  json!({ "type": "user", "message": { "role": "user", "content": words } })
}

fn answer(words: &str) -> Value {
  json!({ "type": "assistant", "message": {
    "id": "m-1", "model": "claude-sonnet-5", "role": "assistant",
    "content": [{ "type": "text", "text": words }],
    "usage": { "input_tokens": 10, "output_tokens": 2 },
  }})
}

// A session id of this test's own. The door finds a send's program by the session its command line carries
// on the whole machine, so a fixed id would find the same test's program in another harness running beside
// this one, and read that program's end as this send's.
fn own_session(name: &str) -> String {
  format!("{name}-{}-{}", std::process::id(), agency_server::now_ms())
}

fn send_end() -> Value {
  json!({ "type": "system", "subtype": "turn_duration" })
}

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
    in_process_ms: 400,
    in_process_grace_ms: 2_000,
    log_after_ms: 100,
    still_every_ms: 100,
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
    let mut pane = None;

    for _ in 0..400 {
      pane = herdr_for_writer
        .panes()
        .into_iter()
        .find(|pane| pane.command.as_ref() == Some(&command_for_writer))
        .map(|pane| pane.id);

      if pane.is_some() {
        break;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let pane = pane.expect("the door's pane");

    // The pane comes up at rest, so the door may put its prompt in; then it works.
    herdr_for_writer.agent_status(&pane, "idle");

    for _ in 0..400 {
      if !herdr_for_writer.typed().is_empty() {
        break;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }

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
    tokio::time::timeout(Duration::from_secs(15), async {
      while !notes_for_writer.lock().unwrap().iter().any(|note| note.contains("cut after")) {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .expect("the door cuts the blocked call");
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
  let ended = tokio::time::timeout(Duration::from_secs(20), async {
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
    let mut pane = None;

    for _ in 0..400 {
      pane = herdr_for_writer
        .panes()
        .into_iter()
        .find(|pane| pane.command.as_ref() == Some(&command_for_writer))
        .map(|pane| pane.id);

      if pane.is_some() {
        break;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let pane = pane.expect("the door's pane");

    herdr_for_writer.agent_status(&pane, "idle");

    for _ in 0..400 {
      if !herdr_for_writer.prompts().is_empty() {
        break;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }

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
    let mut cut = false;

    for _ in 0..600 {
      if herdr_for_writer.prompts().iter().any(|(_, text)| text.contains("go on without it")) {
        cut = true;

        break;
      }

      tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(cut, "the door put the cut's words into the working send");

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
  let ended = tokio::time::timeout(Duration::from_secs(20), async {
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

// A program of the test's own whose background shells each write to the output file of the task named, under a
// `tasks` folder as the program writes its tasks' output, beside a child of its own that is no task's.
// A job's send watched for its stall as a job's runner watches it, its stall span shortened so the test waits
// no real minutes: the changes the door hands over are kept.
#[derive(Clone)]
struct Stalls {
  notes: Arc<Mutex<Vec<String>>>,
  changes: Arc<Mutex<Vec<StallChange>>>,
  clock: ToolClock,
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
      idle_cpu_percent: 30,
      recent: 16,
      lines: 5,
      chars: 300,
    }
  }

  async fn stalled(&mut self, change: &StallChange) {
    self.changes.lock().unwrap().push(change.clone());
  }
}

// One job's send put in through the door: where it `stands_still`, its program makes a call blocked on a pipe
// and answers only once the door has told the stall; else it keeps making calls answered at once, each unlike
// the last, for several stall spans. Answers the changes the door handed over.
async fn stall_send(stands_still: bool) -> Vec<StallChange> {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let config = home.path().join("config");
  let cwd = home.path().join("work");
  std::fs::create_dir_all(&cwd).unwrap();
  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr_model = HerdrModel::stand(config.join("herdr").join("herdr.sock"));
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
  let session = &own_session(if stands_still { "session-stall" } else { "session-working" });
  let record = ClaudeCode::records_under(&config, &cwd, session).swap_remove(0);
  append(&record, &[]);

  let command = vec!["bash".to_owned(), "-c".to_owned(), "the work".to_owned()];
  let trigger = home.path().join("go");
  let script = format!(
    "while [ ! -e {} ]; do sleep 0.05; done; ( {} ) & while :; do sleep 0.05; done",
    trigger.display(),
    BLOCKED
  );
  let program = Program::spawn_args(&["bash", "-c", &script, "--session-id", session]);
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
      submit: Duration::from_secs(5),
      gone: GoneConfirm::default(),
    },
  };

  let herdr_for_writer = herdr_model.clone();
  let record_for_writer = record.clone();
  let changes_for_writer = changes.clone();
  let writing = tokio::spawn(async move {
    let pane = 'found: {
      for _ in 0..400 {
        if let Some(pane) = herdr_for_writer
          .panes()
          .into_iter()
          .find(|pane| pane.command.as_ref() == Some(&command))
        {
          break 'found pane.id;
        }

        tokio::time::sleep(Duration::from_millis(10)).await;
      }

      panic!("the door's pane");
    };

    herdr_for_writer.agent_status(&pane, "idle");

    for _ in 0..400 {
      if !herdr_for_writer.typed().is_empty() {
        break;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }

    herdr_for_writer.agent_status(&pane, "working");
    append(&record_for_writer, &[handed("the work")]);

    let call = |id: &str, command: &str| {
      json!({ "type": "assistant", "timestamp": stamp(agency_server::now_ms()), "message": { "content": [
        { "type": "tool_use", "id": id, "name": "Bash", "input": { "command": command } }
      ] } })
    };
    let result = |id: &str, text: &str| {
      json!({ "type": "user", "timestamp": stamp(agency_server::now_ms()), "message": { "content": [
        { "type": "tool_result", "tool_use_id": id, "content": text }
      ] } })
    };

    if stands_still {
      append(&record_for_writer, &[call("t1", "cat")]);
      std::fs::write(&trigger, "").unwrap();

      // The call stands until the door has told its stall, and a while after, so a second telling would come.
      for _ in 0..300 {
        if !changes_for_writer.lock().unwrap().is_empty() {
          break;
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
      }

      tokio::time::sleep(Duration::from_millis(1_500)).await;
      append(&record_for_writer, &[result("t1", "killed")]);
    } else {
      let files = [
        "store", "server", "policy", "herdr", "tools", "gateway", "siren", "agent", "host", "link",
      ];

      for (step, file) in files.iter().cycle().take(20).enumerate() {
        let id = format!("w{step}");

        append(
          &record_for_writer,
          &[call(&id, &format!("cat {file}.rs")), result(&id, &format!("the {file} source"))],
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
      }
    }

    tokio::time::sleep(Duration::from_millis(200)).await;
    append(&record_for_writer, &[answer("the work is done"), send_end()]);
    herdr_for_writer.agent_status(&pane, "idle");
  });

  let notes = watch.notes.clone();
  let ended = tokio::time::timeout(Duration::from_secs(30), async {
    let mut watch = watch;

    agency_server::door::resident::put(&ground, &send, &mut watch).await
  })
  .await
  .unwrap_or_else(|_| panic!("the send ends within its bound; notes: {:?}", notes.lock().unwrap()))
  .expect("the send is put in and ended");

  writing.await.unwrap();
  drop(program);

  assert!(matches!(ended, Ending::Answered { .. }), "the send answered: {ended:?}");

  changes.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_tells_a_job_send_standing_still_once_and_its_move_after_it() {
  let changes = stall_send(true).await;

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
async fn the_door_tells_nothing_of_a_job_send_that_keeps_working() {
  let changes = stall_send(false).await;

  assert!(
    changes.is_empty(),
    "a send making new calls for five stall spans is not told: {changes:?}"
  );
}
