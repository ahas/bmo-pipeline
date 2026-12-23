//! How a kept send stands: as its program's record says, or, on a Claude Code pane, which keeps no record of agency's,
//! as the place's run, the hooks' calls and the session's transcript say.

use super::*;

#[test]
fn a_kept_send_stands_as_its_programs_record_says() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "agent-a");
  let send = in_flight("chat:5:1", "agent-a", Some(5), None, None);

  assert_eq!(standing(&place, &send), Standing::Lost, "no record names it");

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(
    place.path.join("inbox/000-t.json"),
    json!({ "id": "t", "name": "chat:5:1" }).to_string(),
  )
  .unwrap();
  assert_eq!(standing(&place, &send), Standing::Going, "it waits in the inbox");

  std::fs::remove_file(place.path.join("inbox/000-t.json")).unwrap();
  started(&place, "t", "chat:5:1");
  assert_eq!(standing(&place, &send), Standing::Going, "the program works on it");

  append(&place, json!({ "kind": "progress", "id": "t", "phase": "tool" }));
  answered(&place, "t", "the answer");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "the answer");
      assert_eq!(reply.mode, "deepseek");
    }
    other => panic!("{other:?}"),
  }

  // A later send under another name does not hide this one's end.
  started(&place, "u", "chat:5:2");
  assert!(matches!(standing(&place, &send), Standing::Ended(Came::Answered(_))));
}

// A node checkout's kept send ran in a thrown-away session `base@node@run:<n>`, whose name holds an `@` of
// its own: its place is read from the last one, so the send is adopted from the run's place and not from the
// checkout agent's own. A worker's send of the same checkout, no thrown-away session, still stands for the agent.
#[test]
fn a_kept_send_on_a_node_checkouts_thrown_away_session_is_read_from_its_place() {
  let data = tempfile::tempdir().unwrap();
  let checkout = "bmo-agency@node-1";
  let apart = agent_session::SessionId(format!("{checkout}@run:5"));

  assert!(
    agency_server::herdr_backend::is_apart(&apart),
    "the run marker reads after the checkout's own @"
  );

  let kept = InFlight {
    session: apart.0.clone(),
    ..in_flight("job-9", checkout, Some(7), None, Some(9))
  };

  assert_eq!(
    place_name_of(data.path(), &kept),
    agency_server::apart_places::place_name(&apart),
    "the kept send is named by its thrown-away session's place"
  );

  let worker = InFlight {
    session: format!("{checkout}@worker"),
    ..in_flight("job-9", checkout, Some(7), None, Some(9))
  };

  assert_eq!(place_name_of(data.path(), &worker), checkout, "a worker's send stands for its agent");
}

#[test]
fn a_send_put_in_after_others_under_the_same_name_stands_as_its_own_lines_say() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "search-9-rounds");

  started(&place, "a", "research-9");
  answered(&place, "a", "the first round");
  assert!(matches!(
    standing_after(&place, "research-9", 0),
    Standing::Ended(Came::Answered(reply)) if reply.text == "the first round"
  ));
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Lost, "the second never went in");

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(
    place.path.join("inbox/000-b.json"),
    json!({ "id": "b", "name": "research-9" }).to_string(),
  )
  .unwrap();
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Going, "it waits in the inbox");
  assert_eq!(standing_after(&place, "research-9", 2), Standing::Lost, "no third went in");

  std::fs::remove_file(place.path.join("inbox/000-b.json")).unwrap();
  started(&place, "b", "research-9");
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Going, "the program works on it");

  answered(&place, "b", "the final round");
  assert!(matches!(
    standing_after(&place, "research-9", 1),
    Standing::Ended(Came::Answered(reply)) if reply.text == "the final round"
  ));
}

#[test]
fn a_claude_code_pane_s_send_stands_as_its_place_s_run_and_hooks_say() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "apart-worker-a-run-20");
  let send = InFlight {
    session: "worker-a@run:20".into(),
    ..in_flight("job-20", "worker-a", None, None, Some(20))
  };
  let began = now_ms() - 5_000;
  let transcript = place.path.join("session-s.jsonl");
  let payload = json!({ "session_id": "s", "transcript_path": transcript });

  std::fs::create_dir_all(&place.path).unwrap();
  assert_eq!(standing(&place, &send), Standing::Lost, "no run names it");

  agency_server::door::place_run::begin_run(&place.path, "job-20", "a send", began, Default::default())
    .unwrap();
  assert_eq!(standing(&place, &send), Standing::Lost, "the program never took it");

  agency_server::door::place_run::record_call(&place.path, "submit", &payload, began + 1, false, None)
    .unwrap();
  assert_eq!(standing(&place, &send), Standing::Going, "taken and not closed");

  claude_code_answers(&place, &transcript, &payload, "The report.");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "The report.");
      assert_eq!(reply.session_id.as_deref(), Some("s"));
    }
    other => panic!("{other:?}"),
  }

  let other = InFlight {
    run: "job-21".into(),
    ..send.clone()
  };

  assert_eq!(standing(&place, &other), Standing::Lost, "the place's run is another send's");
}

/// a picked-up send whose stop closed its run before its last answer, written after a tool call, reached the
/// transcript is still going, and once the answer and the end line are there it ends on that last answer alone;
/// a transcript that never gets the end line is read as it stands past the bound
#[test]
fn a_picked_up_send_closed_by_its_stop_ends_on_the_answer_after_its_last_tool_call() {
  use agency_server::door::place_run::{begin_run, record_call};

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  let send = InFlight {
    session: "worker-a@run:40".into(),
    ..in_flight("job-40", "worker-a", None, None, Some(40))
  };
  // A place whose send spoke, called a tool and was answered, and whose stop closed its run at `stopped`.
  let stopped_early = |name: &str, stopped: i64| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-40", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[
        json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } }),
        json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "id": "m1", "content": [
          { "type": "text", "text": "Checking one more thing." },
          { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "echo done" } }] } }),
        json!({ "type": "user", "timestamp": stamp(began + 4), "message": { "content": [
          { "type": "tool_result", "tool_use_id": "t1", "content": "done" }] } }),
      ],
    );
    record_call(&place.path, "stop", &payload, stopped, false, None).unwrap();
    (place, transcript)
  };

  let (place, transcript) = stopped_early("apart-worker-a-run-40", now_ms());

  assert_eq!(
    standing(&place, &send),
    Standing::Going,
    "the last answer has not reached the transcript"
  );

  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 5),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 6) }),
    ],
  );

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "The report.");
      assert_eq!(reply.answers.last().map(|last| last.text.as_str()), Some("The report."));
    }
    other => panic!("{other:?}"),
  }

  let bound = policy::resident_run::RESIDENT_RUN.hooks_end_wait_ms as i64;
  let (place, _) = stopped_early("apart-worker-a-run-41", now_ms() - bound - 1_000);

  assert!(
    matches!(standing(&place, &send), Standing::Ended(_)),
    "past the bound the transcript is read as it stands"
  );
}

/// a picked-up send its failed request ended, whose hook reported the failure before the send's steps and its
/// error reached the transcript, ends failed on that failure, never on the words of a step before it; a round one
/// of whose sends wrote its end after its answer keeps that answer whatever failure the place recorded after it
#[test]
fn a_picked_up_send_its_failed_request_ended_ends_on_the_failure_though_only_its_steps_reached_the_transcript()
 {
  use agency_server::door::place_run::{begin_run, record_call};
  use agency_server::lines::place::FAILURE_KIND;

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  let send = InFlight {
    session: "worker-a@run:42".into(),
    ..in_flight("job-42", "worker-a", None, None, Some(42))
  };
  // A place whose send's transcript holds `lines` after its prompt, and whose run the hook of its failed request
  // closed just now.
  let failed_after = |name: &str, lines: &[serde_json::Value]| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });
    let failed = json!({ "session_id": "s", "transcript_path": transcript, "hook_event_name": "StopFailure",
                         "error": "server_error", "last_assistant_message": NO_TABLE });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-42", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } })],
    );
    transcribe(&transcript, lines);
    record_call(&place.path, FAILURE_KIND, &failed, now_ms(), false, None).unwrap();
    place
  };

  let place = failed_after(
    "apart-worker-a-run-42",
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "id": "m1", "content": [
        { "type": "text", "text": "Now let me read the filter bar." },
        { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
      json!({ "type": "user", "timestamp": stamp(began + 4), "message": { "content": [
        { "type": "tool_result", "tool_use_id": "t1", "content": "" }] } }),
    ],
  );

  assert_eq!(
    standing(&place, &send),
    Standing::Ended(Came::Errored {
      error: NO_TABLE.to_owned(),
      kind: Some("server_error".to_owned()),
    }),
    "the step before the failed request is no answer"
  );

  let place = failed_after(
    "apart-worker-a-run-43",
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 3),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 4) }),
    ],
  );

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => assert_eq!(reply.text, "The report."),
    other => panic!("{other:?}"),
  }
}

/// a send in a pane of its own its failed request ended writes its error in the answer's place and no closing
/// line, and its program stands at rest on it: the send ends failed on that error rather than going on for as long
/// as the program stands
#[test]
fn a_send_in_a_pane_of_its_own_resting_on_its_program_s_error_ends_failed_on_it() {
  let home = tempfile::tempdir().unwrap();
  let transcript = home.path().join("session.jsonl");
  let began = now_ms() - 60_000;
  let pane = own_pane_of(&transcript, began);

  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } }),
      json!({ "type": "assistant", "timestamp": stamp(began + 20), "message": { "id": "m1", "content": [
        { "type": "text", "text": "Reading on." },
        { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
      json!({ "type": "user", "timestamp": stamp(began + 30), "message": { "content": [
        { "type": "tool_result", "tool_use_id": "t1", "content": "" }] } }),
    ],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Going, "a step taken, the send goes on");

  transcribe(
    &transcript,
    &[json!({ "type": "assistant", "timestamp": stamp(began + 40), "isApiErrorMessage": true,
              "error": "server_error",
              "message": { "id": "e1", "model": "<synthetic>", "content": [{ "type": "text", "text": NO_TABLE }] } })],
  );
  assert_eq!(
    standing_in_pane(&pane),
    Standing::Ended(Came::Errored {
      error: NO_TABLE.to_owned(),
      kind: Some("server_error".to_owned()),
    })
  );
}

/// a send picked up off its place's hooks, whose stop left the run open on a count expecting a send none is
/// coming for, is over once its program rests on that end over an unchanged transcript, unless background work
/// of its round still goes
#[test]
fn a_picked_up_send_whose_stop_left_its_run_open_is_over_once_its_program_rests_with_nothing_going() {
  use agency_server::door::place_run::{begin_run, record_call};
  use agency_server::door::resident::RoundRest;

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  // A place whose send answered and whose stop kept its run open, the round's lines before its answer given.
  let left_open = |name: &str, before_answer: &[serde_json::Value]| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-30", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } })],
    );
    transcribe(&transcript, before_answer);
    transcribe(
      &transcript,
      &[
        json!({ "type": "assistant", "timestamp": stamp(began + 4),
                "message": { "id": "m1", "content": [{ "type": "text", "text": "The report." }] } }),
        json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 5) }),
      ],
    );
    record_call(&place.path, "stop", &payload, began + 6, true, None).unwrap();
    place
  };
  let send = InFlight {
    session: "worker-a@run:30".into(),
    ..in_flight("job-30", "worker-a", None, None, Some(30))
  };

  let every = std::time::Duration::from_millis(250);
  let place = left_open("apart-worker-a-run-30", &[]);
  let mut rest = RoundRest::default();

  assert_eq!(standing(&place, &send), Standing::Going, "the stop kept the run open");
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), false, &mut rest, every).is_none(),
    "herdr reads the program working"
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none(),
    "one look at rest is not enough"
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_some()
  );

  let shell = [
    json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "content": [
      { "type": "tool_use", "id": "t1", "name": "Bash",
        "input": { "command": "bmo check", "run_in_background": true } }] } }),
    json!({ "type": "user", "timestamp": stamp(began + 3), "message": { "content": [
      { "type": "tool_result", "tool_use_id": "t1", "content": "Command running in background with ID: bcheck1" }] } }),
  ];
  let place = left_open("apart-worker-a-run-31", &shell);
  let mut rest = RoundRest::default();

  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none()
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none(),
    "its shell's notice is still to come"
  );

  // The same round read past the bound on a send that never came, on a wait with no road to the program: the
  // session is ended and its send handed back, and the line the run log carries says what the record counted.
  // A look every 450 seconds puts the silence bound at two looks.
  let place = left_open("apart-worker-a-run-32", &queued_notice());
  let mut rest = RoundRest::default();
  let pace = std::time::Duration::from_secs(450);
  let bound = agency_server::door::resident::kill_looks(pace);

  assert_eq!(bound, 2, "the bound is told in looks at the wait's own pace");

  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, pace).is_none(),
    "one look of the bound's wait"
  );

  let ended = hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, pace)
    .expect("the session is ended at its bound");

  assert!(matches!(ended, HookEnd::Session(_)), "{ended:?}");
  assert!(ended.line().contains("1 waiting"), "{}", ended.line());
}

// The transcript of a round whose program rested on a notice its program never took up: the notice stands in
// its queue, and nothing else is written.
fn queued_notice() -> Vec<serde_json::Value> {
  vec![json!({
    "type": "queue-operation",
    "operation": "enqueue",
    "timestamp": stamp(now_ms()),
    "content": "<task-notification>\n<task-id>a60</task-id>\n<status>completed</status>\n</task-notification>",
  })]
}

#[test]
fn a_supervisor_s_send_on_a_node_is_read_from_the_transcript_the_link_brought_back() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "a-supervisor");
  let send = InFlight {
    session: "a-supervisor@-5".into(),
    ..in_flight("chat:-5:1", "a-supervisor", Some(-5), None, None)
  };
  let began = now_ms() - 5_000;
  let config = data.path().join("env").join("a-login");
  let folder = data.path().join("supervisor-homes").join("a-supervisor");
  // The hooks run here through the home bridge with the program's own payload, which names the node's path.
  let on_node = "/node-root/data/env/a-login/projects/-node-root-folder/s.jsonl";
  let payload = json!({ "session_id": "s", "transcript_path": on_node });
  let mirrored =
    harness_providers::claude_code::ClaudeCode::records_under(&config, &folder, "s").swap_remove(0);

  std::fs::create_dir_all(mirrored.parent().unwrap()).unwrap();
  std::fs::create_dir_all(&place.path).unwrap();
  agency_server::watches::links::mark_place_on(&place.path, Some("pc-1"), &folder.to_string_lossy())
    .unwrap();
  std::fs::write(
    place.path.join("program.json"),
    json!({ "identity": "one", "restart": null, "command": {
      "args": [], "cwd": folder, "env": { "CLAUDE_CONFIG_DIR": config } } })
    .to_string(),
  )
  .unwrap();
  agency_server::door::place_run::begin_run(&place.path, "chat:-5:1", "a send", began, Default::default())
    .unwrap();
  agency_server::door::place_run::record_call(&place.path, "submit", &payload, began + 1, false, None)
    .unwrap();
  assert_eq!(
    transcript_here(&place, on_node, "s"),
    mirrored,
    "a node's path is read where the link lands it"
  );

  claude_code_answers(&place, &mirrored, &payload, "The room's answer.");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => assert_eq!(reply.text, "The room's answer."),
    other => panic!("the answer the program wrote on the node is handed back: {other:?}"),
  }
}
