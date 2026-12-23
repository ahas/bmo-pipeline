//! A send picked up after the restart: a job whose send ended in its program's record ends with its report rather
//! than stopped, a chat send's end reaches its caller under its own run with its run closed, a send its program is
//! still working on is waited on, and one no record names ends failed; a job's send adopted at start stands as seen,
//! its slot kept while it goes and given back as it ends.

use super::*;

#[tokio::test]
async fn a_job_whose_send_ended_after_the_restart_ends_with_its_report_and_a_chat_send_reaches_its_caller()
{
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let old = now_ms() - 20 * 60 * 1000;
  let worker = Place::of(&ground.roots.data, "worker-a");
  let chat = Place::of(&ground.roots.data, "agent-a");
  let mut ended = ground.events.subscribe::<SessionChanged>();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (1, 0, 'harness', 60, 'worker-a', 600, 'job-6', 7, 'running', $1, 'six')"#,
      vec![old.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "runs" ("agent", "work_unit", "depth", "started_at", "id") VALUES
           ('worker-a', 'job-6', 0, $1, 600), ('agent-a', 'chat:5:1', 0, $1, 601)"#,
      vec![old.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (60, 1, 'harness', 'worker-a', 'running', $1, $1)"#,
      vec![now_ms().into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('job-execution', $1)"#,
      vec![
        json!({
          "id": "job-execution", "agent": "worker-a", "line": "worker", "provider": "deepseek",
          "state": "running", "startedAt": old, "endedAt": null,
          "inboxSend": { "id": "j", "name": "job-6" },
        })
        .to_string()
        .into(),
      ],
    )
    .await;

  let job_id = store::one(scratch.db(), r#"SELECT "id" FROM "jobs" WHERE "run_name" = 'job-6'"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get::<i64>("", "id")
    .unwrap();

  keep(scratch.db(), &in_flight("job-6", "worker-a", Some(7), None, Some(job_id))).await;
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-a".into(),
      ..in_flight("chat:5:1", "agent-a", Some(5), Some(601), None)
    },
  )
  .await;
  started(&worker, "j", "job-6");
  answered(&worker, "j", "The job's report.");
  started(&chat, "c", "chat:5:1");
  answered(&chat, "c", "The room's answer.");

  // The pass that ends a job left running leaves one whose send is kept to the pickup.
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(at_start(&ground).await.unwrap(), 2);

  let job = store::one(
    scratch.db(),
    r#"SELECT "state", "outcome", "report" FROM "jobs" WHERE "id" = $1"#,
    vec![job_id.into()],
  )
  .await
  .unwrap()
  .unwrap();

  // An answered send puts the job under its review with its report (docs/job-review.md).
  assert_eq!(job.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(job.try_get::<Option<String>>("", "outcome").unwrap(), None);
  assert_eq!(job.try_get::<String>("", "report").unwrap(), "The job's report.");

  let run = |id: i64| {
    let db = scratch.db();
    async move {
      store::one(db, r#"SELECT "finished_at", "outcome" FROM "runs" WHERE "id" = $1"#, vec![id.into()])
        .await
        .unwrap()
        .unwrap()
    }
  };

  assert_eq!(run(600).await.try_get::<String>("", "outcome").unwrap(), "answered");
  assert_eq!(run(601).await.try_get::<String>("", "outcome").unwrap(), "answered");

  let execution = store::one(
    scratch.db(),
    r#"SELECT "body" FROM "agent_executions" WHERE "id" = 'job-execution'"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get::<String>("", "body")
  .unwrap();

  assert!(
    execution.contains("\"endedAt\":") && !execution.contains("\"endedAt\":null"),
    "{execution}"
  );

  let mut ends = vec![];

  while let Some(changed) = ended.ready() {
    if let Some(end) = changed.end {
      ends.push((changed.session, changed.run, end.answer));
    }
  }

  ends.sort();
  assert_eq!(
    ends,
    [
      ("agent-a".to_owned(), "chat:5:1".to_owned(), Some("The room's answer.".to_owned())),
      ("worker-a@worker".to_owned(), "job-6".to_owned(), Some("The job's report.".to_owned())),
    ]
  );
  assert!(
    in_flight_sends(&scratch).await.is_empty(),
    "no send stays kept once its end is handed back"
  );
}

// "a send that waited for its node's link ends failed at the start, its reason saying so, and its mark goes with it"
#[tokio::test]
async fn a_send_that_waited_for_its_node_s_link_ends_failed_at_the_start_saying_so_and_its_mark_goes_with_it()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let mut ended = ground.events.subscribe::<SessionChanged>();

  keep(
    scratch.db(),
    &InFlight {
      session: "u7".into(),
      ..in_flight("chat:7:1", "u7", Some(7), None, None)
    },
  )
  .await;
  mark_node_wait(scratch.db(), "chat:7:1", Some("pc-7")).await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  let lost = ended.next().await.unwrap();
  let lost_end = lost.end.clone().expect("an end");

  assert_eq!((lost.session.as_str(), lost.run.as_str()), ("u7", "chat:7:1"));
  assert!(lost_end.answer.is_none(), "{lost:?}");
  assert!(
    lost_end.reason.as_deref().is_some_and(|why| why.contains("waited for pc-7's link")),
    "{lost:?}"
  );
  assert!(in_flight_sends(&scratch).await.is_empty());
  assert_eq!(node_waited(scratch.db(), "chat:7:1").await, None);
}

// "a stop from the shell confirms a send gone only once agency no longer keeps it"
#[tokio::test]
async fn a_stop_from_the_shell_confirms_a_send_gone_only_once_agency_no_longer_keeps_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let gone = |run| agency_server::verbs::run_stop::send_gone(db, run, std::time::Duration::ZERO);

  assert!(gone("chat:7:2").await, "a send not kept is gone at once");

  keep(db, &in_flight("chat:7:2", "u7", Some(7), None, None)).await;

  let looking = {
    let db = db.clone();

    tokio::spawn(async move {
      agency_server::verbs::run_stop::send_gone(&db, "chat:7:2", std::time::Duration::ZERO).await
    })
  };

  // The stop looks again and again while the send is kept, and confirms nothing meanwhile.
  for _ in 0..3 {
    assert!(kept(db, "chat:7:2").await);
  }

  assert!(!looking.is_finished(), "a send still kept is not confirmed gone");

  forget(db, "chat:7:2", "it ended").await;

  assert!(looking.await.unwrap());
}

#[tokio::test]
async fn a_send_still_working_is_waited_on_and_one_no_record_names_ends_failed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let chat = Place::of(&ground.roots.data, "agent-b");
  let mut ended = ground.events.subscribe::<SessionChanged>();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  std::fs::create_dir_all(&chat.path).unwrap();
  std::fs::write(
    chat.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-b".into(),
      ..in_flight("chat:5:3", "agent-b", Some(5), None, None)
    },
  )
  .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-c".into(),
      ..in_flight("chat:5:4", "agent-c", Some(5), None, None)
    },
  )
  .await;
  started(&chat, "w", "chat:5:3");

  assert_eq!(at_start(&ground).await.unwrap(), 2);

  let lost = ended.next().await.unwrap();
  let lost_end = lost.end.clone().expect("an end");

  assert_eq!((lost.session.as_str(), lost.run.as_str()), ("agent-c", "chat:5:4"));
  assert!(lost_end.answer.is_none() && lost_end.reason.is_some(), "{lost:?}");

  answered(&chat, "w", "Worth the wait.");

  let waited = tokio::time::timeout(std::time::Duration::from_secs(10), ended.next())
    .await
    .unwrap()
    .unwrap();
  let waited_end = waited.end.clone().expect("an end");

  assert_eq!((waited.session.as_str(), waited.run.as_str()), ("agent-b", "chat:5:3"));
  assert_eq!(waited_end.answer.as_deref(), Some("Worth the wait."));

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test]
async fn a_send_whose_program_died_is_closed_and_its_room_freed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let place = Place::of(&ground.roots.data, "agent-dead");
  let send = in_flight("chat:7:1", "agent-dead", Some(7), None, None);
  let mut ended = ground.events.subscribe::<SessionChanged>();

  std::fs::create_dir_all(&place.path).unwrap();
  std::fs::write(
    place.path.join("run.json"),
    json!({ "name": "chat:7:1", "title": "a send", "person": false,
            "startedAt": now_ms() - 1_000, "endedAt": null })
    .to_string(),
  )
  .unwrap();
  let _ = store::run(
    scratch.db(),
    r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('dead-execution', $1)"#,
    vec![
      json!({
        "id": "dead-execution", "agent": "agent-dead", "line": "chat", "provider": "deepseek",
        "startedAt": now_ms() - 1_000, "endedAt": null,
        "inboxSend": { "name": "chat:7:1" },
        "resident": { "place": place.path.to_string_lossy(), "pid": 99999999, "birth": "gone" }
      })
      .to_string()
      .into(),
    ],
  )
  .await;
  keep(scratch.db(), &send).await;

  assert_eq!(reap_dead(&ground).await, 1);
  assert!(in_flight_sends(&scratch).await.is_empty(), "the room's send is freed");
  let run = agency_server::door::place_run::read_run(&place.path).unwrap();
  assert!(run.ended_at.is_some(), "the run carries its end");
  let changed = ended.ready().expect("the send's end is published");
  let end = changed.end.expect("an end");
  assert_eq!(changed.session, "agent-dead@worker");
  assert!(matches!(end.outcome, agent_session::Outcome::Failed));
  assert!(end.reason.unwrap_or_default().contains("died silent"));
}

// A send this process still carries is its own end's to close: its walk goes from one road to the next under
// the same run, and the place's run ends between them — a failed request ending the first road's send — while
// the send goes on (docs/sessions.md, 「A send whose program dies」).
#[tokio::test]
async fn a_send_this_process_carries_is_left_to_its_own_end_though_its_place_s_run_ended() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let place = Place::of(&ground.roots.data, "agent-walking");
  let send = in_flight("chat:8:1", "agent-walking", Some(8), None, None);
  let mut ended = ground.events.subscribe::<SessionChanged>();

  agency_server::door::place_run::begin_run(
    &place.path,
    "chat:8:1",
    "a send",
    now_ms() - 1_000,
    Default::default(),
  )
  .unwrap();
  agency_server::door::place_run::record_call(
    &place.path,
    agency_server::lines::place::FAILURE_KIND,
    &json!({ "hook_event_name": "StopFailure", "error": "server_error",
             "last_assistant_message": "API Error: 503 Service is too busy" }),
    now_ms(),
    false,
    None,
  )
  .unwrap();
  assert!(agency_server::door::place_run::read_run(&place.path).unwrap().ended_at.is_some());
  keep(scratch.db(), &send).await;

  let carrying = Carrying::of("chat:8:1");

  assert_eq!(reap_dead(&ground).await, 0);
  assert!(kept(scratch.db(), "chat:8:1").await, "the send going on stays kept");
  assert!(ended.ready().is_none(), "nothing is handed back for it");

  // Once its end has gone, a run left ended in its place is no longer kept.
  drop(carrying);
  assert_eq!(reap_dead(&ground).await, 0);
  assert!(!kept(scratch.db(), "chat:8:1").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_of_a_job_s_send_adopted_at_start_stands_as_seen_and_stays_the_job_s_when_the_send_ends() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let worker = Place::of(&ground.roots.data, "worker-a");
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (31, 1, 0, 'harness', 0, 'worker-a', 'job-31', 7, 'running', $1, 'adopted')"#,
      vec![(now_ms() - 60_000).into()],
    )
    .await;

  // The process before held the job's slot, bound to its run, and left its send going in the program.
  let held = job_slot(&ground, 31, true).await;

  std::fs::create_dir_all(&worker.path).unwrap();
  std::fs::write(
    worker.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(scratch.db(), &in_flight("job-31", "worker-a", Some(7), None, Some(31))).await;
  started(&worker, "j", "job-31");

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // Adopted, its run stands as seen, and the job keeps its slot while the send goes on.
  let leases = dispatch::bound_leases(&ground.db).await.unwrap();

  assert_eq!(leases, vec![(held.token.clone(), "job-31".to_owned(), true)]);
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // The send ends in the program's record: its report goes to the job's review, and the job keeps its agent's
  // seat while it is reviewed, since its agent answers for it until it ends (docs/role-agents.md).
  answered(&worker, "j", "The adopted job's report.");

  let mut state = String::new();

  for _ in 0..80 {
    let job = store::one(scratch.db(), r#"SELECT "state" FROM "jobs" WHERE "id" = 31"#, vec![])
      .await
      .unwrap()
      .unwrap();

    state = job.try_get::<String>("", "state").unwrap();

    if state != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(state, "reviewing");

  let given = slot_now(&ground, &held.token).await;

  assert_eq!((given.state.as_str(), given.ended_by.as_deref()), ("active", None), "{given:?}");

  let _ = program.kill();
  let _ = program.wait();
}
