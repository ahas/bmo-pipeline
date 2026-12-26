//! A job's and a role session's send on a Claude Code pane adopted across the start. A job's send put on a
//! thrown-away session is kept in flight while it goes, whatever run the worker's own place holds, so the start
//! adopts the job from the row its launch wrote; one in a pane of its own, which no place stands for, keeps its row
//! through every periodic pass while its round goes on and is adopted through its execution's liveness row.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_on_a_claude_code_pane_is_adopted_across_the_start_and_ends_through_the_job_s_end() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 43, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 43, true).await;
  let (name, place) = apart_place(&ground, "worker-a@run:16");
  let (transcript, payload) = claude_code_send(&place, "job-43", now_ms() - 60_000, program.id());

  // The door's row of the send, named by its liveness row, which the last process left open.
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('door-43', $1)"#,
      vec![
        json!({ "id": "door-43", "agent": name, "line": "worker", "provider": "deepseek",
                "state": "running", "startedAt": now_ms() - 60_000, "endedAt": null, "paneId": "w1:p2",
                "resident": { "place": place.path, "pid": program.id() } })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "opened_at",
           "written_at", "ending", "ended_at")
         VALUES ('door-43', 'job-43', 'worker', 's', 'working', $1, $1, 'restarted', $1)"#,
      vec![now_ms().into()],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:16".into(),
      ..in_flight("job-43", "worker-a", Some(7), None, Some(43))
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0, "the adopted place is kept");
  assert!(agency_server::apart_places::is_apart_place(&data, &name));
  assert_eq!(agency_server::queue::reconcile::pass(scratch.db(), &data).await.unwrap(), 0);
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 43).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // A sub-send of the round ends on words of its own, its stop kept from closing the run since the round still
  // owes a send, a word is submitted after it, and every pass runs again and again: the send stays kept and the
  // job running.
  let mid = now_ms();

  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(mid - 2),
              "message": { "id": "m0", "model": "deepseek-flash",
                           "content": [{ "type": "text", "text": "Leaving the check running." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(mid - 1) }),
    ],
  );
  agency_server::door::place_run::record_call(&place.path, "stop", &payload, mid, true, None).unwrap();
  agency_server::door::place_run::record_call(&place.path, "submit", &payload, mid + 1, false, None)
    .unwrap();

  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(kept_now(&scratch, "job-43").await, "no pass lets go of a send whose round goes on");
  }

  assert_eq!(job_state(&scratch, 43).await.0, "running");
  assert!(agency_server::apart_places::is_apart_place(&data, &name));

  // The program answers and its hooks close the run: the job ends with the last send's answer alone as its
  // report, the sub-send's words no part of it.
  claude_code_answers(&place, &transcript, &payload, "The Claude Code job's report.");

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &name) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &name),
    "the place ends with its send"
  );
  assert_eq!(
    job_state(&scratch, 43).await,
    ("reviewing".to_owned(), Some("The Claude Code job's report.".to_owned()))
  );
  assert_eq!(
    slot_now(&ground, &held.token).await.state,
    "active",
    "the job keeps its agent's seat under review"
  );

  let door =
    store::one(scratch.db(), r#"SELECT "body" FROM "agent_executions" WHERE "id" = 'door-43'"#, vec![])
      .await
      .unwrap()
      .unwrap()
      .try_get::<String>("", "body")
      .unwrap();

  assert!(!door.contains("\"endedAt\":null"), "the door's row is closed with the send: {door}");

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_session_s_send_on_a_claude_code_pane_is_adopted_and_its_end_reaches_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let mut ended = ground.events.subscribe::<SessionChanged>();
  let (name, place) = apart_place(&ground, "role-a@run:1");
  let (transcript, payload) = claude_code_send(&place, "role:9", now_ms() - 60_000, program.id());

  keep(
    scratch.db(),
    &InFlight {
      session: "role-a@run:1".into(),
      ..in_flight("role:9", "role-a", None, None, None)
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0);
  assert!(ended.ready().is_none(), "nothing ends while the send goes on");

  claude_code_answers(&place, &transcript, &payload, "Done.");

  let changed = tokio::time::timeout(std::time::Duration::from_secs(10), ended.next())
    .await
    .unwrap()
    .unwrap();
  let end = changed.end.expect("an end");

  assert_eq!((changed.session.as_str(), changed.run.as_str()), ("role-a@run:1", "role:9"));
  assert_eq!(end.answer.as_deref(), Some("Done."));

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &name) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &name),
    "the place ends with its send"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send's work parts as the job line names them, under the job's run name.
fn job_work(cwd: &str, run: &str) -> agent_session::WorkParts {
  agent_session::WorkParts {
    accounts: Default::default(),
    provider: "claude-code".into(),
    model: "claude-sonnet-5".into(),
    mapping: agent_session::Mapping {
      model: "claude-sonnet-5".into(),
      effort: None,
      tier: None,
      answer_tokens: None,
      thinking: None,
      thinking_budget: None,
      subagent_model: None,
    },
    resume: agent_session::Resume::Fresh,
    cwd: cwd.into(),
    name: run.into(),
    title: "a job".into(),
    chat: 0,
    unit: None,
    user: None,
    work_key: "worker".into(),
    hears_words: false,
    variables: Default::default(),
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_sent_is_kept_in_flight_while_it_goes_and_the_pickup_adopts_the_row_its_launch_wrote()
{
  use agency_server::herdr_backend::HerdrSessions;
  use agency_server::places::Places;
  use agent_session::{Apart, JobMark, Scope, Send, SendContext, SessionId, Sessions, Start};

  use crate::support::common;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let line = seeded(scratch.db(), home.path()).await;
  // The worker the job's sessions stand for is the test's person's, whose login its sends walk.
  crate::support::grounds::owned_session_agent(scratch.db(), "worker", "worker").await;

  deepseek_balance(&line, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;

  let config = home.path().join("config");

  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr = common::herdr::HerdrModel::stand(config.join("herdr").join("herdr.sock"));

  herdr.types_pastes();

  let at = |path: &std::path::Path| path.to_string_lossy().into_owned();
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
  let places = Places::new(
    Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr.socket.clone()))),
    Arc::default(),
  );

  agency_jobs::job_moments::wire(&places.ground);
  let ground = places.ground.clone();
  let sessions = Arc::new(HerdrSessions::new(places));

  // The worker's own place holds the run of an earlier job, long ended, which says nothing of a send on a
  // thrown-away session.
  agency_server::door::place_run::begin_run(
    &Place::of(&ground.roots.data, "worker").path,
    "job-70",
    "an earlier job",
    now_ms() - 3_600_000,
    Default::default(),
  )
  .unwrap();
  agency_server::door::place_run::end_run(
    &Place::of(&ground.roots.data, "worker").path,
    now_ms() - 3_000_000,
  )
  .unwrap();

  // A job's send as the job line sends it, on a thrown-away session of its role, on the provider named.
  let send_of = async |job: i64, provider: &str| {
    let started = sessions
      .start(Start {
        agent: "worker".into(),
        scope: Scope::Apart(Apart {
          provider: provider.into(),
          model: "claude-sonnet-5".into(),
          cwd: at(home.path()),
          role: Some("worker".into()),
          ..Apart::default()
        }),
      })
      .await
      .unwrap();
    let mut work = job_work(&at(home.path()), &format!("job-{job}"));

    work.provider = provider.into();

    let send = Send {
      session: started.id.clone(),
      prompt: "work".into(),
      context: SendContext {
        job: Some(JobMark { job, item: Some(1) }),
        work: Some(work),
        ..SendContext::default()
      },
    };

    (started.id, send)
  };

  // A job's send that ends: kept while it went, as its start's event says, and no longer kept once ended.
  let mut begun = ground.events.subscribe::<SessionChanged>();
  let (ended_session, send) = send_of(79, "codex").await;
  let ended = tokio::time::timeout(std::time::Duration::from_secs(20), sessions.send(send)).await;

  assert!(ended.is_ok(), "the send on a road that answers nothing ends");
  sessions.end(&ended_session).await.unwrap();
  assert_eq!(begun.ready().map(|started| started.run).as_deref(), Some("job-79"), "it went out");
  assert!(!kept_now(&scratch, "job-79").await, "a send that ended is no longer kept");

  // A job's send that goes on: its row stands under its run with the job, the session and no room, and the
  // queue's pass leaves it there although the worker's own place holds another run.
  running_job(&scratch, 78, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 78, true).await;
  let (session, send) = send_of(78, "claude-code").await;
  let sending = sessions.clone();
  let going = tokio::spawn(async move { sending.send(send).await });

  // The session carries the send a step before the store keeps it, so the wait is for the row.
  for _ in 0..600 {
    if kept_now(&scratch, "job-78").await || going.is_finished() {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(!going.is_finished(), "the job's send goes on");

  let kept = in_flight_sends(&scratch).await;
  let row = kept.iter().find(|send| send.run == "job-78").expect("the job's send is kept in flight");

  assert_eq!((row.job, row.chat_id, row.session.as_str()), (Some(78), None, session.0.as_str()));
  assert_eq!(row.agent, "worker");
  assert_eq!(reap_dead(&ground).await, 0);
  assert!(kept_now(&scratch, "job-78").await, "the queue's pass leaves a running job's send kept");

  // The process carrying it goes away under it, leaving the row its launch wrote; the next start adopts the
  // job from that row, its session's place standing as a Claude Code pane's with the send going.
  going.abort();
  let _ = going.await;

  let left = in_flight_sends(&scratch).await;
  let row = left
    .iter()
    .find(|send| send.run == "job-78")
    .expect("the launch's row outlives its process");
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  // The run's hooks write into a place of its own named after the program's own session, as a job's stage send
  // does, not after the session the row keeps; the place is found by the run its record names.
  let own = SessionId(format!("{}@0a1b2c3d-4e5f", row.agent));
  let name = agency_server::apart_places::place_name(&own);

  agency_server::apart_places::mark(&ground, &name, &own, None).unwrap();

  let place = Place::of(&ground.roots.data, &name);
  let (transcript, payload) = claude_code_send(&place, "job-78", now_ms() - 60_000, program.id());

  assert_eq!(place_name_of(&ground.roots.data, row), name);
  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0, "the adopted place is kept");
  assert!(agency_server::apart_places::is_apart_place(&ground.roots.data, &name));
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 78).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  claude_code_answers(&place, &transcript, &payload, "The relaunched job's report.");

  for _ in 0..80 {
    if job_state(&scratch, 78).await.0 != "running" && !kept_now(&scratch, "job-78").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(
    job_state(&scratch, 78).await,
    ("reviewing".to_owned(), Some("The relaunched job's report.".to_owned()))
  );
  assert!(!kept_now(&scratch, "job-78").await);

  let _ = program.kill();
  let _ = program.wait();
}

// Every pass that runs on a clock over what sends leave, run once: the executions' reconciliation, the
// reap of dead sends, the reap of jobs left running, the run sweep, the jobs' leases and the slots' line.
async fn every_pass(ground: &Ground) {
  let running = agency_server::queue::running::Running::new(ground.db.clone(), &ground.machine(), None);

  agency_server::queue::reconcile::pass(&ground.db, &ground.roots.data).await.unwrap();
  reap_dead(ground).await;
  reap_stale(ground).await.unwrap();
  agency_server::run_sweep::pass(ground, &agency_jobs::Pipeline).await.unwrap();
  agency_jobs::job_leases::pass(&ground.db, ground.vars(), &ground.roots.home)
    .await
    .unwrap();
  dispatch::reclaim_bound(&ground.db, &ground.events, &running).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_in_a_pane_of_its_own_stays_kept_through_every_pass_and_is_adopted_through_its_liveness()
 {
  use agency_server::herdr_backend::HerdrSessions;
  use agency_server::places::Places;
  use agent_session::{Apart, JobMark, Scope, Send, SendContext, Sessions, Start};

  use crate::support::common;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let line = seeded(scratch.db(), home.path()).await;
  // The worker the job's sessions stand for is the test's person's, whose login its sends walk.
  crate::support::grounds::owned_session_agent(scratch.db(), "worker", "worker").await;

  deepseek_balance(&line, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;

  let config = home.path().join("config");

  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr = common::herdr::HerdrModel::stand(config.join("herdr").join("herdr.sock"));

  herdr.types_pastes();

  let at = |path: &std::path::Path| path.to_string_lossy().into_owned();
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
  let places = Places::new(
    Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr.socket.clone()))),
    Arc::default(),
  );

  agency_jobs::job_moments::wire(&places.ground);
  let ground = places.ground.clone();
  let sessions = Arc::new(HerdrSessions::new(places.clone()));

  // A job's send as the job line sends it on Claude Code's own provider: a pane of its own, no place.
  running_job(&scratch, 80, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 80, true).await;
  let started = sessions
    .start(Start {
      agent: "worker".into(),
      scope: Scope::Apart(Apart {
        provider: "claude-code".into(),
        model: "claude-sonnet-5".into(),
        cwd: at(home.path()),
        role: Some("worker".into()),
        ..Apart::default()
      }),
    })
    .await
    .unwrap();
  let send = Send {
    session: started.id.clone(),
    prompt: "work".into(),
    context: SendContext {
      job: Some(JobMark {
        job: 80,
        item: Some(1),
      }),
      work: Some(job_work(&at(home.path()), "job-80")),
      ..SendContext::default()
    },
  };
  let sending = sessions.clone();
  let going = tokio::spawn(async move { sending.send(send).await });

  // The session carries the send a step before the store keeps it, so the wait is for the row.
  for _ in 0..600 {
    if kept_now(&scratch, "job-80").await || going.is_finished() {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(!going.is_finished(), "the job's send goes on");
  assert!(kept_now(&scratch, "job-80").await, "the launch keeps the job's send in flight");

  // The pane as the door leaves it: the program in a pane of its own, the execution the run opened and its
  // liveness row under the run's name, and the session's transcript with a first send ended and a word
  // still queued, so the round goes on.
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();
  let (_, pane) = herdr.workspace("a job", serde_json::Value::Null, Some(&["claude"]));
  let began = now_ms() - 60_000;
  let transcript = home.path().join("session-80.jsonl");

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('own-80', $1)"#,
      vec![
        json!({ "id": "own-80", "agent": null, "line": "worker", "provider": "claude-code",
                "parent": "job-80", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": pane, "panePath": true, "sessionId": "session-80" })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ('own-80', 'job-80', 'worker', 'session-80', 'working', $1, $2, $3, $4, $5, $5)"#,
      vec![
        pane.clone().into(),
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } }),
      json!({ "type": "assistant", "timestamp": stamp(began + 20),
              "message": { "id": "m1", "content": [{ "type": "text", "text": "Started; a check runs." }] } }),
      json!({ "type": "queue-operation", "operation": "enqueue", "timestamp": stamp(began + 30) }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 40) }),
    ],
  );

  // The process before left the first assistant line filed, as a live send's writer does.
  scratch
    .run(
      r#"INSERT INTO "agent_log" ("agent", "run", "at", "kind", "text", "job_id", "source_id", "source_block")
         VALUES ('worker', 'job-80', $1, 'text', 'Started; a check runs.', 80, 'm1', 0)"#,
      vec![(began + 20).into()],
    )
    .await;

  // Every pass, again and again, leaves the send of a round still going kept, and its job running.
  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(kept_now(&scratch, "job-80").await, "no pass lets go of a send whose round goes on");
  }

  assert_eq!(job_state(&scratch, 80).await.0, "running");

  // The process carrying it goes away; the next start adopts the job through its execution's liveness row.
  going.abort();
  let _ = going.await;

  let row = in_flight_sends(&scratch).await.into_iter().find(|send| send.run == "job-80");

  assert!(row.is_some(), "the launch's row outlives its process");
  assert_eq!(
    own_pane(scratch.db(), "job-80")
      .await
      .unwrap()
      .map(|found| (found.execution, found.pane)),
    Some(("own-80".to_owned(), Some(pane.clone())))
  );
  // A liveness row whose records cannot be read is an error naming the run, never a send with no pane.
  scratch
    .run(r#"UPDATE "run_liveness" SET "records" = 'not json' WHERE "run" = 'job-80'"#, vec![])
    .await;

  let why = own_pane(scratch.db(), "job-80").await.expect_err("the records cannot be read");

  assert!(why.contains("job-80") && why.contains("records"), "{why}");
  scratch
    .run(
      r#"UPDATE "run_liveness" SET "records" = $1 WHERE "run" = 'job-80'"#,
      vec![json!([transcript]).to_string().into()],
    )
    .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The next process holds no thrown-away session of its own, and still answers the carried one's state by
  // its id while the send goes on (docs/sessions.md, 「A restart hands the session over」).
  let restarted = HerdrSessions::new(places.clone());

  assert!(
    restarted.read_state(&started.id, None).await.is_ok(),
    "the carried session's state answers by its id"
  );

  // A word said to the job, whose session this process does not hold, is never refused as ended: it goes
  // into the picked-up send while its program reads working, at once where the send already listens and
  // otherwise on the pass that offers kept words again (docs/agent-control.md, 「Words for a running job」).
  scratch
    .run(
      r#"UPDATE "jobs" SET "session_id" = $1 WHERE "id" = 80"#,
      vec![started.id.0.clone().into()],
    )
    .await;
  herdr.agent_status(&pane, "working");

  let word = "check the other branch too";
  let ask = agency_jobs::words::asked(json!({ "words": word })).unwrap();
  let said = agency_jobs::words::to_job_named(ground.clone(), 80, ask)
    .await
    .expect("words to a running job are taken");

  assert_eq!(said.job_id, Some(80));
  assert!(
    matches!(serde_json::to_value(said.said).unwrap().as_str(), Some("delivered" | "kept")),
    "{said:?}"
  );

  let typed = |herdr: &common::herdr::HerdrModel| {
    herdr.prompts().iter().any(|(target, text)| target == &pane && text == word)
  };

  for _ in 0..600 {
    if typed(&herdr) {
      break;
    }

    agency_jobs::job_words::offer_kept(scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(typed(&herdr), "the word went into the picked-up send: {:?}", herdr.prompts());

  let unhanded = || async {
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = 80 AND "handed_at" IS NULL"#,
        vec![],
      )
      .await
  };

  for _ in 0..600 {
    if unhanded().await == 0 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(unhanded().await, 0, "a word the send took is no longer kept for its next send");

  // A note added to the job's item while it runs reaches the same send: the job service's event pass reads its
  // `note.created`, keeps it for the job and hands it to the picked-up send behind the paragraph naming it a
  // note of the item (docs/agent-control.md, 「Words for a running job」).
  let (peers, vars) = crate::support::peers::stand().await;
  let note = "Also update the operator's guide.";

  agency_server::queue::settings::set(scratch.db(), agency_jobs::watches::job_events::CURSOR_KEY, "10")
    .await
    .unwrap();
  peers.lock().unwrap().events = vec![json!({
    "id": 11, "kind": "note.created", "at": 11,
    "data": { "id": 5, "itemId": 1, "text": note, "actorName": "chat-agent", "labels": {}, "createdAt": now_ms() },
  })];
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(scratch.db(), house.path());

  agency_jobs::watches::job_events::pass(scratch.db(), &vars, &crate::support::gates::none(), &own)
    .await
    .unwrap();

  let noted = |herdr: &common::herdr::HerdrModel| {
    herdr.prompts().iter().any(|(target, text)| {
      target == &pane
        && text.starts_with("Job#1,")
        && text.contains("A note was added to this item by chat-agent")
        && text.ends_with(note)
    })
  };

  for _ in 0..600 {
    if noted(&herdr) {
      break;
    }

    agency_jobs::job_words::offer_kept(scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(noted(&herdr), "the note went into the picked-up send: {:?}", herdr.prompts());

  for _ in 0..600 {
    if unhanded().await == 0 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(unhanded().await, 0, "a note the send took is no longer kept for its next send");

  // The job's report ends with what it was told while it ran: the word and the note, each as said.
  let report = agency_jobs::words::with_words(scratch.db(), 80, None)
    .await
    .unwrap()
    .expect("a report of words");

  assert!(report.contains(word) && report.contains(note), "{report}");

  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(
      kept_now(&scratch, "job-80").await,
      "the adopted send stays kept while its round goes on"
    );
  }

  assert_eq!(job_state(&scratch, 80).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // What the send writes while it is carried is filed as it goes, so the log a screen follows moves rather
  // than standing at the line the restart left, and the line the process before filed is not filed again.
  transcribe(
    &transcript,
    &[json!({ "type": "assistant", "timestamp": stamp(now_ms()),
              "message": { "id": "m-going", "content": [{ "type": "text", "text": "A look under way." }] } })],
  );

  for _ in 0..80 {
    if logged(&scratch, "job-80", "A look under way.").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    logged(&scratch, "job-80", "A look under way.").await,
    "the picked-up send's log follows it as it goes"
  );
  assert_eq!(
    logged_count(&scratch, "job-80", "Started; a check runs.").await,
    1,
    "a line the process before filed is not filed again"
  );
  assert!(kept_now(&scratch, "job-80").await, "the log follows while the send still runs");

  // The queued word is taken and answered, and the round ends: the job ends with its report.
  let now = now_ms();

  transcribe(
    &transcript,
    &[
      json!({ "type": "queue-operation", "operation": "dequeue", "timestamp": stamp(now) }),
      json!({ "type": "user", "timestamp": stamp(now + 1), "message": { "content": "the check ended" } }),
      json!({ "type": "assistant", "timestamp": stamp(now + 2),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The final report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(now + 3) }),
    ],
  );

  // The job's end is written as its send's end is handed back, and the send is let go after it.
  for _ in 0..80 {
    if job_state(&scratch, 80).await.0 != "running" && !kept_now(&scratch, "job-80").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  let (state, report) = job_state(&scratch, 80).await;

  assert_eq!(state, "reviewing");
  assert!(report.unwrap_or_default().contains("The final report."));
  assert!(!kept_now(&scratch, "job-80").await);

  for _ in 0..40 {
    if !herdr.panes().iter().any(|one| one.id == pane) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(
    !herdr.panes().iter().any(|one| one.id == pane),
    "the pane of its own is closed with the send"
  );

  let _ = program.kill();
  let _ = program.wait();
}

#[test]
fn a_send_in_a_pane_of_its_own_its_program_never_took_is_lost_however_long_the_program_stands() {
  let home = tempfile::tempdir().unwrap();
  let transcript = home.path().join("session.jsonl");
  let began = now_ms() - 60_000;
  let pane = own_pane_of(&transcript, began);

  // No transcript at all: the program never took the words.
  assert_eq!(standing_in_pane(&pane), Standing::Lost);

  // Words of an earlier send before the execution began say nothing of this one.
  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began - 10_000), "message": { "content": "an older send" } }),
    ],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Lost);

  // Once the words stand in the transcript since the execution began, the send goes on while its program does.
  transcribe(
    &transcript,
    &[json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } })],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Going);
}

#[tokio::test]
async fn an_adopted_send_no_job_holds_is_cut_at_the_bound_of_an_adopted_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let bound = policy::resident_run::RESIDENT_RUN.adopted_bound_minutes as i64 * 60_000;
  let mut send = in_flight("voyager-run", "voyager", Some(7), None, None);

  assert_eq!(over_bound(&ground, &send, false, send.started_at + bound - 1).await, None);

  let cut = over_bound(&ground, &send, false, send.started_at + bound)
    .await
    .expect("cut at the bound");

  assert!(cut.contains(&(bound / 60_000).to_string()), "the reason names the bound: {cut}");

  // A job's send is held to the job's own bound, which is no shorter here, and marks its job stopped.
  send.job = Some(5);
  running_job(&scratch, 5, now_ms()).await;
  assert_eq!(over_bound(&ground, &send, false, send.started_at + bound - 1).await, None);
}
