//! A job's send read in its hooks' place has the pane of its own it went out in closed once its end is handed back,
//! goes on across the restart while the program of that pane runs though the place records none, and, where that
//! program did not outlive the restart, is let go and its job goes out again on the session the program worked in. A
//! job's send whose end is handed back keeps that session for its review's next send, whether the send answered or
//! ended failed.

use super::*;

#[tokio::test]
async fn a_send_its_pane_of_its_own_never_took_is_ended_at_start_and_a_job_s_is_launched_again() {
  use agency_jobs::control::work::{RESUMED, resume_launches};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let began = now_ms() - 20 * 60 * 1000;

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  // Two sends in panes of their own whose programs never took their words: a research run's, which no job
  // holds, and a job's. Each program stands — this process — and each transcript holds nothing since its
  // execution began.
  let identity = agent_host::identity::ProcessIdentity::of(std::process::id() as i32).unwrap();

  for (run, agent, job) in [("research-1", "voyager", None), ("job-7191", "worker-a", Some(7191))] {
    let execution = format!("own-{run}");
    let transcript = home.path().join(format!("{run}.jsonl"));

    scratch
      .run(
        r#"INSERT INTO "agent_executions" ("id", "body") VALUES ($1, $2)"#,
        vec![
          execution.clone().into(),
          json!({ "id": execution, "agent": null, "line": "worker", "provider": "claude-code",
                  "parent": run, "state": "running", "startedAt": began, "endedAt": null })
          .to_string()
          .into(),
        ],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "program_pid",
             "program_birth", "records", "opened_at", "written_at")
           VALUES ($1, $2, 'worker', 's', 'working', $3, $4, $5, $6, $6)"#,
        vec![
          execution.into(),
          run.into(),
          i64::from(identity.pid).into(),
          identity.birth.clone().into(),
          json!([transcript]).to_string().into(),
          began.into(),
        ],
      )
      .await;

    keep(scratch.db(), &in_flight(run, agent, Some(7), None, job)).await;
  }

  running_job(&scratch, 7191, began).await;
  scratch
    .run(r#"UPDATE "jobs" SET "owed_words" = 'the work' WHERE "id" = 7191"#, vec![])
    .await;

  let mut ended = ground.events.subscribe::<SessionChanged>();

  assert_eq!(at_start(&ground).await.unwrap(), 2);

  // The research run's send ends failed for its caller, and the job's is let go: neither is kept, and each
  // execution the send opened is closed.
  assert!(!kept_now(&scratch, "research-1").await);
  assert!(!kept_now(&scratch, "job-7191").await);
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) AS "n" FROM "agent_executions" WHERE ("body"::jsonb)->>'endedAt' IS NULL"#,
        vec![],
      )
      .await,
    0
  );

  let changed = ended.ready().expect("the research run's end is published");
  let end = changed.end.expect("an end");

  assert_eq!(changed.session, "voyager@worker");
  assert!(end.reason.unwrap_or_default().contains("no record its program keeps names it"));
  assert!(ended.ready().is_none(), "the job's send publishes no end: its job goes on");

  // The job is launched again from the words it keeps, carried before the pass that ends a job left running
  // reads it, so that pass leaves it. This ground stands no places, so the launch itself ends failed saying so.
  assert_eq!(resume_launches(&ground, None::<agency_server::herdr_backend::Shared>).await, 1);
  assert!(logged(&scratch, "job-7191", RESUMED).await);
  reap_stale(&ground).await.unwrap();

  for _ in 0..100 {
    if job_state(&scratch, 7191).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
  }

  let (state, report) = job_state(&scratch, 7191).await;
  let report = report.unwrap_or_default();

  assert_eq!(state, "stopped");
  assert!(report.contains("agency stands no places"), "the launch ran again: {report}");
  assert!(!report.contains(agency_jobs::control::work::REAPED), "the job was not reaped: {report}");
}

// The place a run in a pane of its own keeps for its hooks outlives a restart while that run is a send kept in
// flight, so its stops stay held for the rest of the send, and is ended with that send's end; one whose run
// is no send in flight is ended by the sweep (docs/agent-control.md, 「What a resident send reads」).
#[tokio::test]
async fn a_hooks_place_of_a_send_kept_in_flight_outlives_the_sweep_and_ends_with_its_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let data = ground.roots.data.clone();
  let (going, going_place) = apart_place(&ground, "worker-a@3c1e0b7a-0d5e-4a4f-9a54-6f2d8f1b2c01");
  let (left, left_place) = apart_place(&ground, "worker-a@9b7d2e44-51f0-4c3a-8e1b-0a6c5d4e3f02");

  for (place, run) in [(&going_place, "job-51"), (&left_place, "job-50")] {
    agency_server::door::place_run::begin_run(&place.path, run, "a job", now_ms(), Default::default())
      .unwrap();
  }
  keep(scratch.db(), &in_flight("job-51", "worker-a", None, None, Some(51))).await;

  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(
    agency_server::apart_places::is_apart_place(&data, &going),
    "the running send's place is kept"
  );
  assert!(
    !agency_server::apart_places::is_apart_place(&data, &left),
    "the ended run's place is ended"
  );

  agency_server::apart_places::end_run_places(&ground, "job-51", "worker-a").await;

  assert!(!going_place.path.exists(), "the place ends with its send");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_read_in_its_hooks_place_has_its_pane_of_its_own_closed_once_its_end_is_handed_back() {
  use crate::support::common::herdr::HerdrModel;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let mut ground = seeded(scratch.db(), home.path()).await;
  let herdr = HerdrModel::stand(home.path().join("herdr.sock"));

  herdr.types_pastes();

  ground.herdr = Some(herdr::Herdr::there(herdr.socket.clone()));

  let ground = crate::piped::piped(ground);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 44, now_ms() - 20 * 60 * 1000).await;

  // The job's send as the worker line sends it: its program in a pane of its own, its hooks writing into a place
  // of the run's own, where the program wrote its end while no process carried the send.
  let (_, place) = apart_place(&ground, "worker-a@run:17");
  let (transcript, payload) = claude_code_send(&place, "job-44", now_ms() - 60_000, program.id());
  let (_, pane) = herdr.workspace("a job", serde_json::Value::Null, Some(&["program"]));

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('own-44', $1)"#,
      vec![
        json!({ "id": "own-44", "line": "worker", "provider": "claude-code", "state": "running",
                "startedAt": now_ms() - 60_000, "endedAt": null, "paneId": pane })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "records",
           "opened_at", "written_at")
         VALUES ('own-44', 'job-44', 'worker', 's', 'working', $1, $2, $3, $3)"#,
      vec![pane.clone().into(), json!([transcript]).to_string().into(), now_ms().into()],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:17".into(),
      ..in_flight("job-44", "worker-a", None, None, Some(44))
    },
  )
  .await;
  claude_code_answers(&place, &transcript, &payload, "The job's report.");

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(
    !herdr.panes().iter().any(|one| one.id == pane),
    "the pane of its own is closed with the send read in its place"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send as the worker line sends it, left going by the process before: its program, `program`, in a pane
// of its own that its execution's liveness row names, its hooks writing into a place of the run's own that
// records no program of its own, and the words of its send kept on its row. Answers the place, the transcript and
// the hooks' payload.
async fn job_in_a_pane_of_its_own(
  scratch: &Scratch,
  ground: &Ground,
  id: i64,
  program: u32,
) -> (Place, std::path::PathBuf, serde_json::Value) {
  let run = format!("job-{id}");
  let execution = format!("own-{id}");
  let session = format!("worker-a@run:{id}");
  let identity = agent_host::identity::ProcessIdentity::of(program as i32).unwrap();
  let began = now_ms() - 60_000;

  running_job(scratch, id, now_ms() - 20 * 60 * 1000).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'the stage''s words' WHERE "id" = $1"#,
      vec![id.into()],
    )
    .await;

  let (_, place) = apart_place(ground, &session);
  let (transcript, payload) = claude_code_send(&place, &run, began, program);

  std::fs::remove_file(place.path.join("running.json")).unwrap();
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ($1, $2)"#,
      vec![
        execution.clone().into(),
        json!({ "id": execution, "line": "worker", "provider": "claude-code", "model": "deepseek-flash",
                "effort": "high", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": "w9:p2" })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ($1, $2, 'worker', 's', 'working', 'w9:p2', $3, $4, $5, $6, $6)"#,
      vec![
        execution.into(),
        run.clone().into(),
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session,
      ..in_flight(&run, "worker-a", None, None, Some(id))
    },
  )
  .await;

  (place, transcript, payload)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_read_in_its_hooks_place_goes_on_across_the_restart_while_its_pane_s_program_runs() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, transcript, payload) = job_in_a_pane_of_its_own(&scratch, &ground, 91, program.id()).await;

  assert!(program_stands(&place, own_pane(scratch.db(), "job-91").await.unwrap().as_ref()));
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The place records no program, so a wait reading it there would end the send within the looks a gone
  // program is confirmed on: the job is still running past them.
  let policy = &policy::resident_run::RESIDENT_RUN;
  let looks = std::time::Duration::from_millis(policy.inbox_poll_ms * u64::from(policy.gone_looks + 2));
  let past = std::time::Instant::now() + looks;

  while std::time::Instant::now() < past && job_state(&scratch, 91).await.0 == "running" {
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(job_state(&scratch, 91).await, ("running".to_owned(), None));
  assert!(program.try_wait().unwrap().is_none(), "the program goes on");

  // The program ends its send: the job ends with its report.
  claude_code_answers(&place, &transcript, &payload, "The stage's report.");

  for _ in 0..80 {
    if job_state(&scratch, 91).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(
    job_state(&scratch, 91).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned()))
  );

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_whose_program_did_not_outlive_the_restart_goes_out_again_on_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let checkout = home.path().join("worker-a");

  // A git checkout on no item's branch, so the send launched again carries no preamble bundle.
  std::fs::create_dir_all(&checkout).unwrap();
  crate::support::git::git(&["-C", &crate::support::git::at(&checkout), "init", "--quiet"]);
  crate::support::rows::repository(scratch.db(), "worker-a", &checkout.to_string_lossy(), &[]).await;

  let (place, _, _) = job_in_a_pane_of_its_own(&scratch, &ground, 92, program.id()).await;

  // The program worked on the road the job takes now, so the job goes on in that session itself.
  scratch
    .run(
      r#"UPDATE "agent_executions" SET "body" = replace("body", '"claude-code"', '"deepseek"') WHERE "id" = 'own-92'"#,
      vec![],
    )
    .await;
  program.kill().unwrap();
  program.wait().unwrap();

  let mut send = in_flight_sends(&scratch).await.pop().unwrap();

  send.key = Some("job-92-worker-a@run:92".into());
  keep(scratch.db(), &send).await;

  assert!(!program_stands(&place, own_pane(scratch.db(), "job-92").await.unwrap().as_ref()));
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // A send repeated under the send's key, as a pipeline apart makes it, reads the end as let go, naming the
  // session the job goes on in.
  let end = agency_server::send_keys::kept(scratch.db(), "worker-a@run:92", "job-92-worker-a@run:92")
    .await
    .unwrap()
    .end;

  assert_eq!(
    (end.ending.as_deref(), end.continues.as_deref()),
    (Some(agency_server::run_pickup::LET_GO), Some("session-s"))
  );

  // The send is no longer kept, and the job, still running, keeps the session its program worked in and the
  // resume words ahead of its send's, for the launches after the pickup to carry it on.
  assert!(in_flight_sends(&scratch).await.is_empty());

  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_session", "owed_words" FROM "jobs" WHERE "id" = 92"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();
  let session: agency_server::job_listener::Resumed =
    serde_json::from_str(&row.try_get::<String>("", "review_session").unwrap()).unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "running");
  assert_eq!(
    (session.provider.as_str(), session.model.as_str(), session.session.as_str()),
    ("deepseek", "deepseek-flash", "session-s")
  );
  assert_eq!(
    row.try_get::<String>("", "owed_words").unwrap(),
    format!("{}\n\nthe stage's words", policy::resident_run::RESIDENT_RUN.resumed_words)
  );

  // The launches after the pickup carry the job on: its send goes out on the session its program worked in,
  // the resume words ahead of its own, and the job ends the send with its report.
  let sessions = crate::support::stand_in::StandIn::answering(&[("The stage's report.", "session-s")]);

  assert_eq!(agency_jobs::control::work::resume_launches(&ground, Some(sessions.clone())).await, 1);

  for _ in 0..400 {
    if job_state(&scratch, 92).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
  }

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!((sends[0].0.as_str(), sends[0].1.as_deref()), ("deepseek", Some("session-s")));
  assert_eq!(
    sends[0].2,
    format!("{}\n\nthe stage's words", policy::resident_run::RESIDENT_RUN.resumed_words)
  );
  assert_eq!(
    job_state(&scratch, 92).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned()))
  );
}

// A job's send that outlived agency's restart and ended on the new server keeps the session its program worked
// in for the review's next send, exactly as an end the launching process read itself keeps it: the session, the
// road and the effort its own record names, with the account and the command key the job's row holds carried
// over, since no record of the program states them. An earlier send's session never stands in its place, and a
// send that ends failed or cut keeps it as one that answers does
// (docs/sessions.md, 「A restart hands the session over」; docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_picked_up_and_answered_keeps_its_session_for_the_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, transcript, payload) = job_in_a_pane_of_its_own(&scratch, &ground, 93, program.id()).await;

  // The program worked on the road the job takes now, and the session an earlier send left stands on the row.
  on_the_job_s_road(&scratch, 93).await;
  let earlier = json!({
    "provider": "claude-code",
    "account": "acct-1",
    "model": "claude-pro",
    "session": "an-earlier-session",
    "effort": "low",
    "prefix": "key-1",
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = 93"#,
      vec![earlier.to_string().into()],
    )
    .await;

  // The send's answer is in its transcript when the server starts: its end is handed back there and then.
  claude_code_answers(&place, &transcript, &payload, "The stage's report.");

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  assert_eq!(
    job_state(&scratch, 93).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned())),
    "an answered send goes to its review, however it was picked up"
  );
  assert_eq!(
    kept_session(&scratch, 93).await,
    json!({
      "provider": "deepseek",
      "account": "acct-1",
      "model": "deepseek-flash",
      "session": "session-s",
      "effort": "high",
      "prefix": "key-1",
    }),
    "the session its program worked in, on the road that send went out with"
  );

  let kept: agency_server::job_listener::Resumed =
    serde_json::from_value(kept_session(&scratch, 93).await).unwrap();

  assert!(
    kept.on(
      &agency_server::road::Road {
        provider: "deepseek".to_owned(),
        account: Some("acct-1".to_owned()),
        model: "deepseek-flash".to_owned(),
      },
      Some("high"),
    ),
    "the review's next send goes on in it rather than opening a fresh session: {kept:?}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// The same send ending failed instead of answering, with nothing standing on the row: the session it worked in is
// kept just the same, so the job's end names its reason and the next send is not thrown onto a fresh session for
// want of a name.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_picked_up_and_failed_keeps_its_session_for_the_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, _, _) = job_in_a_pane_of_its_own(&scratch, &ground, 94, program.id()).await;

  on_the_job_s_road(&scratch, 94).await;

  // The send's own record says how it came out: it went in, and the failure that ended the program closed it.
  started(&place, "j", "job-94");
  append(&place, json!({ "kind": "failed", "id": "j", "text": "the engine refused the session" }));
  append(&place, json!({ "kind": "end", "id": "j" }));

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  let (state, report) = job_state(&scratch, 94).await;

  assert_eq!(state, "ended", "a send that ended failed ends its job rather than reporting");
  assert!(
    report.as_deref().is_some_and(|why| why.contains("the engine refused the session")),
    "its failure is what the job is told: {report:?}"
  );

  let kept = kept_session(&scratch, 94).await;

  assert_eq!(
    (
      kept["provider"].as_str(),
      kept["model"].as_str(),
      kept["session"].as_str(),
      kept["effort"].as_str(),
    ),
    (Some("deepseek"), Some("deepseek-flash"), Some("session-s"), Some("high")),
    "{kept}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send a standing program in its thrown-away session's place carried, as agency's restart left it while the
// gateway in front of its road restarted: the program took the send and wrote a step of it, and the hook of the
// request that failed then closed the place's run before the step and the error reached the transcript. The
// send's open row is the standing program's, which names the session it went out on and no pane of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_a_standing_program_carried_failing_on_its_restarting_road_keeps_its_session_and_waits()
 {
  use agency_server::door::place_run::record_call;
  use agency_server::lines::place::FAILURE_KIND;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();
  let began = now_ms() - 60_000;
  let session = "worker-a@run:95".to_owned();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 95, now_ms() - 20 * 60 * 1000).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'the stage''s words', "roads" = $1 WHERE "id" = 95"#,
      vec![r#"[{"provider":"registered","model":"example-q4","account":null}]"#.into()],
    )
    .await;

  let (_, place) = apart_place(&ground, &session);
  let (transcript, payload) = claude_code_send(&place, "job-95", began, program.id());

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('resident-95', $1)"#,
      vec![
        json!({ "id": "resident-95", "line": "worker", "provider": "registered", "model": "example-q4",
                "effort": "high", "sessionId": "s", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": "w9:p2",
                "resident": { "place": place.path, "record": transcript, "from": 0, "pid": identity.pid,
                              "birth": identity.birth } })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ('resident-95', 'job-95', 'worker', 's', 'working', 'w9:p2', $1, $2, $3, $4, $4)"#,
      vec![
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session,
      ..in_flight("job-95", "worker-a", None, None, Some(95))
    },
  )
  .await;

  let mut failed = payload.clone();

  failed["hook_event_name"] = json!("StopFailure");
  failed["error"] = json!("server_error");
  failed["last_assistant_message"] = json!(NO_TABLE);
  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 10), "message": { "id": "m1", "content": [
      { "type": "text", "text": "Now let me read the filter bar." },
      { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
    ],
  );
  record_call(&place.path, FAILURE_KIND, &failed, now_ms(), false, None).unwrap();

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  assert_eq!(
    job_state(&scratch, 95).await.0,
    "running",
    "the job waits for its road rather than going to its review on a step's words"
  );

  let kept = kept_session(&scratch, 95).await;

  assert_eq!(
    (
      kept["provider"].as_str(),
      kept["model"].as_str(),
      kept["session"].as_str(),
      kept["effort"].as_str(),
    ),
    (Some("registered"), Some("example-q4"), Some("s"), Some("high")),
    "the session the standing program worked in is kept for the job's next send: {kept}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// The send's execution row naming the road the job takes, as the job's own order puts it on it.
async fn on_the_job_s_road(scratch: &Scratch, id: i64) {
  scratch
    .run(
      r#"UPDATE "agent_executions" SET "body" = replace("body", '"claude-code"', '"deepseek"') WHERE "id" = $1"#,
      vec![format!("own-{id}").into()],
    )
    .await;
}

// The session the job's review keeps, as its row holds it; null where it keeps none.
async fn kept_session(scratch: &Scratch, id: i64) -> serde_json::Value {
  store::one(scratch.db(), r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .unwrap()
    .and_then(|row| row.try_get::<Option<String>>("", "review_session").ok().flatten())
    .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
    .unwrap_or(serde_json::Value::Null)
}
