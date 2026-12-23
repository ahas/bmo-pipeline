//! A job's send on a thrown-away session, read from that session's place, which the sweep at start keeps while the
//! send goes on and which is ended with the send; a job's send no record names is reaped as before.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_on_a_thrown_away_session_is_adopted_from_its_place_and_its_place_ends_with_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 41, now_ms() - 20 * 60 * 1000).await;

  // The process before held the job's slot, bound to its run, and left its send going in the program of
  // the session's own place; another session's place it left carries no send.
  let held = job_slot(&ground, 41, true).await;
  let (adopted, place) = apart_place(&ground, "worker-a@run:13");
  let (idle, _) = apart_place(&ground, "worker-a@run:12");

  std::fs::write(
    place.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:13".into(),
      ..in_flight("job-41", "worker-a", Some(7), None, Some(41))
    },
  )
  .await;
  started(&place, "j", "job-41");

  assert_eq!(place_name_of(&data, &in_flight_sends(&scratch).await[0]), adopted);
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The sweep at start ends the place carrying no send and keeps the adopted one.
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(!agency_server::apart_places::is_apart_place(&data, &idle), "the idle place is ended");
  assert!(
    agency_server::apart_places::is_apart_place(&data, &adopted),
    "the adopted place is kept"
  );

  // The pass ending a job left running leaves the adopted one: it stays running with its slot, seen.
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 41).await.0, "running");
  assert_eq!(
    dispatch::bound_leases(&ground.db).await.unwrap(),
    vec![(held.token.clone(), "job-41".to_owned(), true)]
  );
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // The send ends in its place's record: the job ends through its own end path, its slot is given back
  // and the session's place is ended with it.
  answered(&place, "j", "The thrown-away session's report.");

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &adopted) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &adopted),
    "the place ends with its send"
  );
  assert_eq!(
    job_state(&scratch, 41).await,
    ("reviewing".to_owned(), Some("The thrown-away session's report.".to_owned()))
  );

  // Under review the job keeps its agent's seat.
  let given = slot_now(&ground, &held.token).await;

  assert_eq!((given.state.as_str(), given.ended_by.as_deref()), ("active", None), "{given:?}");
  assert!(in_flight_sends(&scratch).await.is_empty());

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test]
async fn a_job_s_send_on_a_thrown_away_session_no_record_names_is_reaped_and_its_place_ended() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 42, now_ms() - 20 * 60 * 1000).await;

  let (name, _) = apart_place(&ground, "worker-a@run:14");

  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:14".into(),
      ..in_flight("job-42", "worker-a", Some(7), None, Some(42))
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(in_flight_sends(&scratch).await.is_empty(), "the lost job's send is left to the reap");
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(!agency_server::apart_places::is_apart_place(&data, &name), "its place is ended");
  assert_eq!(reap_stale(&ground).await.unwrap(), 1);

  let (state, report) = job_state(&scratch, 42).await;

  assert_eq!(state, "stopped");
  assert!(report.unwrap_or_default().starts_with(agency_jobs::control::work::REAPED));
}

// A job's send left in its place's inbox with no program recorded there was never taken: the process that would
// have started its program is gone, so the pickup lets it go for its job to be launched again rather than keeping
// it for a program nobody starts (docs/sessions.md, 「A restart hands the session over」).
#[tokio::test]
async fn a_job_s_send_still_in_its_inbox_with_no_program_is_let_go_at_start() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 43, now_ms() - 20 * 60 * 1000).await;

  let (_, place) = apart_place(&ground, "worker-a@run:15");
  let send = InFlight {
    session: "worker-a@run:15".into(),
    ..in_flight("job-43", "worker-a", Some(7), None, Some(43))
  };

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(place.path.join("inbox/000-w.json"), json!({ "id": "w", "name": "job-43" }).to_string())
    .unwrap();
  keep(scratch.db(), &send).await;

  assert_eq!(standing(&place, &send), Standing::Going, "it waits in the inbox");
  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(
    in_flight_sends(&scratch).await.is_empty(),
    "the send no program took is let go, not kept"
  );
}
