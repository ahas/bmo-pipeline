//! Plans worked in parts.

use super::*;
use agency_server::queue::job_browser;
use command_reading::browser::{BrowserMark, GivenBack};

// An investigation that names parts runs on to the first part's implementation, its report kept as the finding
// every part is handed, and the division written onto the record (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn an_investigation_that_names_parts_hands_the_first_part_its_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(130, item(130, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt1", 90, 130, &fixed_plan(), 1).await;
  said_done_in(&ground, 90, &[], &["Mend the guard", "Mend its test"]).await;

  let handed = agency_jobs::job_review::reported(
    &ground,
    90,
    "1. The work divides in two. The guard is cut first and then its test is mended.",
    None,
    true,
  )
  .await
  .expect("the investigation ran on to the first part");

  assert!(handed.words.contains("stage 2 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 1 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend the guard"), "{}", handed.words);
  assert!(handed.words.contains("1. The work divides in two."), "{}", handed.words);
  assert!(
    !handed.words.contains(policy::job_review::JOB_REVIEW.next_stage.trim()),
    "a part is told its part, not that the stage before is done: {}",
    handed.words
  );
  assert!(
    handed.words.find("1. The work divides in two.") < handed.words.find("this send is part 1 of them"),
    "the plan stands before the part: {}",
    handed.words
  );
  assert!(
    handed.words.contains("--did-part <the part's number>")
      && handed.words.trim_end().ends_with(part_ask_end()),
    "the part's number is asked for last: {}",
    handed.words
  );

  let member = read(port, 90).await;

  assert_eq!(member["review"]["stage"], json!(2), "{member}");
  assert_eq!(member["review"]["stages"].as_array().map(Vec::len), Some(4), "{member}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_finding" AS "f", "review_parts" AS "p" FROM "jobs" WHERE "id" = 90"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "f").unwrap().as_deref(),
    Some("1. The work divides in two. The guard is cut first and then its test is mended."),
    "the investigation's report is kept as the finding"
  );
  assert_eq!(
    row.try_get::<Option<String>>("", "p").unwrap().as_deref(),
    Some(r#"["Mend the guard","Mend its test"]"#),
    "the parts stand on the job"
  );

  let entries = peers.lock().unwrap().reviews[&130].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, vec!["report", "plan"], "{entries:?}");
}

// A part that ran on to the part directly after it goes on in the session its send left, on the words of its head
// and its step alone: neither the job's prompt nor the investigation's report is sent again. The investigation's
// run-on to the first part, and the last part's run-on to the verification, open a session of their own
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_runs_on_to_the_next_part_keeps_its_session_and_no_other_stage_does() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  for number in [141, 142, 143] {
    peers
      .lock()
      .unwrap()
      .items
      .insert(number, item(number, "leased", json!({ "roomId": -5 })));
  }

  parted_at(&scratch, "worker-ps1", 141, 141, 2).await;
  said_done_part(&ground, 141, 1).await;

  let handed = agency_jobs::job_review::reported(&ground, 141, "Part one is done.", None, true)
    .await
    .expect("the first part ran on to the second");

  assert!(!handed.fresh, "the second part goes on in a session");
  assert_eq!(handed.session.as_ref().map(|session| session.session.as_str()), Some("left-1"));
  assert!(handed.words.contains("stage 3 of 4"), "{}", handed.words);
  assert!(handed.words.contains("Mend its test"), "{}", handed.words);
  assert!(!handed.words.contains("The job prompt line"), "{}", handed.words);
  assert!(handed.words.contains("The finding is the guard."), "{}", handed.words);
  assert!(!handed.words.contains("Part one is done."), "{}", handed.words);
  assert!(
    handed.words.contains("this send is part 2 of them: Mend its test")
      && handed.words.trim_end().ends_with(part_ask_end()),
    "the continued part is told its part and asked to name it: {}",
    handed.words
  );
  assert!(kept_session(&scratch, 141).await.is_some(), "the session stays on the job");

  // The investigation runs on to the first part in a session of its own.
  running_at(&scratch, "worker-ps2", 142, 142, &fixed_plan(), 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $2 WHERE "id" = $1"#,
      vec![142.into(), KEPT_SESSION.into()],
    )
    .await;
  said_done_in(&ground, 142, &[], &["Mend the guard", "Mend its test"]).await;

  let handed = agency_jobs::job_review::reported(
    &ground,
    142,
    "1. The work divides in two. The guard is cut first and then its test is mended.",
    None,
    true,
  )
  .await
  .expect("the investigation ran on");

  assert!((handed.fresh, handed.session.is_none()) == (true, true));
  assert_eq!(kept_session(&scratch, 142).await, None);

  // The last part runs on to the verification in a session of its own.
  parted_at(&scratch, "worker-ps3", 143, 143, 3).await;
  said_done_part(&ground, 143, 2).await;

  let handed = agency_jobs::job_review::reported(&ground, 143, "Part two is done.", None, true)
    .await
    .expect("the last part ran on to the verification");

  assert!((handed.fresh, handed.session.is_none()) == (true, true));
  assert_eq!(kept_session(&scratch, 143).await, None);
}

// The orderer's pass of a part whose send did not say its step is done goes on in the part's session too.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_the_orderer_passes_on_keeps_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "parting-chat-agent";

  parted_at(&scratch, "worker-ps4", 144, 144, 2).await;
  agency_jobs::job_review::reported(&ground, 144, "Part one is done.", None, true).await;

  let (status, member) = review(port, agent, 144, "pass", None).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(3)), "{member}");

  let kept = owed_send(&scratch, 144).await[1].as_str().unwrap_or_default().to_owned();

  assert!(kept.contains("Mend its test"), "{kept}");
  assert!(kept.contains("The finding is the guard."), "{kept}");
  assert!(!kept.contains("The job prompt line"), "{kept}");
  assert!(kept_session(&scratch, 144).await.is_some());

  assert!(kept_session(&scratch, 144).await.unwrap().contains("left-1"));

  until_state(port, 144, "stopped").await;
}

// A restart before the second part's send went out carries it on the session the job keeps, with the words the row
// kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_before_a_part_s_send_went_out_sends_it_on_the_session_the_job_keeps() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) =
    crate::server::control::node_stages::ground_with_seats(&scratch, home.path()).await;

  parted_at(&scratch, "worker-ps6", 147, 147, 3).await;
  seated(&scratch, 147).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'Do part two in the session left.', "role" = 'coder', "item_agent" = NULL,
           "review_session" = '{"provider":"deepseek","model":"deepseek-flash","session":"left-1"}',
           "stage_seats" = '{"place":"todo","account":null,"stages":{}}' WHERE "id" = 147"#,
      vec![],
    )
    .await;

  let sessions = StandIn::answering(&[("Part two is done.", "left-2")]);

  assert_eq!(work::resume_launches(&ground, Some(sessions.clone())).await, 1);

  let sends = crate::server::control::job_branches::sent(&sessions, 1).await;

  assert!(sends[0].1.contains("Do part two in the session left."), "{sends:?}");

  let carried = sessions.sends();

  assert_eq!(carried[0].1.as_deref(), Some("left-1"), "{carried:?}");
}

// The mark of the job's send once `count` sends went out, the last of them still standing.
async fn mark_of_send(
  scratch: &Scratch,
  sessions: &StandIn,
  job: i64,
  count: usize,
) -> Option<BrowserMark> {
  crate::server::control::job_branches::sent(sessions, count).await;

  job_browser::read(scratch.db(), job).await.unwrap()
}

// Every send writes the job's browser mark anew, naming the part it carries out, and its end lets the mark go. A
// send of the work a verification sent back is no part's, so the screen is its to look at (docs/job-review.md,
// 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn each_send_marks_its_part_for_the_browser_guard_and_its_end_lets_the_mark_go() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) =
    crate::server::control::node_stages::ground_with_seats(&scratch, home.path()).await;

  parted_at(&scratch, "worker-bm1", 170, 170, 2).await;
  parted_at(&scratch, "worker-bm2", 171, 171, 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 171"#,
      vec![dev_nodes(("done", 1, 0), ("running", 2, 0), ("failed", 1, 1)).to_string().into()],
    )
    .await;

  for job in [170, 171] {
    seated(&scratch, job).await;
    scratch
      .run(
        r#"UPDATE "jobs" SET "owed_words" = 'Carry the step out.', "role" = 'coder', "item_agent" = NULL,
             "review_session" = NULL, "stage_seats" = '{"place":"todo","account":null,"stages":{}}'
           WHERE "id" = $1"#,
        vec![job.into()],
      )
      .await;
  }

  let sessions = StandIn::holding();

  assert_eq!(work::resume_launches(&ground, Some(sessions.clone())).await, 2);

  crate::server::control::job_branches::sent(&sessions, 2).await;

  let middle = job_browser::read(scratch.db(), 170).await.unwrap().expect("a mark for the first part");

  assert_eq!((middle.part, middle.middle()), (Some((1, 2)), true));

  let sent_back = job_browser::read(scratch.db(), 171).await.unwrap().expect("a mark for the rework");

  assert_eq!(sent_back.part, None);

  job_browser::take(scratch.db(), 170, Some("a"), &["bun test".to_owned()], &GivenBack::new(), 2)
    .await
    .unwrap();
  said_done_part(&ground, 170, 1).await;
  sessions.release("job-170", "Part one is done.");

  let last = mark_of_send(&scratch, &sessions, 170, 3).await.expect("a mark for the last part");

  assert_eq!(
    last,
    BrowserMark {
      part: Some((2, 2)),
      ..BrowserMark::default()
    }
  );

  // A send that ends without the word hands no stage on, so no later send writes the mark again.
  sessions.release("job-171", "The rework is not finished.");

  for _ in 0..600 {
    if job_browser::read(scratch.db(), 171).await.unwrap().is_none() {
      return;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("the mark of an ended send stayed");
}

// What the investigation named for the parts stands on the job and goes on to a job resumed at a later stage.
#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_job_takes_up_the_repositories_of_the_parts_of_the_job_it_resumes() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  parted_at(&scratch, "worker-ps5", 145, 145, 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'stopped', "review_part_repositories" = '["area","other"]'
         WHERE "id" = 145"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (146, 145, 0, 'harness', 146, 'worker-ps5', 'starting', $1, '# Mend the guard', 'worker-01',
                 145)"#,
      vec![now_ms().into()],
    )
    .await;

  agency_jobs::job_review::opened(&ground, 146)
    .await
    .expect("the review opens on the second part");

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_stage" AS "s", "review_part_repositories" AS "r", "review_parts" AS "p"
       FROM "jobs" WHERE "id" = 146"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "s").unwrap(), Some(3));
  assert_eq!(row.try_get::<Option<String>>("", "r").unwrap().as_deref(), Some(r#"["area","other"]"#));
  assert_eq!(
    row.try_get::<Option<String>>("", "p").unwrap().as_deref(),
    Some(r#"["Mend the guard","Mend its test"]"#)
  );
}

// The default pipeline from a job's first send to its close, over work divided in two whose first verification
// fails: the investigation, each part's implementation, the verification, the last part again and the
// verification again, with the row keeping where each node stands at every send (docs/job-review.md, 「Stages」 and
// 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_default_pipeline_runs_two_parts_through_a_failed_verification_to_the_close() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let fixed = fixed_plan();
  let rejection = review.verifier_rejection.split('{').next().unwrap_or_default().trim();

  peers
    .lock()
    .unwrap()
    .items
    .insert(144, item(144, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-dp", 99, 144, &fixed, 1).await;
  // The row as a job's launch leaves it, before its review opened.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stages" = NULL, "review_stage" = NULL, "review_step" = NULL
         WHERE "id" = 99"#,
      vec![],
    )
    .await;

  let base = checkout_of(&scratch, home.path(), "worker-dp", false, false).await;

  commit_ahead(&base, home.path(), "worker-dp", "work/144");

  let first = agency_jobs::job_review::opened(&ground, 99).await.expect("the review opened");

  assert!(first.contains("stage 1 of 3") && first.contains(fixed[0]), "{first}");
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("running", 1, 0), ("waiting", 0, 0), ("waiting", 0, 0))
  );

  said_done_in(&ground, 99, &[], &["Mend the guard", "Mend its test"]).await;

  let handed = agency_jobs::job_review::reported(
    &ground,
    99,
    "1. The work divides in two. The guard is cut first and then its test is mended.",
    None,
    true,
  )
  .await
  .unwrap();

  assert!(handed.words.contains("stage 2 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 1 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend the guard"), "{}", handed.words);
  assert!(handed.words.contains("1. The work divides in two."), "{}", handed.words);
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("waiting", 0, 0))
  );

  said_done_part(&ground, 99, 1).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "Part one is built.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 3 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 2 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend its test"), "{}", handed.words);
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 2, 0), ("waiting", 0, 0))
  );

  said_done_part(&ground, 99, 2).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "Part two is built.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 4 of 4"), "{}", handed.words);
  assert!(handed.words.contains(review.verifier_ask.trim()), "{}", handed.words);
  assert!(handed.words.contains("Part two is built."), "{}", handed.words);
  assert!(handed.words.contains("guard.txt"), "{}", handed.words);
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("running", 1, 0)));

  // The last part's implementation worked in a session of its own, which the failed verdict hands it back.
  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_taken" = '{"3":{"role":null,"agent":null,"provider":null,"model":null,
           "session":{"provider":"deepseek","model":"deepseek-flash","session":"part-2"}}}' WHERE "id" = 99"#,
      vec![],
    )
    .await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "The guard still bites.", None, true)
    .await
    .expect("the failed work went back");

  assert_eq!(handed.session.map(|session| session.session).as_deref(), Some("part-2"));

  let words = owed_send(&scratch, 99).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("stage 3 of 4"), "{words}");
  assert!(words.contains(rejection) && words.contains("The guard still bites."), "{words}");
  assert!(words.contains(review.run_on_ask.trim()), "{words}");
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 2, 0), ("failed", 1, 1))
  );
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 99"#, vec![]).await,
    1,
    "the verifier's fail is counted"
  );

  said_done(&ground, 99, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "The guard is mended.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 4 of 4"), "{}", handed.words);
  assert!(handed.words.contains("The guard is mended."), "{}", handed.words);
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("running", 1, 1)));

  sends_held(&scratch, 99, "worker-dp").await;
  said_done(&ground, 99, &[]).await;
  agency_jobs::job_review::reported(&ground, 99, "The change passes every check.", None, true).await;

  assert_eq!(stands(&scratch, 99).await, json!({ "stage": null, "waits": "close", "step": null }));
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("done", 1, 1)));

  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  assert_eq!(owed_send(&scratch, 99).await[0], json!("close"), "the close is handed over");
  assert_eq!(
    review_moves(&scratch, 99).await,
    [
      json!(["ran-on", 1, "agency"]),
      json!(["ran-on", 2, "agency"]),
      json!(["ran-on", 3, "agency"]),
      json!(["verifier-rejected", 4, "verifier"]),
      json!(["ran-on", 3, "agency"]),
      json!(["verifier-passed", 4, "verifier"]),
      json!(["close-handed", null, "agency"]),
    ]
  );

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&144].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(
    kinds,
    [
      "opened",
      "report",
      "plan",
      "report",
      "report",
      "report",
      "rejection",
      "report",
      "report"
    ],
    "{kinds:?}"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A part's send that names no part or another than its own is refused, whatever the checkouts hold: a commit in a
// lent checkout does not make part one the part its send was handed, and the send that ends without the word stays at
// the part and is told to the supervisor (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_that_names_no_part_or_another_is_refused_and_the_part_stays() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(160, item(160, "leased", json!({ "roomId": -5 })));
  parted_at(&scratch, "worker-pt10", 160, 160, 2).await;
  checkout_of(&scratch, home.path(), "worker-pt10", false, false).await;

  // The only commit is in a lent checkout, which is not the part the send was handed.
  let lent = checkout_of(&scratch, home.path(), "lent-pt10", true, false).await;

  repository(scratch.db(), "lent-pt10", &lent, &[]).await;
  let now = now_ms();
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (4010, $1, 'job:160', 'lent-pt10', 'held', $2, $2)"#,
      vec![160.into(), now.into()],
    )
    .await;

  for said in [None, Some(2)] {
    let refused = agency_jobs::job_review::say_done(
      &ground,
      160,
      None,
      Vec::new(),
      Vec::new(),
      Vec::new(),
      None,
      said,
      None,
    )
    .await
    .expect_err("a word that names no part or another than the send's own is refused");

    assert_eq!(refused.code.as_deref(), Some("not-this-part"), "{}", refused.error);
  }

  let words =
    agency_jobs::job_review::reported(&ground, 160, "Part one is in the lent checkout.", None, true).await;

  assert!(words.is_none(), "no stage was handed over");
  assert_eq!(
    stands(&scratch, 160).await["stage"],
    json!(2),
    "the work stays at the part and does not go on to the next"
  );

  let stood = read(port, 160).await;

  assert_eq!(stood["state"], json!("reviewing"), "{stood}");
  assert_eq!(
    stood["review"]["check"],
    json!("promises"),
    "the report is owed its examination: {stood}"
  );
  assert!(
    last_entry(&peers, 160).contains(&policy::job_review::JOB_REVIEW.run_on_unsaid),
    "the supervisor is told what was found: {}",
    last_entry(&peers, 160)
  );
}

// A blocked word says its part is not done, so a part's send says it with no number.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_s_send_says_it_is_blocked_with_no_part_number() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(161, item(161, "leased", json!({ "roomId": -5 })));
  parted_at(&scratch, "worker-pt11", 161, 161, 2).await;
  checkout_of(&scratch, home.path(), "worker-pt11", false, false).await;
  say_blocked(&ground, 161, "A key is missing.").await;
}

// A number said by a send that was handed no part is refused, so the word is said again without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_number_said_by_a_send_that_was_handed_no_part_is_refused() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(162, item(162, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt12", 162, 162, &fixed_plan(), 2).await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    162,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    Some(1),
    None,
  )
  .await
  .expect_err("a send of no part names none");

  assert_eq!(refused.code.as_deref(), Some("no-part"), "{}", refused.error);
}

// A part may commit in a checkout lent to the job, and the verification passes on that commit: every checkout the
// job holds is its own work (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_committed_in_a_lent_checkout_passes_the_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(136, item(136, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt7", 96, 136, &part_plan(), 4).await;
  checkout_of(&scratch, home.path(), "worker-pt7", false, false).await;

  // A checkout of another repository, lent to the job and committed there.
  let lent = checkout_of(&scratch, home.path(), "lent-pt7", true, false).await;

  repository(scratch.db(), "lent-pt7", &lent, &[]).await;
  let now = now_ms();
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (4001, $1, 'job:96', 'lent-pt7', 'held', $2, $2)"#,
      vec![136.into(), now.into()],
    )
    .await;

  said_done(&ground, 96, &[]).await;
  agency_jobs::job_review::reported(&ground, 96, "Part one is in both repositories.", None, true).await;

  assert_eq!(
    stands(&scratch, 96).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "a committed lent checkout is the job's own work, so the verification passes"
  );
}

// The orderer's pass over one part keeps the whole plan and hands the next part's implementation the
// investigation's report, not the report of the part before it (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_one_part_keeps_the_whole_plan_and_hands_the_next_part_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parts-reviewing-agent";

  peers.lock().unwrap().items.insert(134, item(134, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt5", 94, 134, &part_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'The investigation found two things.',
           "review_parts" = '["Mend the guard","Mend its test"]' WHERE "id" = 94"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 94, "Part one is built.", None, true).await;

  let (status, member) = review(port, agent, 94, "pass", Some("It is built.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["stages"]),
    (&json!(3), &json!(4)),
    "the pass keeps the whole plan: {member}"
  );

  let send = owed_send(&scratch, 94).await;
  let words = send[1].as_str().unwrap_or_default();

  assert!(words.contains("stage 3 of 4"), "{words}");
  assert!(words.contains("The investigation found two things."), "{words}");
  assert!(!words.contains("Part one is built."), "{words}");
}

// The verification is handed what the supervisor said of the work since the plan, its sendings back and corrections
// in order with the latest standing, and not agency's own sendings back, so a verifier does not fail work that
// followed the supervisor's newer word (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verification_is_handed_what_the_supervisor_said_since_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "said-reviewing-agent";

  peers.lock().unwrap().items.insert(138, item(138, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ps", 98, 138, &fixed_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'Leave the chat repository alone.' WHERE "id" = 98"#,
      vec![],
    )
    .await;

  {
    let mut held = peers.lock().unwrap();
    let entries = held.reviews.entry(138).or_default();

    for (at, kind, actor, text) in [
      (1, "rejection", "bmo", "Borrow the chat repository and move the pin here."),
      (2, "rejection", "agency", "The verifier checked the change and it does not pass."),
      (3, "correction", "bmo", "Keep the old pin in the compatible list."),
      (4, "ruling", "bmo", "Drop the second client."),
    ] {
      let labels = if kind == "ruling" { json!({ "blocked": "answer" }) } else { json!({}) };

      entries.push(json!({
        "id": at, "itemId": 138, "kind": kind, "body": text, "actorName": actor,
        "ref": "job:98", "stage": 2, "round": at, "labels": labels,
      }));
    }
  }

  agency_jobs::job_review::reported(&ground, 98, "The pin is moved.", None, true).await;

  let (status, member) = review(port, agent, 98, "pass", Some("It is done.")).await;

  assert_eq!(status, 200, "{member}");

  let send = owed_send(&scratch, 98).await;
  let words = send[1].as_str().unwrap_or_default();
  let said = words
    .split("## What the supervisor said of the work since the plan")
    .nth(1)
    .unwrap_or_default();

  assert!(words.contains("Leave the chat repository alone."), "the plan: {words}");
  assert!(said.contains("1. Borrow the chat repository and move the pin here."), "{words}");
  assert!(said.contains("2. Keep the old pin in the compatible list."), "{words}");
  assert!(said.contains("3. Drop the second client."), "{words}");
  assert!(
    !said.contains("The verifier checked the change"),
    "agency's own sending back is no word of the supervisor's: {words}"
  );
}

// What the supervisor said of the work cannot be read: the pass that would hand the verification over is refused
// naming the item, and the job stands under review at its stage with no send owed, rather than handing the
// verification over as though nothing was said.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_supervisor_s_words_cannot_be_read_hands_no_verification_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "unsaid-reviewing-agent";

  peers.lock().unwrap().items.insert(139, item(139, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pu", 99, 139, &fixed_plan(), 2).await;

  agency_jobs::job_review::reported(&ground, 99, "The pin is moved.", None, true).await;
  peers.lock().unwrap().failing.insert("/items/139/reviews".to_owned());

  let (status, member) = review(port, agent, 99, "pass", Some("It is done.")).await;

  assert_eq!(status, 400, "{member}");
  assert!(
    member["error"]
      .as_str()
      .unwrap_or_default()
      .contains("item 139: what its job's review kept could not be read"),
    "{member}"
  );

  let row =
    store::one(scratch.db(), r#"SELECT "state", "review_stage" FROM "jobs" WHERE "id" = 99"#, vec![])
      .await
      .unwrap()
      .unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(2));
  assert_eq!(owed_send(&scratch, 99).await[0], Value::Null, "no verification send is owed");
}

// The same where the stage runs on by its own word: what the supervisor said of the work cannot be read, so the
// verification is handed over with nothing of it, and the report is examined as an examined stage's would be
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_runs_on_whose_supervisor_s_words_cannot_be_read_hands_no_verification_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(144, item(144, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ro", 100, 144, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-ro", false, false).await;
  said_done(&ground, 100, &[]).await;
  peers.lock().unwrap().failing.insert("/items/144/reviews".to_owned());

  let handed = agency_jobs::job_review::reported(&ground, 100, "The pin is moved.", None, true).await;

  assert!(
    handed.as_ref().is_none_or(|handed| !handed.words.contains("stage 3 of 3")),
    "no verification is handed over: {:?}",
    handed.map(|handed| handed.words)
  );

  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_stage", "review_check" FROM "jobs" WHERE "id" = 100"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    row.try_get::<Option<i64>>("", "review_stage").unwrap(),
    Some(2),
    "the job stays at its stage"
  );
  assert!(
    row.try_get::<Option<String>>("", "review_check").unwrap().is_some(),
    "the report is examined as an examined stage's would be"
  );
  assert_ne!(owed_send(&scratch, 100).await[0], json!("work"), "no verification send is owed");
}

// The checks a job's stages named that its row keeps unreadable refuse the word that the work is done, naming the
// job and the column, rather than going on as though no stage named any.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_kept_live_checks_cannot_be_read_is_refused_naming_the_column() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running_at(&scratch, "worker-lk", 101, 145, &fixed_plan(), 2).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_live_checks" = 'not json' WHERE "id" = 101"#, vec![])
    .await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    101,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    None,
    None,
  )
  .await
  .expect_err("a job whose live checks cannot be read is refused");

  assert!(
    refused.error.contains("job 101") && refused.error.contains("review_live_checks"),
    "{}",
    refused.error
  );
}

// The orderer's pass over the last part hands the verification the report before it and the plan itself, so the
// verifier checks the work against the plan and not only against what the coder's report says of it
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_the_last_part_hands_the_verification_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parts-last-reviewing-agent";

  peers.lock().unwrap().items.insert(137, item(137, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt8", 97, 137, &part_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'The investigation found two things.',
           "review_parts" = '["Mend the guard","Mend its test"]' WHERE "id" = 97"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 97, "Part two is built.", None, true).await;

  let (status, member) = review(port, agent, 97, "pass", Some("It is built.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["review"]["stage"], json!(4), "{member}");

  let send = owed_send(&scratch, 97).await;
  let words = send[1].as_str().unwrap_or_default();

  assert!(words.contains("stage 4 of 4"), "{words}");
  assert!(words.contains("Part two is built."), "the report before it: {words}");
  assert!(words.contains("## The plan"), "{words}");
  assert!(words.contains("The investigation found two things."), "the plan itself: {words}");
}

// The parts are the investigation's alone, and the route refuses what it cannot keep
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_route_keeps_the_parts_only_from_an_investigation_and_refuses_what_it_cannot_keep() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running_at(&scratch, "worker-pt6", 95, 135, &fixed_plan(), 1).await;
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-95' WHERE "id" = 95"#, vec![]).await;
  checkout_of(&scratch, home.path(), "worker-pt6", true, false).await;

  let too_many: Vec<String> = (0..=review.parts_most).map(|n| format!("Part {n}")).collect();
  let too_long = "x".repeat(review.part_chars + 1);

  for (body, status, code) in [
    (json!({ "runName": "job-95", "parts": [" "] }), 400, "bad-request"),
    (json!({ "runName": "job-95", "parts": too_many }), 400, "bad-request"),
    (json!({ "runName": "job-95", "parts": [too_long] }), 400, "bad-request"),
    (
      json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend the guard"] }),
      400,
      "bad-request",
    ),
    (
      json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"],
              "partRepositories": ["worker-pt6"] }),
      400,
      "bad-request",
    ),
    (
      json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"],
              "partRepositories": ["worker-pt6", " "] }),
      400,
      "bad-request",
    ),
    (
      json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"],
              "partRepositories": ["worker-pt6", "no-such-repository"] }),
      400,
      "bad-request",
    ),
  ] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body.clone())).await;

    assert_eq!((said, answered["code"].as_str()), (status, Some(code)), "{body}: {answered}");
  }

  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"] })),
  )
  .await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(answered["parts"], json!(["Mend the guard", "Mend its test"]), "{answered}");

  let kept = store::one(
    scratch.db(),
    r#"SELECT "review_part_repositories" AS "r" FROM "jobs" WHERE "id" = 95"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    kept.try_get::<Option<String>>("", "r").unwrap(),
    None,
    "parts alone keep no repositories"
  );

  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"],
                 "partRepositories": ["worker-pt6", "worker-pt6"] })),
  )
  .await;

  assert_eq!(said, 201, "{answered}");

  let kept = store::one(
    scratch.db(),
    r#"SELECT "review_part_repositories" AS "r" FROM "jobs" WHERE "id" = 95"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    kept.try_get::<Option<String>>("", "r").unwrap().as_deref(),
    Some(r#"["worker-pt6","worker-pt6"]"#)
  );

  // The files the investigation names are kept on the item; a repository agency does not know is refused, and a
  // word naming none keeps the ones named before.
  let named = json!([{ "repository": "worker-pt6", "path": "src/guard.rs" }]);
  let unknown = json!([{ "repository": "no-such-repository", "path": "src/guard.rs" }]);
  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-95", "changes": unknown })),
  )
  .await;

  assert_eq!((said, answered["code"].as_str()), (400, Some("bad-request")), "{answered}");

  for body in [json!({ "runName": "job-95", "changes": named }), json!({ "runName": "job-95" })] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body)).await;

    assert_eq!((said, &answered["changes"]), (201, &named), "{answered}");
  }

  let kept = scratch
    .count(
      r#"SELECT COUNT(*) FROM "settings" WHERE "key" LIKE 'item_changes:%' AND "value" LIKE '%guard.rs%'"#,
      vec![],
    )
    .await;

  assert_eq!(kept, 1);

  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 95"#, vec![]).await;

  for body in [
    json!({ "runName": "job-95", "parts": ["Another part"] }),
    json!({ "runName": "job-95", "changes": named }),
  ] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body)).await;

    assert_eq!((said, answered["code"].as_str()), (409, Some("not-investigation")), "{answered}");
  }
}

// A send that opens without its session holds the plan once, whether or not its own words already carry it, for an
// implementation and for a verification alike.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_that_cannot_continue_its_session_holds_the_plan_once() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());

  parted_at(&scratch, "worker-ps9", 149, 149, 3).await;

  for stage in [3, 4] {
    scratch
      .run(r#"UPDATE "jobs" SET "review_stage" = $1 WHERE "id" = 149"#, vec![stage.into()])
      .await;

    let member = json!({ "id": 149, "itemId": 149, "review": { "stage": stage } });

    for words in ["Mend it.", "The finding is the guard.\n\nMend it."] {
      let carried = agency_jobs::job_review::carried(&ground, &member, "# The job prompt line", words)
        .await
        .unwrap();

      assert_eq!(carried.matches("The finding is the guard.").count(), 1, "stage {stage}: {carried}");
    }
  }
}

// What the policy asks last of a part's send, after the part's own number.
fn part_ask_end() -> &'static str {
  let ask = &policy::job_review::JOB_REVIEW.part_done_ask;

  ask.rsplit_once("{part}").map_or(ask.as_str(), |(_, end)| end).trim_end()
}
