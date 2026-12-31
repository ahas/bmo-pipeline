//! The word a send says about its work.

use super::*;
use server_base::spoken_words::spoken;

// An answer whose send did not say with `bmo job done` that the work is done goes back to the job with agency's
// question. Nothing is read off the words, so an answer ending on the old done mark goes the same road
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_send_did_not_say_the_work_is_done_goes_back_to_the_job() {
  for (job, item_id, answer) in
    [(43, 83, "The guard's test is still to write."), (44, 84, "Nothing is left.\n\nDone.")]
  {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    answered_to_agency(&scratch, &ground, job, item_id, 0, answer, None).await;

    sent_back_with_the_question(&scratch, &peers, job, item_id).await;
  }
}

// Once the work was sent back its most, an answer that still does not say it is done is put to the owner, by way
// of the supervisor, and goes back no further.
#[tokio::test(flavor = "multi_thread")]
async fn an_unsaid_answer_past_the_most_sendings_back_is_put_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let most = agency_jobs::pipeline_graph::send_back_most(&RUNNING, &RUNNING.node[1].key);

  peers.lock().unwrap().items.insert(88, item(88, "leased", json!({ "roomId": -5 })));
  answered_to_agency(&scratch, &ground, 48, 88, most, "Still to write.", None).await;

  {
    let held = peers.lock().unwrap();

    assert_eq!(held.questions.len(), 1, "the work was put to the supervisor");
  }

  assert_eq!(owed_send(&scratch, 48).await[0], Value::Null, "no send goes out");
  told_of_no_check(&peers);
}

// An answer that says the work is blocked is put to the supervisor as a question, never sent back.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_saying_the_work_is_blocked_is_asked_of_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(89, item(89, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-49", 49, 89, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'The change does not pass.' WHERE "id" = 49"#,
      vec![],
    )
    .await;
  say_blocked(&ground, 49, "The package it needs is not installed.").await;
  agency_jobs::job_review::reported(&ground, 49, "It cannot go on here.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  asked_as_blocked(&scratch, &peers, 49, 89, &["is not installed", "It cannot go on here."]).await;
}

// An answer whose send said the work is done passes it, which ends the job on its report
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_send_said_the_work_is_done_passes_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  answered_to_agency(&scratch, &ground, 44, 84, 0, "Nothing is left.", Some(&[])).await;

  let member = read(port, 44).await;

  assert_eq!(member["review"]["stage"], json!(3), "{member}");

  let entries = peers.lock().unwrap().reviews[&84].clone();

  assert!(entries.iter().all(|entry| entry["kind"] != "question"), "{entries:?}");
  told_of_no_check(&peers);
}

// A report whose send said the work is done passes with no question asked: agency asks only where the send did not
// say it (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_whose_send_said_the_work_is_done_passes_with_no_question() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(&scratch, "worker-47", 47, 87, &fixed_plan(), 2).await;
  said_done(&ground, 47, &[]).await;
  agency_jobs::job_review::reported(&ground, 47, "The guard is written and its test passes.", None, true)
    .await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let member = read(port, 47).await;

  assert_eq!(member["review"]["stage"], json!(3), "{member}");

  let entries = peers.lock().unwrap().reviews[&87].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(!kinds.contains(&"question"), "{kinds:?}");
}

// A send that said the work is done and named checks owed once it is live passes, the checks kept on the job at
// the stage it passed (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_naming_checks_owed_once_live_passes_and_keeps_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let check = "Open the console's job page and read the new column.";

  peers.lock().unwrap().items.insert(85, item(85, "leased", json!({ "roomId": -5 })));
  answered_to_agency(&scratch, &ground, 45, 85, 0, "Nothing is left.", Some(&[check])).await;

  let member = read(port, 45).await;

  assert_eq!(member["review"]["stage"], json!(3), "{member}");
  assert_eq!(kept_checks(&scratch, 45).await, json!({ "2": [check] }));
  told_of_no_check(&peers);
}

// A rework after the verifier's pass stands at no stage, and the checks its word names are kept all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_past_the_last_stage_keeps_the_checks_its_word_named() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let check = "Open the console's job page and read the new column.";

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(90, item(90, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-50", 50, 90, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-50", false, false).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_live_checks" = '{"0":["Open the page."]}'
         WHERE "id" = 50"#,
      vec![],
    )
    .await;
  said_done(&ground, 50, &[check]).await;
  agency_jobs::job_review::reported(&ground, 50, "The commit stands on main again.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_eq!(read(port, 50).await["state"], "ended");
  assert_eq!(kept_checks(&scratch, 50).await, json!({ "0": ["Open the page."], "3": [check] }));
  told_of_no_check(&peers);
}

// A word that the work is done stands only over the commits it was said on: a checkout that moved after it leaves it
// behind, and the answer goes back to the job (docs/job-review.md, 「The worker's word that the work is done」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_left_behind_by_a_checkout_that_moved_does_not_stand() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(86, item(86, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-46", 46, 86, &[]).await;

  let base = checkout_of(&scratch, home.path(), "worker-46", false, false).await;

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'The guard is written.' WHERE "id" = 46"#,
      vec![],
    )
    .await;
  said_done(&ground, 46, &[]).await;
  std::fs::write(home.path().join("worker-46").join("late.txt"), "late\n").unwrap();
  git(&["-C", &base, "add", "late.txt"]);
  git(&["-C", &base, "commit", "-q", "-m", "late"]);
  agency_jobs::job_review::reported(&ground, 46, "Nothing is left.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  sent_back_with_the_question(&scratch, &peers, 46, 86).await;
}

// The word that the work is done, said where a verification follows, runs the configured checks first: a check that
// fails refuses it with its own words and keeps no word, and one that passes lets it stand
// (docs/job-review.md, 「The worker's word that the work is done」).
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_check_refuses_the_word_that_the_work_is_done_with_its_words() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running(&scratch, "worker-70", 70, 110, &[]).await;
  checkout_of(&scratch, home.path(), "worker-70", true, false).await;
  work_check(&scratch, "lint", "echo the lint is red; exit 1", "Mend {repository}: {output}").await;
  work_check(&scratch, "fine", "true", "never told").await;

  let refused = say_done_for_checks(&ground, 70).await.expect_err("a failed check refuses the word");

  assert_eq!(refused.code.as_deref(), Some("checks-failed"), "{}", refused.error);
  assert_eq!(refused.error, "Mend worker-70: the lint is red");
  assert_eq!(
    settings::get(scratch.db(), &agency_jobs::job_review::said_done_key(70, None))
      .await
      .unwrap(),
    None,
    "a refused word keeps nothing"
  );

  work_check(&scratch, "lint", "true", "unused").await;
  say_done_for_checks(&ground, 70).await.expect("the checks pass");

  assert!(
    settings::get(scratch.db(), &agency_jobs::job_review::said_done_key(70, None))
      .await
      .unwrap()
      .is_some()
  );
  assert!(
    settings::get(scratch.db(), &agency_jobs::work_checks::kept_key(70))
      .await
      .unwrap()
      .is_some(),
    "the findings wait for the verification"
  );
}

// A word that leads to no verification runs no check; a job with no check stands as it did.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_that_leads_to_no_verification_runs_no_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let plan = fixed_plan();

  running_at(&scratch, "worker-71", 71, 111, &plan, 1).await;
  checkout_of(&scratch, home.path(), "worker-71", true, false).await;
  work_check(&scratch, "red", "exit 1", "Mend it.").await;

  say_done_for_checks(&ground, 71)
    .await
    .expect("the investigation is followed by no verification");
  assert_eq!(
    settings::get(scratch.db(), &agency_jobs::work_checks::kept_key(71)).await.unwrap(),
    None
  );

  scratch.run(r#"DELETE FROM "work_checks""#, vec![]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 71"#, vec![]).await;
  say_done_for_checks(&ground, 71).await.expect("no check stands");
  assert_eq!(
    settings::get(scratch.db(), &agency_jobs::work_checks::kept_key(71)).await.unwrap(),
    None
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_verification_is_told_the_findings_of_the_word_that_ran_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let kept = verification_told(&scratch, home.path(), 72, 112, true).await;
  let review = &policy::job_review::JOB_REVIEW;
  let line = policy::fill_marks(
    &review.stage_checks_one,
    &[("label", "lint"), ("repository", "worker-72"), ("outcome", &review.stage_checks_passed)],
  );

  assert!(kept.contains(&line), "{kept}");
  assert!(!kept.contains("Mend it."), "the findings are not run a second time: {kept}");
}

#[tokio::test(flavor = "multi_thread")]
async fn work_no_word_ran_the_checks_on_is_told_with_its_failures_when_its_verification_opens() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let kept = verification_told(&scratch, home.path(), 73, 113, false).await;
  let review = &policy::job_review::JOB_REVIEW;
  let line = policy::fill_marks(
    &review.stage_checks_one,
    &[
      ("label", "lint"),
      ("repository", "worker-73"),
      (
        "outcome",
        &policy::fill_marks(&review.stage_checks_failed, &[("words", "Mend worker-73: red")]),
      ),
    ],
  );

  assert!(kept.contains(&line), "{kept}");
}

// The word of a part runs no check while another part stands behind it: the first part's word is kept as it was,
// and only the last part's word, which leads to the verification, runs the checks and is refused where one fails
// (docs/job-review.md, "The worker's word that the work is done" and "Parts").
#[tokio::test(flavor = "multi_thread")]
async fn the_first_part_s_word_runs_no_check_and_the_last_part_s_is_refused_where_one_fails() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(146, item(146, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-2p", 74, 146, &fixed_plan(), 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stages" = NULL, "review_stage" = NULL, "review_step" = NULL WHERE "id" = 74"#,
      vec![],
    )
    .await;
  let base = checkout_of(&scratch, home.path(), "worker-2p", false, false).await;

  commit_ahead(&base, home.path(), "worker-2p", "work/146");

  agency_jobs::job_review::opened(&ground, 74).await.expect("the review opened");
  said_done_in(&ground, 74, &[], &["Mend the guard", "Mend its test"]).await;
  agency_jobs::job_review::reported(
    &ground,
    74,
    "1. The work divides in two. The guard is cut first and then its test is mended.",
    None,
    true,
  )
  .await
  .expect("part one is handed over");

  work_check(&scratch, "red", "exit 1", "Mend it.").await;

  said_done_part(&ground, 74, 1).await;
  assert_eq!(
    settings::get(scratch.db(), &agency_jobs::work_checks::kept_key(74)).await.unwrap(),
    None,
    "the first part's word runs no check"
  );

  agency_jobs::job_review::reported(&ground, 74, "Part one is built.", None, true)
    .await
    .expect("part two is handed over");

  let refused = agency_jobs::job_review::say_done(
    &ground,
    74,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    Some(2),
    None,
  )
  .await
  .expect_err("the last part's word, which leads to the verification, is refused");

  assert_eq!(refused.code.as_deref(), Some("checks-failed"), "{}", refused.error);
  assert_eq!(refused.error, "Mend it.");
  assert_eq!(
    settings::get(scratch.db(), &agency_jobs::job_review::said_done_key(74, None))
      .await
      .unwrap(),
    None,
    "the refused word keeps nothing"
  );
}

// The rework a failed verification hands back runs the checks on its word too, and the check is told where each
// repository stood when the verdict was written: `judged` carries the commit the verifier failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_after_a_failed_verification_runs_the_checks_told_the_verdict_s_commit() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(147, item(147, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-rf", 75, 147, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-rf", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-rf", "work/147");
  let judged = crate::support::git::git(&["-C", &at, "rev-parse", "HEAD"]);

  // The verifier's fail: the stage's verdict stands on that commit.
  agency_jobs::job_review::reported(&ground, 75, "The guard still refuses a good command.", None, true)
    .await;

  // The rework's send went out and mended the guard with a commit of its own.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 75"#, vec![]).await;
  std::fs::write(std::path::Path::new(&base).join("rework.txt"), "mended\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "rework.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "mend the guard"]);
  let head = crate::support::git::git(&["-C", &at, "rev-parse", "HEAD"]);

  let ran = home.path().join("ran.jsonl");
  work_check(
    &scratch,
    "record",
    &format!("printf '%s\\n' \"$BMO_CHECK_REPOSITORIES\" >> {}", ran.display()),
    "never told",
  )
  .await;

  say_done_for_checks(&ground, 75).await.expect("the checks pass on the rework's word");

  let told: Vec<Value> = std::fs::read_to_string(&ran)
    .expect("the check ran on the rework's word")
    .lines()
    .map(|line| serde_json::from_str(line).expect("the check was told the repositories as JSON"))
    .collect();

  assert_eq!(told.len(), 1, "the check ran once, on the word: {told:?}");
  let repos = told[0].as_array().expect("the check was told the repositories as a JSON array");

  assert_eq!(repos.len(), 1, "the job holds one checkout: {repos:?}");
  assert_eq!(repos[0]["repository"], "worker-rf");
  assert_eq!(repos[0]["commit"], head, "the check stands where the checkout stands now");
  assert_eq!(repos[0]["judged"], judged, "the check is told where the checkout stood at the verdict");
}

// A word refused by a failed check runs the stage on no further: the send ends with its report all the same, and
// the verification does not open — the work stays with the coder (docs/job-review.md, "The worker's word that the
// work is done").
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_word_does_not_open_the_verification_when_the_send_ends_with_its_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(148, item(148, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-rv", 76, 148, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-rv", true, false).await;
  work_check(&scratch, "lint", "echo the lint is red; exit 1", "Mend {repository}: {output}").await;

  let refused = say_done_for_checks(&ground, 76).await.expect_err("a failed check refuses the word");

  assert_eq!(refused.code.as_deref(), Some("checks-failed"), "{}", refused.error);

  agency_jobs::job_review::reported(&ground, 76, "The guard is mended.", None, true).await;

  assert_eq!(
    stands(&scratch, 76).await["stage"],
    json!(2),
    "the refused word ran the stage on to no verification"
  );
  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&148].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(kinds, ["report"], "the send ended with its report all the same: {kinds:?}");
}

// A verification opened again on a stage whose record holds a verdict is told the checks too: the section stands
// beside the last verdict in what the verifier is handed.
#[tokio::test(flavor = "multi_thread")]
async fn a_re_verification_is_told_the_checks_beside_the_verdict_it_revisits() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(149, item(149, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-rj", 77, 149, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-rj", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-rj", "work/149");

  agency_jobs::job_review::reported(&ground, 77, "The guard still refuses a good command.", None, true)
    .await;

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 77"#, vec![]).await;
  std::fs::write(std::path::Path::new(&base).join("rework.txt"), "mended\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "rework.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "mend the guard"]);

  work_check(&scratch, "lint", "true", "never told").await;
  say_done_for_checks(&ground, 77).await.expect("the checks pass");

  let handed =
    agency_jobs::job_review::reported(&ground, 77, "The guard now takes a good command.", None, true)
      .await
      .expect("the rework ran on to the verification");
  let review = &policy::job_review::JOB_REVIEW;
  let line = policy::fill_marks(
    &review.stage_checks_one,
    &[("label", "lint"), ("repository", "worker-rj"), ("outcome", &review.stage_checks_passed)],
  );

  assert!(
    handed.words.contains(&last_verdict_heading()),
    "the stage revisits its earlier verdict: {}",
    handed.words
  );
  assert!(
    handed.words.contains(&line),
    "the re-verification is told the checks the word ran: {}",
    handed.words
  );
}

// A verification a resumed job opens on runs the checks where it stands and hands the findings over: the job said
// no word, so the checks run as the stage opens and what failed goes to the verifier with the change.
#[tokio::test(flavor = "multi_thread")]
async fn a_verification_a_resumed_job_opens_on_runs_the_checks_where_it_stands() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  stopped_and_resumed(&scratch, 78, 79, 150, 3).await;
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (79, 150, 'harness', 'worker-r', 'running', $1, $1)"#,
      vec![now.into()],
    )
    .await;

  let base = checkout_of(&scratch, home.path(), "worker-r", false, false).await;

  work_ahead(&base, "work/150");

  push_review(&peers, 150, 78, "report", 2, "worker", json!({}), "The guard is mended.");
  work_check(&scratch, "lint", "echo red; exit 1", "Mend {repository}: {output}").await;

  let opening = agency_jobs::job_review::opened(&ground, 79)
    .await
    .expect("the review opens on the verification");
  let review = &policy::job_review::JOB_REVIEW;
  let line = policy::fill_marks(
    &review.stage_checks_one,
    &[
      ("label", "lint"),
      ("repository", "worker-r"),
      (
        "outcome",
        &policy::fill_marks(&review.stage_checks_failed, &[("words", "Mend worker-r: red")]),
      ),
    ],
  );

  assert!(
    opening.contains(&line),
    "the checks run where the resumed verification opens: {opening}"
  );
}

// stands and the checks it names, for the send's end to take; it refuses a word it cannot keep
// (docs/api.md, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn the_route_keeps_a_running_job_s_word_and_refuses_what_it_cannot_keep() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running(&scratch, "worker-48", 48, 88, &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-48' WHERE "id" = 48"#, vec![]).await;

  let too_many: Vec<String> = (0..=review.live_checks_most).map(|n| format!("Check {n}.")).collect();
  let too_long = "x".repeat(review.live_check_chars + 1);

  for (body, status, code) in [
    (json!({ "runName": " " }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": ["  "] }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": too_many }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": [too_long] }), 400, "bad-request"),
    (json!({ "runName": "job-nobody" }), 404, "no-job"),
  ] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body.clone())).await;

    assert_eq!((said, answered["code"].as_str()), (status, Some(code)), "{body}: {answered}");
  }

  checkout_of(&scratch, home.path(), "worker-48", true, false).await;
  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-48", "liveChecks": [" Read the new column on the live console. "] })),
  )
  .await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(answered["jobId"], 48, "{answered}");
  assert_eq!(
    answered["liveChecks"],
    json!(["Read the new column on the live console."]),
    "{answered}"
  );

  std::fs::write(home.path().join("worker-48").join("its guard note.txt"), "left out\n").unwrap();

  let (said, answered) =
    call(port, reqwest::Method::POST, "/work-done", Some(json!({ "runName": "job-48" }))).await;

  assert_eq!((said, answered["code"].as_str()), (409, Some("uncommitted")), "{answered}");
  assert!(
    answered["error"].as_str().unwrap_or_default().contains("its guard note.txt"),
    "{answered}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_result_files_of_each_word_stand_on_the_job_and_a_file_outside_its_ground_keeps_nothing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running(&scratch, "worker-48", 48, 88, &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-48' WHERE "id" = 48"#, vec![]).await;
  checkout_of(&scratch, home.path(), "worker-48", true, false).await;

  let in_checkout = home.path().join("worker-48").join("work.txt");
  let scratch_folder = agency_server::places::dev::item_scratches(&ground, "worker-48").join("88");

  std::fs::create_dir_all(&scratch_folder).unwrap();

  let in_scratch = scratch_folder.join("clip.mp4");
  let sibling = home.path().join("worker-48-other");

  std::fs::create_dir_all(&sibling).unwrap();

  let outside = sibling.join("kept-by-a-room.png");
  let climbing = home
    .path()
    .join("worker-48")
    .join("..")
    .join("worker-48-other")
    .join("kept-by-a-room.png");

  std::fs::write(&in_scratch, "clip").unwrap();
  std::fs::write(&outside, "another's").unwrap();

  let named = |path: &std::path::Path, digit: &str| json!({ "path": path, "name": path.file_name().unwrap().to_str(), "sha256": digit.repeat(64) });
  let say = async |results: Value, blocked: Option<&str>| {
    let body = json!({ "runName": "job-48", "results": results, "blocked": blocked });

    call(port, reqwest::Method::POST, "/work-done", Some(body)).await
  };
  let kept = async || {
    let (status, answered) = call(port, reqwest::Method::GET, "/jobs?itemId=88", None).await;

    assert_eq!(status, 200, "{answered}");
    answered["items"][0]["results"].clone()
  };

  for (results, blocked, status, code) in [
    (json!([named(&in_scratch, "a"), named(&outside, "b")]), None, 422, "result-outside"),
    (json!([named(&climbing, "b")]), None, 422, "result-outside"),
    (json!([named(&in_scratch, "g")]), None, 400, "bad-request"),
    (
      Value::Array(vec![named(&in_scratch, "a"); JOB_REVIEW.results_most + 1]),
      None,
      400,
      "bad-request",
    ),
    (json!([named(&in_scratch, "a")]), Some("which key to keep"), 400, "bad-request"),
  ] {
    let (said, answered) = say(results, blocked).await;

    assert_eq!((said, answered["code"].as_str()), (status, Some(code)), "{answered}");
  }

  assert_eq!(kept().await, json!([]));
  assert!(settings::get(scratch.db(), "job_done:48").await.unwrap().is_none(), "no word was kept");

  let (said, answered) = say(json!([named(&in_scratch, "a")]), None).await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(
    answered["results"],
    json!([{ "name": "clip.mp4", "sha256": "a".repeat(64) }]),
    "{answered}"
  );

  let (said, answered) = say(json!([named(&in_checkout, "B"), named(&in_scratch, "a")]), None).await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(
    kept().await,
    json!([
      { "name": "clip.mp4", "sha256": "a".repeat(64) },
      { "name": "work.txt", "sha256": "b".repeat(64) },
    ])
  );
}

const PLAN: &str = "1. Change the guard's pattern in guard.rs.\n2. Test a refused and an allowed command.";

// The investigation's `first` report, agency's question about it, and the `answer` that says the work is done:
// what the implementation is sent and what the job keeps as the plan.
async fn planned_over_an_answer(first: &str, answer: &str) -> (String, String) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(91, item(91, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-51", 51, 91, &fixed_plan(), 1).await;
  agency_jobs::job_review::reported(&ground, 51, first, None, true).await;
  // The row as the send of a confirming question leaves it.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'question' WHERE "id" = 51"#,
      vec![],
    )
    .await;
  said_done(&ground, 51, &[]).await;
  agency_jobs::job_review::reported(&ground, 51, answer, None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_eq!(stands(&scratch, 51).await["stage"], json!(2), "the plan was passed");

  let sent = owed_send(&scratch, 51).await[1].as_str().unwrap_or_default().to_owned();
  let kept =
    store::one(scratch.db(), r#"SELECT "review_finding" AS "f" FROM "jobs" WHERE "id" = 51"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "f").ok().flatten())
      .unwrap_or_default();

  (sent, kept)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_that_comes_in_the_answer_is_handed_on() {
  let (sent, kept) = planned_over_an_answer("The plan is ready in the plans folder.", PLAN).await;

  assert!(sent.contains(PLAN), "{sent}");
  assert_eq!(kept, PLAN);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_with_no_steps_leaves_the_first_plan() {
  let (sent, kept) = planned_over_an_answer(PLAN, "Nothing is left.").await;

  assert!(sent.contains(PLAN) && !sent.contains("Nothing is left."), "{sent}");
  assert!(kept.starts_with(PLAN), "{kept}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whole_plan_written_again_replaces_the_first() {
  let again = "1. Change the guard's parser in parse.rs.\n2. Test a refused and an allowed command.";
  let (sent, kept) = planned_over_an_answer(PLAN, again).await;

  assert!(sent.contains(again) && !sent.contains("guard.rs"), "{sent}");
  assert_eq!(kept, again);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_mending_one_step_is_handed_on_with_the_plan() {
  let (sent, _) = planned_over_an_answer(PLAN, "2. Test it in bash.").await;

  assert!(sent.contains(PLAN) && sent.contains("2. Test it in bash."), "{sent}");
}

const HEARD: &str = "Words said into this job's send while it ran:\n- Mind the second case.";
const INTERIM: &str = "The check is still running; I wait for it.";
const WHOLE: &str =
  "The guard is mended in guard.rs and its test refuses the bad command; the whole suite passed.";

// What one send of the implementation ends with: whether it answers a question, its words, and whether it said
// with `bmo job done` that the work is done.
struct Ending<'a>(bool, &'a str, bool);

// The implementation's sends one after another, each after the first opened as a question's or a rework's send
// leaves the row, the last one passed: what the verification is sent and what the job keeps as its report.
async fn implemented(sends: &[Ending<'_>]) -> (String, String) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(94, item(94, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-54", 54, 94, &fixed_plan(), 2).await;

  for (at, Ending(answers, words, done)) in sends.iter().enumerate() {
    if at > 0 {
      let step = if *answers { "question" } else { "work" };

      scratch
        .run(
          r#"UPDATE "jobs" SET "state" = 'running', "review_step" = $1,
               "review_check" = CASE WHEN $1 = 'question' THEN "review_check" END WHERE "id" = 54"#,
          vec![step.into()],
        )
        .await;
    }

    if *done {
      said_done(&ground, 54, &[]).await;
    }

    // Carried by nobody, so a report that says it is done is examined rather than run on.
    agency_jobs::job_review::reported(&ground, 54, words, None, false).await;
  }

  // Read before the pass: its next send has no place to go out on, and that failure ends the job over its report.
  let kept = store::one(scratch.db(), r#"SELECT "report" FROM "jobs" WHERE "id" = 54"#, vec![])
    .await
    .unwrap()
    .and_then(|row| row.try_get::<Option<String>>("", "report").ok().flatten())
    .unwrap_or_default();

  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_eq!(stands(&scratch, 54).await["stage"], json!(3), "the implementation was passed");

  let sent = owed_send(&scratch, 54).await[1].as_str().unwrap_or_default().to_owned();
  (sent, kept)
}

fn once(text: &str, part: &str) -> bool {
  text.matches(part).count() == 1
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_answer_takes_the_interim_report_s_place_and_keeps_the_words_said() {
  let interim = format!("{INTERIM}\n\n{HEARD}");
  let (sent, kept) = implemented(&[Ending(false, &interim, false), Ending(true, WHOLE, true)]).await;

  for text in [&sent, &kept] {
    assert!(
      once(text, WHOLE) && once(text, "Mind the second case.") && !text.contains(INTERIM),
      "{text}"
    );
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_answer_stands_beside_the_whole_report() {
  let (sent, _) = implemented(&[Ending(false, WHOLE, false), Ending(true, "Nothing is left.", true)]).await;

  assert!(once(&sent, WHOLE) && once(&sent, "Nothing is left."), "{sent}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_answer_does_not_displace_a_report_said_to_be_done() {
  let answer = "Yes: the second case is covered by the test that refuses the bad command, run in bash.";
  let (sent, _) = implemented(&[Ending(false, WHOLE, true), Ending(true, answer, true)]).await;

  assert!(once(&sent, WHOLE) && once(&sent, answer), "{sent}");
}

// The checks a done report named stay owed where the answer about it names none.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_naming_no_check_keeps_the_ones_named_before_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(95, item(95, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-55", 55, 95, &fixed_plan(), 2).await;
  said_done(&ground, 55, &["Read the live log."]).await;
  agency_jobs::job_review::reported(&ground, 55, WHOLE, None, false).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'question' WHERE "id" = 55"#,
      vec![],
    )
    .await;
  said_done(&ground, 55, &[]).await;
  agency_jobs::job_review::reported(&ground, 55, "Nothing is left.", None, false).await;

  let told = store::one(scratch.db(), r#"SELECT "review_told" FROM "jobs" WHERE "id" = 55"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get::<String>("", "review_told")
    .unwrap();

  assert!(told.contains("Read the live log."), "{told}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_report_after_a_sending_back_keeps_the_words_said_before_it() {
  let interim = format!("{INTERIM}\n\n{HEARD}");
  let again = "Still waiting.\n\nWords said into this job's send while it ran:\n- And the third one.";
  let (sent, _) =
    implemented(&[Ending(false, &interim, false), Ending(true, again, false), Ending(false, WHOLE, true)])
      .await;

  assert!(
    once(&sent, WHOLE) && !sent.contains(INTERIM) && !sent.contains("Still waiting."),
    "{sent}"
  );
  assert!(once(&sent, "Mind the second case.") && once(&sent, "And the third one."), "{sent}");
}

// Numbered lines in the words said into the send are no plan of the investigation's.
#[tokio::test(flavor = "multi_thread")]
async fn numbered_words_said_into_the_send_are_no_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(92, item(92, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-52", 52, 92, &fixed_plan(), 1).await;
  said_done(&ground, 52, &[]).await;

  let report = "Ready.\n\nWords said into this job's send while it ran:\n- 1. Mind the second case.";
  let handed = agency_jobs::job_review::reported(&ground, 52, report, None, true).await;

  assert!(handed.is_none(), "nothing is handed on");
  assert_eq!(stands(&scratch, 52).await["stage"], json!(1));
}

// A report the supervisor writes again as it passes the investigation amends the plan only where it holds steps.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_rewritten_with_no_steps_on_a_pass_leaves_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(93, item(93, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-53", 53, 93, &fixed_plan(), 1).await;
  agency_jobs::job_review::reported(&ground, 53, PLAN, None, true).await;

  let body =
    json!({ "agentName": "tester", "jobId": 53, "action": "pass", "report": "The plan is sound." });
  let (status, member) = call(port, reqwest::Method::POST, "/job-reviews", Some(body)).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(2)), "{member}");

  let sent = owed_send(&scratch, 53).await[1].as_str().unwrap_or_default().to_owned();

  assert!(sent.contains(PLAN), "{sent}");
}

// A question to the investigation asks for the whole plan where it changes; one to a later stage does not.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_question_to_the_investigation_asks_for_the_whole_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let again = policy::job_review::JOB_REVIEW.plan_again.trim();

  for (job, item_id, stage) in [(54, 94, 1), (55, 95, 2)] {
    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    running_at(&scratch, &format!("worker-{job}"), job, item_id, &fixed_plan(), stage).await;
    agency_jobs::job_review::reported(&ground, job, PLAN, None, true).await;

    let body =
      json!({ "agentName": "tester", "jobId": job, "action": "ask", "text": "Is the test written?" });
    let (status, member) = call(port, reqwest::Method::POST, "/job-reviews", Some(body)).await;

    assert_eq!(status, 200, "{member}");

    let sent = owed_send(&scratch, job).await[1].as_str().unwrap_or_default().to_owned();

    assert!(sent.contains("Is the test written?"), "{sent}");
    assert_eq!(sent.contains(again), stage == 1, "{sent}");
  }
}

const LAST_REPORT: &str = "I still hand the guard to another worker.";

// A job at its implementation whose sends never say the step done: its report is asked about, the answer is sent
// back, and it reports again, `between` having run on its checkout before that last report. With no session to
// carry them the sends stop the job, so it is stood running again as a carried send would stand it.
async fn reported_again_after_a_sending_back(
  scratch: &Scratch,
  ground: &Arc<Ground>,
  job: i64,
  item_id: i64,
  between: impl FnOnce(&std::path::Path),
) {
  let worker = format!("worker-{job}");
  let home = tempfile::tempdir().unwrap();
  let port = front(ground.clone()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(scratch, &worker, job, item_id, &fixed_plan(), 2).await;
  checkout_of(scratch, home.path(), &worker, false, false).await;

  let checkout = home.path().join(&worker);

  std::fs::create_dir(checkout.join("notes")).unwrap();
  std::fs::write(checkout.join("notes").join("guard.txt"), "draft\n").unwrap();

  let report = async |words: &str| {
    agency_jobs::job_review::reported(ground, job, words, None, true).await;
    agency_jobs::job_review::self_review(ground.clone(), None).await;
  };
  let carried = async |step: &str| {
    until_state(port, job, "stopped").await;
    scratch
      .run(
        r#"UPDATE "jobs" SET "state" = 'running', "review_step" = $2, "review_check" = $3 WHERE "id" = $1"#,
        vec![job.into(), step.into(), JOB_REVIEW.check.name.clone().into()],
      )
      .await;
  };

  report("The guard is not mine to change.").await;
  carried("question").await;
  report("Another worker has to take the guard.").await;
  carried("work").await;
  between(&checkout);
  report(LAST_REPORT).await;
}

fn questions_put(peers: &Peers) -> Vec<Value> {
  peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|call| call.method.as_str() == "POST" && call.path == "/questions")
    .map(|call| call.body.clone())
    .collect()
}

// A report that comes back after the question and the sending back with nothing moved is put to the supervisor
// once, and is not sent back again (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_with_nothing_moved_since_it_was_sent_back_is_put_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(91, item(91, "leased", json!({ "roomId": -5 })));
  reported_again_after_a_sending_back(&scratch, &ground, 51, 91, |_| {}).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let asked = questions_put(&peers);

  assert_eq!(asked.len(), 1, "one question is put: {asked:?}");
  assert_eq!(asked[0]["supervisorOnly"], json!(true), "{asked:?}");

  let text = asked[0]["text"].as_str().unwrap_or_default();

  assert!(text.contains(&JOB_REVIEW.stood_still) && text.contains(LAST_REPORT), "{text}");
  assert_eq!(owed_send(&scratch, 51).await[0], Value::Null, "no send goes out");
  assert_eq!(scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 51"#, vec![]).await, 1);
  told_of_no_check(&peers);
}

// A new commit, or an edit of a file already outside a commit, is work moved: the report is asked about as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_over_work_that_moved_since_it_was_sent_back_is_asked_about_as_before() {
  use crate::support::git::{at, git};

  let commit: fn(&std::path::Path) = |checkout| {
    git(&["-C", &at(checkout), "commit", "-q", "--allow-empty", "-m", "guard"]);
  };
  let edit: fn(&std::path::Path) = |checkout| {
    std::fs::write(checkout.join("notes").join("guard.txt"), "draft, then mended\n").unwrap();
  };

  for (job, item_id, moved) in [(52, 92, commit), (53, 93, edit)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    reported_again_after_a_sending_back(&scratch, &ground, job, item_id, moved).await;

    let owed = owed_send(&scratch, job).await;

    assert_eq!(owed[0], json!("question"), "{owed}");
    assert!(
      owed[1].as_str().is_some_and(|words| words.contains(&JOB_REVIEW.self_question)),
      "{owed}"
    );
    assert!(questions_put(&peers).is_empty(), "no question is put to the supervisor");
  }
}

// The investigation reads what was said in the conversation's voice messages, marked as said aloud, and a receiver
// that cannot say leaves the item's own words, the work starting all the same (docs/job-review.md, 「Stages」).
#[tokio::test]
async fn the_investigation_reads_what_was_said_aloud_where_the_receiver_knows_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let conversation = json!([
    { "messageId": 31, "at": 1000, "speakerName": "tester", "text": "[sound one]" },
    { "messageId": 32, "at": 2000, "speakerName": "tester", "text": "[sound two]" },
  ]);

  peers.lock().unwrap().items.insert(
    110,
    item(110, "leased", json!({ "goal": "g", "roomId": -5, "conversation": conversation })),
  );
  peers.lock().unwrap().spoken = vec![
    json!({ "messageId": 31, "sentAt": 1000, "words": "water the fern" }),
    json!({ "messageId": 32, "sentAt": 2000, "words": null }),
  ];
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent")
         VALUES (65, 110, 0, 'harness', 65, 'worker-b', 'starting', $1, '# Water', 'worker-01')"#,
      vec![now_ms().into()],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 65).await.expect("the review opens");

  assert!(opening.contains(&spoken("water the fern")), "{opening}");
  assert!(opening.contains("[sound two]") && !opening.contains("[sound one]"), "{opening}");

  peers.lock().unwrap().failing.insert("/spoken-lines".to_owned());

  let opening = agency_jobs::job_review::opened(&ground, 65)
    .await
    .expect("the review opens all the same");

  assert!(opening.contains("[sound one]"), "{opening}");
}
