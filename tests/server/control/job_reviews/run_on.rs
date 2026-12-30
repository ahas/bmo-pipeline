//! Stages that run on with no check.

use super::*;

// A stage whose work is not examined runs on once its send said it is done: its report stands on the item's review
// with no verdict beside it, its task is done, and the next stage goes out in a fresh session carrying that report
// and nothing else of the stage before, with nothing told to the orderer (docs/job-review.md, 「A stage that is not
// examined runs on」).
#[tokio::test]
async fn a_step_that_is_not_examined_runs_the_next_stage_out_with_no_word_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(
    &peers,
    101,
    "worker-r",
    &[("Cut the guard", false), ("Mend its test", false), ("Verify the guard", true)],
  );
  running(&scratch, "worker-r", 61, 101, &["Cut the guard", "Mend its test", "Verify the guard"]).await;
  // The stage ran on a session of its own: the next stage lets it go rather than continuing it.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = 61"#,
      vec![json!({ "provider": "p", "model": "m", "session": "s-old" }).to_string().into()],
    )
    .await;
  said_done(&ground, 61, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 61, "1. The guard is cut to size.", None, true)
    .await
    .expect("the stage ran on to the next one");
  let review = &policy::job_review::JOB_REVIEW;

  assert!(handed.words.contains("stage 2 of 3"), "the next stage is handed over: {}", handed.words);
  assert!(
    handed.words.contains(review.run_on_ask.trim()) && !handed.words.contains(review.done_ask.trim()),
    "the implementation handed over is not examined either, so it is asked for the word that its step is done: {}",
    handed.words
  );
  assert!(
    !handed.words.contains(review.part_ask.trim()),
    "the parts are the investigation's alone, so no later stage is asked to name them: {}",
    handed.words
  );

  let stood = read(port, 61).await;
  assert_eq!(stood["state"], json!("running"), "the job keeps running over its own report: {stood}");
  assert_eq!(
    (&stood["review"]["stage"], &stood["review"]["check"]),
    (&json!(2), &Value::Null),
    "the next stage stands under way with nothing owed on it: {stood}",
  );
  assert_eq!(waits(&scratch, 61).await, Value::Null, "no wait is written where a stage ran on");
  assert_eq!(owed_send(&scratch, 61).await[0], json!("work"), "the send that went out is a work send");
  assert_eq!(
    stood["report"],
    json!("1. The guard is cut to size."),
    "the report of the send that ended stands in the job's own words: {stood}"
  );

  let kept = owed_send(&scratch, 61).await[1].as_str().unwrap_or_default().to_owned();

  assert!(kept.contains("stage 2 of 3"), "the next stage's words are what its send keeps: {kept}");
  assert!(
    kept.contains("1. The guard is cut to size."),
    "the stage that ran on is handed its report: {kept}"
  );
  let heading = review.stage_report.trim_start().split('{').next().unwrap_or_default().trim();

  assert!(kept.contains(heading), "the report stands under its own heading: {kept}");

  let session: Option<String> =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 61"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert_eq!(session, None, "the next stage opens a fresh session");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&101].iter().filter_map(|one| one["kind"].as_str()).collect();
  assert_eq!(kinds, ["report"], "the report stands with no verdict beside it: {kinds:?}");
  assert_eq!(
    held.reviews[&101][0]["labels"],
    json!({ "ran_on": "whole" }),
    "the record says it ran on"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// The implementation is not examined either: its send saying with `bmo job done` that the step is done hands the
// verification over with its report and the diff of the job's branch against its main, asked to rule on the change,
// with no check due and nothing told to the orderer (docs/job-review.md, 「Stages」 and 「The sends the review asks
// for」).
#[tokio::test]
async fn the_implementation_runs_on_to_the_verification_with_its_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running(&scratch, "worker-rn", 62, 102, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 62"#, vec![]).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-rn", false, false).await;

  commit_ahead(&base, home.path(), "worker-rn", "work/102");

  said_done(&ground, 62, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 62, "The guard is cut to size.", None, true)
    .await
    .expect("the implementation ran on to the verification");

  assert!(
    handed.words.contains("stage 3 of 3"),
    "the verification is handed over: {}",
    handed.words
  );
  assert!(
    handed.words.contains(review.verifier_ask.trim()),
    "the verifier is asked to rule on the change: {}",
    handed.words
  );
  assert!(
    handed.words.contains("The guard is cut to size."),
    "the implementation's own report goes with it: {}",
    handed.words
  );
  assert!(handed.words.contains("guard.txt"), "the change's diff goes with it: {}", handed.words);
  let heading = review.stage_diff.trim_start().split('{').next().unwrap_or_default().trim();

  assert!(
    handed.words.contains(heading),
    "the diff stands under its own heading: {}",
    handed.words
  );

  let stood = read(port, 62).await;

  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("running"), &json!(3), &Value::Null),
    "the stage ran on with nothing owed on it: {stood}"
  );
  assert_eq!(waits(&scratch, 62).await, Value::Null, "no wait is written where a stage ran on");
  assert_eq!(owed_send(&scratch, 62).await[0], json!("work"), "the send that went out is a work send");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&102].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(kinds, ["report"], "the report stands with no verdict beside it: {kinds:?}");
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A job taken up again at its implementation is told the words of a step that runs on and asked for no parts: the
// parts are the investigation's alone, and its route refuses a part named at any later stage
// (docs/job-review.md, 「Parts」).
#[tokio::test]
async fn a_job_taken_up_at_the_implementation_is_asked_for_no_parts() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running_at(&scratch, "worker-rp", 71, 111, &fixed_plan(), 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 71)
    .await
    .expect("the review keeps the stage the job stands at");

  assert!(
    opening.contains(review.run_on_ask.trim()),
    "the step runs on on the worker's word: {opening}"
  );
  assert!(!opening.contains(review.part_ask.trim()), "no parts are asked of it: {opening}");
  assert!(!opening.contains(review.done_ask.trim()), "no supervisor reads its report: {opening}");
}

// A job resumed from one that stopped at the rework of a failed verification keeps the verification's loops, so its
// send is handed no part either: the word with no number is kept and a number is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_resumed_at_the_rework_of_a_failed_verification_names_no_part() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(164, item(164, "leased", json!({ "roomId": -5 })));
  parted_at(&scratch, "worker-pt14", 164, 164, 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'stopped', "review_nodes" = $2 WHERE "id" = $1"#,
      vec![
        164.into(),
        dev_nodes(("done", 1, 0), ("running", 2, 0), ("failed", 1, 1)).to_string().into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (165, 164, 0, 'harness', 165, 'worker-pt14', 'starting', $1, '# Mend the guard', 'worker-01', 164)"#,
      vec![now_ms().into()],
    )
    .await;

  agency_jobs::job_review::opened(&ground, 165)
    .await
    .expect("the review opens on the rework");

  assert_eq!(stands(&scratch, 165).await["stage"], json!(3));

  let refused = agency_jobs::job_review::say_done(
    &ground,
    165,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    Some(2),
    None,
  )
  .await
  .expect_err("a resumed rework names no part");

  assert_eq!(refused.code.as_deref(), Some("no-part"), "{}", refused.error);

  said_done(&ground, 165, &[]).await;
}

// Where the send did not say the step is done the orderer is told at once, with what was found, and the report keeps
// the worker's own words; a report ending on the old run-on mark says nothing of it.
#[tokio::test]
async fn a_step_whose_send_did_not_say_it_is_done_is_told_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 103, "worker-u", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-u", 63, 103, &["Cut the guard", "Verify the guard"]).await;

  let handed = agency_jobs::job_review::reported(
    &ground,
    63,
    "The guard is cut, though its test still fails.\nRun on.",
    None,
    true,
  )
  .await;

  assert!(handed.is_none(), "a send that did not say it is done hands nothing over");

  let stood = read(port, 63).await;
  assert_eq!(stood["state"], json!("reviewing"), "{stood}");
  assert_eq!(
    stood["review"]["check"],
    json!("promises"),
    "the report is owed its examination: {stood}"
  );
  assert_eq!(
    stood["report"], "The guard is cut, though its test still fails.\nRun on.",
    "the worker's own words stand in its report: {stood}"
  );

  let told = peers.lock().unwrap().instructed().pop().expect("the orderer was told");

  assert!(
    told["said"]["order"]
      .as_str()
      .unwrap_or_default()
      .starts_with("Job#103 review: job 63, "),
    "{told}"
  );

  let text = last_entry(&peers, 103);

  assert!(text.contains("## What was found"), "the finding goes with the report: {text}");
  assert!(
    text.contains(&policy::job_review::JOB_REVIEW.run_on_unsaid),
    "it says the send did not say the step is done: {text}"
  );
}

// Files no commit took stop the run-on: the work is not whole, and the orderer is told with what was found.
#[tokio::test]
async fn a_step_running_on_over_files_no_commit_took_is_told_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 104, "worker-o", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-o", 64, 104, &["Cut the guard", "Verify the guard"]).await;
  checkout_of(&scratch, home.path(), "worker-o", false, true).await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    64,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    None,
    None,
  )
  .await
  .expect_err("work left outside a commit is not said to be done");

  assert_eq!(refused.code.as_deref(), Some("uncommitted"), "{}", refused.error);
  assert!(
    refused.error.contains("its guard note.txt"),
    "the refusal names the file: {}",
    refused.error
  );

  let handed = agency_jobs::job_review::reported(&ground, 64, "Cut to size.", None, true).await;

  assert!(handed.is_none(), "work left outside a commit runs on nothing");

  let stood = read(port, 64).await;
  assert_eq!(stood["review"]["check"], json!("promises"), "{stood}");

  assert!(peers.lock().unwrap().instructed().pop().is_some(), "the orderer was told");

  let text = last_entry(&peers, 104);

  assert!(text.contains("files no commit took"), "{text}");
  assert!(text.contains("its guard note.txt"), "the whole name is told, space and all: {text}");
}

// Work left outside a commit never ends a job: its report is told with the files, and the orderer's pass over the
// last stage sends the work back as agency's own rejection naming them, with no pass entered
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_over_files_no_commit_took_sends_the_work_back_naming_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(105, item(105, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-l", 65, 105, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-l", true, true).await;
  agency_jobs::job_review::reported(&ground, 65, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 65).await;
  let words = send[1].as_str().unwrap_or_default();

  assert_eq!(send[0], "work", "{send}");
  assert!(words.contains("holds files no commit took"), "{words}");
  assert!(words.contains("its guard note.txt"), "{words}");
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 65"#, vec![]).await,
    1,
    "the verifier's fail is counted as a sending back"
  );

  let entries = peers.lock().unwrap().reviews[&105].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, ["report", "rejection"], "{kinds:?}");
  assert_eq!(entries[1]["labels"]["uncommitted"], "files");
}

// A job on a support checkout — one named `<repository>-w<n>`, standing beside the repository's own — is held to the
// same: its pass over files no commit took sends the work back rather than ending the job.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_files_a_support_checkout_left_open_sends_the_work_back() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(108, item(108, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-s-w3", 68, 108, &fixed_plan(), 3).await;
  scratch.run(r#"DELETE FROM "repositories" WHERE "name" = 'worker-s-w3'"#, vec![]).await;

  let base = at(&home.path().join("worker-s"));
  let support = at(&home.path().join("worker-s-w3"));

  for path in [&base, &support] {
    git(&["init", "-q", "-b", "main", path]);
    git(&["-C", path, "commit", "-q", "--allow-empty", "-m", "start"]);
  }
  std::fs::write(home.path().join("worker-s-w3").join("its guard note.txt"), "left out\n").unwrap();
  repository(scratch.db(), "worker-s", &base, &[]).await;
  agency_jobs::job_review::reported(&ground, 68, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 68).await;

  assert_eq!(send[0], "work", "{send}");
  assert!(send[1].as_str().unwrap_or_default().contains("its guard note.txt"), "{send}");
}

// A checkout that stands but cannot be read for its open files sends the work back too, naming why: a reading that
// failed never lets a job end over work it may still hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_checkout_that_cannot_be_read_sends_the_work_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let unread = home.path().join("worker-u");

  // A checkout whose git cannot be read: its `.git` names a folder that does not stand.
  std::fs::create_dir_all(&unread).unwrap();
  std::fs::write(unread.join(".git"), "gitdir: /nonexistent/worker-u.git\n").unwrap();
  peers.lock().unwrap().items.insert(109, item(109, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-u", 69, 109, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = 'worker-u'"#,
      vec![unread.to_string_lossy().into_owned().into()],
    )
    .await;
  agency_jobs::job_review::reported(&ground, 69, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 69).await;

  assert!(send[1].as_str().unwrap_or_default().contains("could not be read"), "{send}");
}

// A folder no git checkout stands in, such as a host worker's empty folder, holds nothing a commit could take: a pass
// over it is no pass over files left open.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_folder_no_git_checkout_stands_in_is_not_sent_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let plain = home.path().join("host-work-w2");

  std::fs::create_dir_all(&plain).unwrap();
  peers.lock().unwrap().items.insert(110, item(110, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "host-work-w2", 70, 110, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = 'host-work-w2'"#,
      vec![plain.to_string_lossy().into_owned().into()],
    )
    .await;
  // The folder holds no git checkout, so nothing stands outside a commit and the verifier passes the change.
  said_done(&ground, 70, &[]).await;
  agency_jobs::job_review::reported(&ground, 70, "The host work is done.", None, true).await;

  // Nothing stands to merge, so the verifier's report is the final one, examined and not sent back.
  assert_eq!(waits(&scratch, 70).await, Value::Null, "no close is owed and no rework went back");
  assert_eq!(read(port, 70).await["review"]["check"], "promises");
  assert_eq!(read(port, 70).await["review"]["stage"], Value::Null);
}

// Agency's own review goes the same road: an answer whose send said the work is done, over files no commit took
// after it, sends the work back rather than ending the job.
#[tokio::test(flavor = "multi_thread")]
async fn agency_s_own_pass_over_files_no_commit_took_sends_the_work_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(&scratch, "worker-m", 66, 106, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-m", false, false).await;
  said_done(&ground, 66, &[]).await;
  std::fs::write(home.path().join("worker-m").join("its guard note.txt"), "left out\n").unwrap();

  agency_jobs::job_review::reported(&ground, 66, "Nothing is left.", None, true).await;

  let send = owed_send(&scratch, 66).await;

  assert_eq!(send[0], "work", "{send}");
  assert!(send[1].as_str().unwrap_or_default().contains("its guard note.txt"), "{send}");
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 66"#, vec![]).await,
    1,
    "the sending back is counted"
  );
}

// Where no places stand to carry the next stage's send on, the report waits for its examination rather than
// standing handed to nobody (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test]
async fn a_step_running_on_without_places_to_carry_its_next_stage_is_told_instead() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 106, "worker-p", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-p", 66, 106, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 66, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 66, "Cut to size.", None, false).await;

  assert!(handed.is_none(), "no send went out");

  let stood = read(port, 66).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"]),
    (&json!("reviewing"), &json!(1)),
    "{stood}"
  );

  assert!(peers.lock().unwrap().instructed().pop().is_some(), "the orderer was told");

  let text = last_entry(&peers, 106);

  assert!(text.contains("no places of its own"), "{text}");
}

// A job stopped between its send's end and the run-on's writing is handed nothing: no task moves, no report of a
// run-on stands on the record, and no send goes out (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test]
async fn a_job_stopped_while_its_stage_ran_on_is_handed_no_next_stage() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 107, "worker-k", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-k", 67, 107, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 67, &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" = 67"#, vec![]).await;

  let handed = agency_jobs::job_review::reported(&ground, 67, "Cut to size.", None, true).await;

  assert!(handed.is_none(), "a job stopped meanwhile is handed no send");

  let stood = read(port, 67).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("stopped"), &json!(1), &Value::Null),
    "the stop stands as it was, with no check raised: {stood}"
  );

  let held = peers.lock().unwrap();
  assert!(
    held.reviews.get(&107).is_none_or(|entries| entries.is_empty()),
    "nothing was written of a run-on that never happened: {:?}",
    held.reviews.get(&107)
  );
  assert_eq!(
    held.tasks[&107].iter().map(|one| one["state"].clone()).collect::<Vec<_>>(),
    vec![json!("current"), json!("waiting")],
    "no task moved for a job that was stopped",
  );
}

// What a send that ran on cost stands on the job, as it does for a report that came due for examination.
#[tokio::test]
async fn a_stage_that_ran_on_keeps_what_its_send_cost() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running_on(&peers, 108, "worker-c", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-c", 68, 108, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 68, &[]).await;

  let spent = agency_server::run_ledger::Spent {
    input_tokens: Some(100),
    output_tokens: Some(50),
    cache_read_tokens: Some(0),
    cache_write_tokens: Some(0),
    cost_micros: 4000,
  };

  agency_jobs::job_review::reported(&ground, 68, "1. Cut to size.", Some(spent), true)
    .await
    .expect("the stage ran on");

  let kept = store::one(
    scratch.db(),
    r#"SELECT "cost_micros" AS "cost", "token_count" AS "tokens" FROM "jobs" WHERE "id" = $1"#,
    vec![68.into()],
  )
  .await
  .unwrap()
  .map(|row| {
    json!({
      "cost": row.try_get::<Option<i64>>("", "cost").ok().flatten(),
      "tokens": row.try_get::<Option<i64>>("", "tokens").ok().flatten(),
    })
  })
  .unwrap_or(Value::Null);

  assert_eq!(kept["tokens"], json!(150), "the send's tokens stand: {kept}");
  assert_eq!(kept["cost"], json!(4000), "and so does what it cost: {kept}");
}

// An investigation whose report is no longer than the titles of the parts it named holds no body of its steps, so it
// goes to the supervisor and not to an implementation.
#[tokio::test(flavor = "multi_thread")]
async fn an_investigation_no_longer_than_its_parts_titles_is_not_run_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let titles: Vec<String> = (1..=5)
    .map(|part| format!("Part {part} mends the guard, its test and its document"))
    .collect();
  let titles: Vec<&str> = titles.iter().map(String::as_str).collect();

  peers.lock().unwrap().items.insert(182, item(182, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-np", 82, 182, &fixed_plan(), 1).await;
  said_done_in(&ground, 82, &[], &titles).await;

  let handed =
    agency_jobs::job_review::reported(&ground, 82, &format!("1. {}", "x".repeat(200)), None, true).await;

  assert!(handed.is_none(), "nothing is handed on");

  let member = read(port, 82).await;

  assert_eq!(
    (&member["state"], &member["review"]["stage"]),
    (&json!("reviewing"), &json!(1)),
    "{member}"
  );
  assert!(
    last_entry(&peers, 182).contains(&policy::job_review::JOB_REVIEW.run_on_no_plan),
    "{}",
    last_entry(&peers, 182)
  );
}

// The investigation's report is kept as the plan though a send of another node comes before the implementation.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_is_kept_over_a_node_between_the_investigation_and_the_implementation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let pipeline = crate::server::pipeline_graph::investigation_prepared();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(1), 4).unwrap();

  agency_jobs::pipeline_graph::install(pipeline).unwrap();
  peers.lock().unwrap().items.insert(185, item(185, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pr", 85, 185, &["Investigate", "Prepare", "Implement", "Verify"], 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 85"#,
      vec![serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;
  said_done(&ground, 85, &[]).await;
  agency_jobs::job_review::reported(&ground, 85, "Step 1: mend the guard.", None, true)
    .await
    .expect("the investigation ran on");

  let kept =
    store::one(scratch.db(), r#"SELECT "review_finding" AS "f" FROM "jobs" WHERE "id" = 85"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "f").ok().flatten());

  assert_eq!(kept.as_deref(), Some("Step 1: mend the guard."));
}

// A report that only names where the plan was written holds no steps, whatever its send said.
#[tokio::test(flavor = "multi_thread")]
async fn an_investigation_naming_only_a_plan_file_is_not_run_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(186, item(186, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pf", 86, 186, &fixed_plan(), 1).await;
  said_done(&ground, 86, &[]).await;

  let report = "The plan is ready for your comments in /srv/plans/plan-for-review.md.";
  let handed = agency_jobs::job_review::reported(&ground, 86, report, None, true).await;

  assert!(handed.is_none(), "nothing is handed on");
  assert_eq!(stands(&scratch, 86).await["stage"], json!(1));
  assert!(last_entry(&peers, 186).contains(&policy::job_review::JOB_REVIEW.run_on_no_plan));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rework_saying_the_plan_stands_hands_on_the_plan_before_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let plan = "1. Change the guard's pattern in guard.rs.";

  peers.lock().unwrap().items.insert(187, item(187, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ps", 87, 187, &fixed_plan(), 1).await;
  agency_jobs::job_review::reported(&ground, 87, plan, None, true).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'work', "review_check" = NULL WHERE "id" = 87"#,
      vec![],
    )
    .await;
  said_done(&ground, 87, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 87, "The plan stands.", None, true)
    .await
    .expect("the investigation ran on");

  assert!(handed.words.contains(plan), "{}", handed.words);

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_finding" AS "f", "report" AS "r" FROM "jobs" WHERE "id" = 87"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert!(row.try_get::<String>("", "f").unwrap().starts_with(plan));
  assert!(row.try_get::<String>("", "r").unwrap().starts_with(plan));
}

const PATH_ONLY: &str = "The plan is ready for your comments in /srv/plans/plan-for-review.md.";

// The investigation's job at its first stage, its report naming only a plan file and its send saying it is done.
async fn reported_with_no_steps(
  scratch: &Scratch,
  home: &std::path::Path,
  orderer_examines: bool,
) -> (Arc<Ground>, Peers) {
  let (ground, peers, _vars) = ground_on_peers(scratch, home).await;

  if !orderer_examines {
    settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
      .await
      .unwrap();
  }

  peers.lock().unwrap().items.insert(188, item(188, "leased", json!({ "roomId": -5 })));
  running_at(scratch, "worker-nx", 88, 188, &fixed_plan(), 1).await;
  said_done(&ground, 88, &[]).await;
  agency_jobs::job_review::reported(&ground, 88, PATH_ONLY, None, true).await;

  (ground, peers)
}

async fn assert_sent_back(scratch: &Scratch, peers: &Peers) {
  let review = &policy::job_review::JOB_REVIEW;
  let owed = owed_send(scratch, 88).await;
  let words = owed[1].as_str().unwrap_or_default();

  assert_eq!(stands(scratch, 88).await["stage"], json!(1));
  assert!(
    words.contains(&review.plan_sent_back) && words.contains(review.plan_again.trim()),
    "{owed}"
  );

  let entries = peers.lock().unwrap().reviews[&188].clone();

  assert!(entries.iter().all(|entry| entry["kind"] != "pass"), "{entries:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn agency_s_own_pass_over_a_plan_with_no_steps_sends_the_investigation_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers) = reported_with_no_steps(&scratch, home.path(), false).await;

  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_sent_back(&scratch, &peers).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_supervisor_s_pass_over_a_plan_with_no_steps_sends_the_investigation_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers) = reported_with_no_steps(&scratch, home.path(), true).await;
  let port = front(ground.clone()).await;

  let (status, member) = review(port, "tester", 88, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_sent_back(&scratch, &peers).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_rewritten_report_holds_the_plan_hands_it_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = reported_with_no_steps(&scratch, home.path(), true).await;
  let port = front(ground.clone()).await;
  let plan = "1. Change the guard's pattern in guard.rs.";
  let body = json!({ "agentName": "tester", "jobId": 88, "action": "pass", "report": plan });

  let (status, member) = call(port, reqwest::Method::POST, "/job-reviews", Some(body)).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(2)), "{member}");
  assert!(owed_send(&scratch, 88).await[1].as_str().unwrap_or_default().contains(plan));
}

// Sent back its most, the plan with no steps is asked of the supervisor, and taking the work as it stands does not
// pass it.
#[tokio::test(flavor = "multi_thread")]
async fn a_plan_with_no_steps_past_the_most_sendings_back_is_asked_and_never_passed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers) = reported_with_no_steps(&scratch, home.path(), false).await;
  let most = agency_jobs::pipeline_graph::send_back_most(&RUNNING, &RUNNING.node[0].key);
  let policy_words = &policy::job_review::JOB_REVIEW;
  let asked = async || {
    scratch
      .count(r#"SELECT COALESCE("review_question", 0) FROM "jobs" WHERE "id" = 88"#, vec![])
      .await
  };

  scratch
    .run(r#"UPDATE "jobs" SET "rejections" = $1 WHERE "id" = 88"#, vec![most.into()])
    .await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let question = asked().await;

  assert_ne!(question, 0, "the supervisor is asked");
  assert_eq!(peers.lock().unwrap().questions.len(), 1);
  assert!(peers.lock().unwrap().questions[0].to_string().contains(&policy_words.plan_unsettled));

  let reply = json!({ "questionId": question, "choice": policy_words.take_it });

  agency_jobs::job_review::ruled(scratch.db(), ground.vars(), &reply).await;
  assert_eq!(asked().await, 0);

  // The ruling is told to the supervisor, whose pass is the one that follows.
  let port = front(ground.clone()).await;
  let (status, member) = review(port, "tester", 88, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_ne!(asked().await, 0, "asked again");
  assert_eq!(stands(&scratch, 88).await["stage"], json!(1));
  assert_eq!(owed_send(&scratch, 88).await[1], Value::Null, "no implementation starts");
}
