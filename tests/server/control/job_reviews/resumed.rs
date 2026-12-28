//! A resumed job's review.

use super::*;

// A job resumed opens on the stage the job it took up stopped at, with the plan and the finding that job kept, and
// the investigation's own content is not given again (docs/job-review.md, 「A stopped job resumed」).
#[tokio::test]
async fn a_resumed_job_opens_at_the_stage_its_stopped_job_stood_at_with_the_finding() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(
    120,
    item(
      120,
      "leased",
      json!({ "goal": "The guard refuses a good command.", "background": "Written before the reader." }),
    ),
  );
  stopped_and_resumed(&scratch, 70, 71, 120, 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 71)
    .await
    .expect("the review opens on the stage the stopped job stood at");
  let words = &policy::job_review::JOB_REVIEW;

  assert!(opening.contains("The guard reads the old field."), "{opening}");
  assert!(
    opening.contains(words.stage_report.trim().lines().next().unwrap_or_default()),
    "{opening}"
  );
  assert!(opening.contains(&words.resumed_stage.replace("{job}", "70")), "{opening}");
  assert!(!opening.contains(policy::job_prompt::JOB_PROMPT.texts.background.as_str()), "{opening}");
  assert!(!opening.contains("Written before the reader."), "{opening}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_stage", "review_stages", "review_finding", "review_round" FROM "jobs" WHERE "id" = 71"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(2));
  assert_eq!(row.try_get::<i64>("", "review_round").unwrap(), 1);
  assert_eq!(
    row.try_get::<Option<String>>("", "review_stages").unwrap(),
    Some(serde_json::to_string(&fixed_plan()).unwrap())
  );
  assert_eq!(
    row.try_get::<Option<String>>("", "review_finding").unwrap().as_deref(),
    Some("The guard reads the old field.")
  );

  let opened: Vec<Value> = peers
    .lock()
    .unwrap()
    .reviews
    .get(&120)
    .cloned()
    .unwrap_or_default()
    .into_iter()
    .filter(|entry| entry["ref"] == "job:71" && entry["kind"] == "opened")
    .collect();

  assert_eq!(opened.len(), 1, "{opened:?}");
  assert!(opened[0]["body"].as_str().unwrap().starts_with("Resumed from job 70"), "{opened:?}");
}

// A verification resumed is given the last report of the implementation the stopped job recorded, the plan the work
// was to follow and the change so far, as a verification handed over is.
#[tokio::test]
async fn a_resumed_verification_is_given_the_stopped_job_s_last_implementation_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 72, 73, 121, 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-r", false, false).await;

  work_ahead(&base, "work/121");

  {
    let mut held = peers.lock().unwrap();
    let entries = held.reviews.entry(121).or_default();

    for (at, text) in [(1, "The first implementation report."), (2, "The later implementation report.")] {
      entries.push(json!({
        "id": at, "itemId": 121, "kind": "report", "body": text, "actorName": "worker",
        "ref": "job:72", "stage": 2, "round": at, "labels": {},
      }));
    }
  }

  let opening = agency_jobs::job_review::opened(&ground, 73)
    .await
    .expect("the review opens on the verification");

  assert!(opening.contains("The later implementation report."), "{opening}");
  assert!(!opening.contains("The first implementation report."), "{opening}");
  assert!(opening.contains("## The plan"), "{opening}");
  assert!(
    opening.contains("The guard reads the old field."),
    "the plan the work was to follow is handed over: {opening}"
  );
  assert!(opening.contains("work.txt"), "the change's diff is handed over: {opening}");
}

// A verification resumed is given the account of the implementation: where an answer followed the report, the answer
// and the words said before it, and not the interim report.
#[tokio::test]
async fn a_resumed_verification_is_given_the_answer_that_followed_an_interim_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 140, 141, 141, 3).await;
  work_ahead(&checkout_of(&scratch, home.path(), "worker-r", false, false).await, "work/141");

  let interim =
    "I wait for the check.\n\nWords said into this job's send while it ran:\n- Mind the second case.";
  let answer =
    "The guard is mended in guard.rs and its test refuses the bad command; the whole suite passed.";

  push_review(&peers, 141, 140, "report", 2, "worker-r", json!({}), interim);
  push_review(&peers, 141, 140, "question", 2, "bmo", json!({}), "Did the check pass?");
  push_review(&peers, 141, 140, "answer", 2, "worker-r", json!({}), answer);

  let opening = agency_jobs::job_review::opened(&ground, 141).await.expect("the review opens");

  assert!(opening.contains(answer) && opening.contains("Mind the second case."), "{opening}");
  assert!(!opening.contains("I wait for the check."), "{opening}");
}

// The account is read along every job the work was taken up by, not only the one just before.
#[tokio::test]
async fn a_verification_resumed_twice_is_given_the_first_job_s_implementation_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 142, 143, 142, 3).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (144, 142, 0, 'harness', 144, 'worker-r', 'starting', $1, '# Mend the guard', 'worker-01', 143)"#,
      vec![now_ms().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'stopped', "review_stages" = (SELECT "review_stages" FROM "jobs"
           WHERE "id" = 142), "review_stage" = 3, "review_finding" = 'The guard reads the old field.'
         WHERE "id" = 143"#,
      vec![],
    )
    .await;
  work_ahead(&checkout_of(&scratch, home.path(), "worker-r", false, false).await, "work/142");
  push_review(&peers, 142, 142, "report", 2, "worker-r", json!({}), "The first job mended the guard.");

  let opening = agency_jobs::job_review::opened(&ground, 144).await.expect("the review opens");

  assert!(opening.contains("The first job mended the guard."), "{opening}");
}

// A resumed job's own report follows what its earlier jobs left as one account: after an interim report it takes
// its place, and after the verifier's rejection it starts a new one, whatever its length.
#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_job_s_report_is_joined_to_an_earlier_one_only_where_no_verdict_stands_between() {
  let earlier =
    "The guard is mended in guard.rs, its test refuses the bad command and the whole suite passed here.";
  let interim = "Waiting.\n\nWords said into this job's send while it ran:\n- Mind the second case.";

  for (first, rejected, item) in [(interim, false, 145i64), (earlier, true, 148)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
    let _port = front(ground.clone()).await;
    let (stopped, resumed) = (item + 1000, item + 1001);
    let report = if rejected { "Added the test." } else { earlier };

    stopped_and_resumed(&scratch, stopped, resumed, item, 2).await;
    push_review(&peers, item, stopped, "report", 2, "worker-r", json!({}), first);

    if rejected {
      push_review(&peers, item, resumed, "rejection", 2, "agency", json!({}), VERIFIER_REJECTION);
    }

    scratch
      .run(
        r#"UPDATE "jobs" SET "state" = 'running', "review_stages" = $1, "review_stage" = 2 WHERE "id" = $2"#,
        vec![serde_json::to_string(&fixed_plan()).unwrap().into(), resumed.into()],
      )
      .await;
    agency_jobs::job_review::reported(&ground, resumed, report, None, false).await;

    let kept =
      store::one(scratch.db(), r#"SELECT "report" FROM "jobs" WHERE "id" = $1"#, vec![resumed.into()])
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "report")
        .unwrap();

    assert!(kept.contains(report), "{kept}");

    if rejected {
      assert!(!kept.contains(earlier), "{kept}");
    } else {
      assert!(!kept.contains("Waiting.") && kept.contains("Mind the second case."), "{kept}");
    }
  }
}

// A job past its verification keeps no stage: resumed, it opens on the verification again, and the checks its stages
// named as owed once the change is live go with it.
#[tokio::test]
async fn a_job_resumed_from_past_the_verification_opens_on_it_with_the_live_checks() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 78, 79, 122, 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "review_stage" = NULL, "review_live_checks" = '["Open the page."]'
         WHERE "id" = 78"#,
      vec![],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 79)
    .await
    .expect("the review opens on the verification");

  assert!(
    opening.contains(&policy::job_review::JOB_REVIEW.resumed_stage.replace("{job}", "78")),
    "{opening}"
  );

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_stage", "review_live_checks" FROM "jobs" WHERE "id" = 79"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(3));
  assert_eq!(
    row.try_get::<Option<String>>("", "review_live_checks").unwrap().as_deref(),
    Some(r#"["Open the page."]"#)
  );
}

// A job resumed at the implementation is handed, under the word that it goes on, the verifier's rejection its stopped
// job left unmended, so it mends what the verification sent back before it says its step is done. A report that ran
// on whole stands behind a rejection, which is then owed no more, and one that ran on no further settles nothing. The
// stage the verifier rules on reads the record to judge, not to mend, so resumed it is handed none
// (docs/job-review.md, 「A stopped job resumed」).
#[tokio::test]
async fn a_resumed_stage_is_handed_the_rejection_still_owed_to_it_and_no_other() {
  type Entry = (&'static str, i64, &'static str, Value, &'static str);

  let rejection = || ("rejection", 2, "agency", json!({}), VERIFIER_REJECTION);
  let ran_on = |body| ("report", 2, "worker-r", json!({ "ran_on": "whole" }), body);
  let verifier = || ("report", 3, "verifier", json!({}), "The verification found the guard still wrong.");
  type Case = (&'static str, (i64, i64, i64), i64, Vec<Entry>, bool);

  let cases: [Case; 4] = [
    (
      "the implementation left a rejection unmended",
      (70, 71, 120),
      2,
      vec![ran_on("The guard is mended."), verifier(), rejection()],
      true,
    ),
    (
      "the work ran on past the rejection",
      (103, 104, 131),
      2,
      vec![rejection(), ran_on("The guard test is added and the work ran on.")],
      false,
    ),
    ("a report ran on no further", (105, 106, 132), 2, vec![rejection(), verifier()], true),
    ("the verification is resumed", (109, 110, 134), 3, vec![rejection()], false),
  ];

  for (case, (stopped, resumed, item), stage, entries, handed) in cases {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
    let _port = front(ground.clone()).await;

    stopped_and_resumed(&scratch, stopped, resumed, item, stage).await;

    for (kind, at, actor, labels, body) in entries {
      push_review(&peers, item, stopped, kind, at, actor, labels, body);
    }

    let opening = agency_jobs::job_review::opened(&ground, resumed).await.expect("the review opens");

    if !handed {
      assert!(!opening.contains("The guard test is missing."), "{case}: {opening}");
      continue;
    }

    assert!(
      opening.contains("The guard reads the old field."),
      "{case}: the investigation's report is handed over: {opening}"
    );

    let resumed_word = policy::job_review::JOB_REVIEW.resumed_stage.replace("{job}", &stopped.to_string());
    let resumed_at = opening.find(&resumed_word).expect("the word that the stage goes on");
    let rejected_at = opening.find("The guard test is missing.").expect("the rejection");

    assert!(resumed_at < rejected_at, "{case}: the rejection stands after the word: {opening}");
  }
}

// The sendings back are read along the whole chain of jobs a resumed job took up, not only the one just before it:
// a job resumed twice is handed the rejection the first job left, though the job taken up in between stopped before
// it reported (docs/job-review.md, 「A stopped job resumed」).
#[tokio::test]
async fn a_job_resumed_twice_is_handed_the_rejection_the_first_job_left() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let now = now_ms();
  let stages = serde_json::to_string(&fixed_plan()).unwrap();

  repository(scratch.db(), "worker-r", "/checkouts/worker-r", &[]).await;
  // A stopped at the implementation with a rejection; B took A up and stopped before it reported; C takes B up.
  for (id, from) in [(100i64, None), (101, Some(100))] {
    scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
             "state", "started_at", "prompt", "item_agent", "review_stages", "review_stage", "review_finding",
             "resumed_from")
           VALUES ($1, 130, 0, 'harness', $1, 'worker-r', 'stopped', $2, '# Mend the guard', 'worker-01', $3, 2,
             'The guard reads the old field.', $4)"#,
        vec![id.into(), now.into(), stages.clone().into(), from.into()],
      )
      .await;
  }
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (102, 130, 0, 'harness', 102, 'worker-r', 'starting', $1, '# Mend the guard', 'worker-01', 101)"#,
      vec![now.into()],
    )
    .await;
  push_review(&peers, 130, 100, "rejection", 2, "agency", json!({}), VERIFIER_REJECTION);

  let opening = agency_jobs::job_review::opened(&ground, 102)
    .await
    .expect("the review opens on the implementation");

  assert!(
    opening.contains("The guard test is missing."),
    "the rejection the first job left is handed across the chain: {opening}"
  );
}

// The supervisor's own sending back is handed to the resumed stage in the words it first went out on.
#[tokio::test]
async fn a_resumed_implementation_is_handed_the_supervisor_s_rejection_in_its_own_words() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 107, 108, 133, 2).await;
  push_review(
    &peers,
    133,
    107,
    "rejection",
    2,
    "bmo",
    json!({ "check": "the report" }),
    "Name the commit the guard test stands in.",
  );

  let opening = agency_jobs::job_review::opened(&ground, 108)
    .await
    .expect("the review opens on the implementation");
  let heading = policy::job_review::JOB_REVIEW
    .rejection_ask
    .split('\n')
    .next()
    .unwrap_or_default()
    .to_owned();

  assert!(
    opening.contains(&heading),
    "the supervisor's rejection is told in its own words: {opening}"
  );
  assert!(opening.contains("Name the commit the guard test stands in."), "{opening}");
}

// A job resumed after its supervisor answered a blocked question is handed that answer in the words it went out on.
#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_implementation_is_handed_the_answer_to_its_blocked_question() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 109, 110, 134, 2).await;
  push_review(
    &peers,
    134,
    109,
    "ruling",
    2,
    "bmo",
    json!({ "blocked": "answer" }),
    "Use the spare key.",
  );

  let opening = agency_jobs::job_review::opened(&ground, 110)
    .await
    .expect("the review opens on the implementation");
  let answered = JOB_REVIEW.blocked_answered.replace("{words}", "Use the spare key.");

  assert!(opening.contains(&answered), "{opening}");
}

// An implementation resumed with no plan to hand it is told the plan is missing, never handed an empty one.
#[tokio::test]
async fn a_resumed_implementation_with_no_plan_is_told_it_is_missing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 83, 84, 183, 2).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_finding" = NULL WHERE "id" = 83"#, vec![])
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 84).await.expect("the review opens");

  assert!(opening.contains(&policy::job_review::JOB_REVIEW.plan_missing), "{opening}");
}
