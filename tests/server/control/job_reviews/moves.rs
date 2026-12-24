//! The review's moves.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn an_answered_send_puts_the_job_under_review_and_keeps_its_checkout() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;

  running(&scratch, "worker-r", 21, 61, &[]).await;
  seated(&scratch, 21).await;
  agency_jobs::job_review::reported(
    &ground,
    21,
    "Done: the guard is mended and its test passes.",
    None,
    true,
  )
  .await;

  // Its agent answers for it until it ends: the seat its send was let in on stays the job's under review.
  assert_eq!(seat_state(&scratch, 21).await, 1);

  let member = read(port, 21).await;

  assert_eq!(member["state"], "reviewing", "{member}");
  assert_eq!(member["report"], "Done: the guard is mended and its test passes.");
  assert_eq!(
    (&member["review"]["check"], &member["review"]["round"], &member["review"]["rejections"]),
    (&json!("promises"), &json!(1), &json!(0))
  );

  // The job keeps its checkout while it is under review.
  let (_, view) = call(port, reqwest::Method::GET, "/repositories/worker-r", None).await;

  assert!(!view["checkouts"][0]["job"].is_null(), "{view}");
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/21", None).await.1["state"], "running");

  let (_, listed) = call(port, reqwest::Method::GET, "/jobs?running=true", None).await;

  assert_eq!(listed["items"][0]["id"], 21, "{listed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_review_takes_only_its_moves_and_a_pass_hands_the_verification_stage_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "reviewing-chat-agent";

  running_at(&scratch, "worker-s", 22, 62, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 22, "All of it is done.", None, true).await;

  // A move outside the four, and one that needs words and names none, are refused.
  let (status, refused) = review(port, agent, 22, "approve", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, refused) = review(port, agent, 22, "reject", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  // The owner is not asked before the work was sent back as often as the ceiling.
  let (status, refused) = review(port, agent, 22, "escalate", Some("Is this his call?")).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("escalation-early")), "{refused}");

  // One check, one verdict: passed, it hands the verification stage over with its report.
  let (status, member) = review(port, agent, 22, "pass", Some("Every promise is kept.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(3), &Value::Null),
    "{member}"
  );

  // A job no longer under review takes no move.
  let (status, refused) = review(port, agent, 22, "pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("not-reviewing")), "{refused}");
}

// One report, one instruction, one verdict (docs/job-review.md, 「The checks」): the orderer is told the one check as
// one line naming it, with none of the report, and the single pass carries the stage on. The route's
// answer carries the job's position alone, read once through the route and once through the agency's own client,
// which is what the review tool calls.
#[tokio::test(flavor = "multi_thread")]
async fn one_check_and_one_verdict_settle_a_report_and_the_move_answers_where_the_job_stands() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "client-reviewing-agent";
  let report = "All of it is done: the guard is mended and its test passes.";

  peers.lock().unwrap().items.insert(66, item(66, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-c", 26, 66, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 26, report, None, true).await;

  // The one order names the one check and carries nothing of the report.
  send_due(scratch.db(), &vars).await.unwrap();

  let orders: Vec<String> = peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .filter(|told| told["kind"] == "job-review:66")
    .map(|told| told["said"]["order"].as_str().unwrap_or_default().to_owned())
    .collect();
  let order = orders.iter().find(|told| told.ends_with("check promises")).unwrap();

  assert!(order.starts_with("Job#66 review: job 26, stage "), "{order}");
  assert!(orders.iter().all(|told| !told.contains('\n') && !told.contains(report)), "{orders:?}");

  // The one verdict carries the stage on, its entry written once under the check it passed, and the answer carries
  // the job's position alone: no report, no steps and no spend.

  let (status, member) = review(port, agent, 26, "pass", Some("Every promise is kept.")).await;

  assert_eq!(status, 200, "{member}");
  let mut fields: Vec<&String> = member.as_object().unwrap().keys().collect();

  fields.sort();
  assert_eq!(fields, ["id", "itemId", "review", "state"]);
  assert_eq!(
    member["review"],
    json!({ "stage": 3, "stages": 3, "round": 1, "check": null, "rejections": 0, "question": null })
  );

  let passes: Vec<Value> = peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|call| call.path == "/items/66/reviews" && call.body["kind"] == "pass")
    .map(|call| call.body.clone())
    .collect();

  assert_eq!(passes.len(), 1, "{passes:?}");
  assert_eq!(passes[0]["labels"]["check"], "promises");

  // The stage went out as a send, which finds no seat on this ground; it is waited out, so nothing of it still
  // holds the store when the test's database is dropped.
  until_state(port, 26, "stopped").await;
}

// A job under review outlives the policy its check was read from: one standing at a check the policy holds not is
// passed as it stands, its orderer told nothing of it, and the review goes on from there (docs/job-review.md,
// 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_standing_at_a_check_the_policy_holds_not_is_passed_and_goes_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(70, item(70, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-n", 30, 70, &["Investigate", "Implement"]).await;

  // A report of an earlier agency, examined once already and standing at the check that followed that one: no send
  // going out, no owner's question out.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = 'decisions',
           "review_words" = '1. The whole of it is done.'
         WHERE "id" = 30"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::pass_unheld_checks(ground.clone(), None).await;

  // The stage passed and the next one was handed over as a send, which finds no seat on this ground and is waited
  // out; the check that stands no more owes nothing.
  let member = until_state(port, 30, "stopped").await;

  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(2), &Value::Null),
    "{member}"
  );
  assert!(
    owed(scratch.db(), "job-review:70").await.unwrap().is_empty(),
    "nothing of it stands owed"
  );

  // Agency passed it, under its own name, naming the check its record stood on.
  let passes: Vec<Value> = peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|call| call.path == "/items/70/reviews" && call.body["kind"] == "pass")
    .map(|call| call.body.clone())
    .collect();

  assert_eq!(passes.len(), 1, "{passes:?}");
  assert_eq!(passes[0]["actorName"], "agency", "{passes:?}");
  assert_eq!(passes[0]["labels"]["check"], "decisions", "{passes:?}");
  assert!(passes[0]["body"].as_str().unwrap().contains("holds not"), "{passes:?}");

  // No order goes out to an orderer for a check that does not stand.
  assert!(
    peers.lock().unwrap().instructed().iter().all(|told| told["kind"] != "job-review:70"),
    "{:?}",
    peers.lock().unwrap().instructed()
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_is_counted_and_a_stage_passed_hands_the_next_one_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "staging-chat-agent";

  // Sent back: counted, the round moves on, and the rework goes out as a send of the job.
  running(&scratch, "worker-t", 23, 63, &[]).await;
  agency_jobs::job_review::reported(&ground, 23, "Done, but the docs are for later.", None, true).await;

  let (status, member) =
    review(port, agent, 23, "reject", Some("The docs were part of the brief: write them now.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["rejections"], &member["review"]["round"]), (&json!(1), &json!(2)));

  // This ground stands no places, so the rework's send fails as it goes out; that it went out is what is read.
  until_state(port, 23, "stopped").await;

  // Two stages: the first stage's one verdict hands the second over as the next send.
  running(&scratch, "worker-u", 24, 64, &["Change the screen", "Check it with the design skill"]).await;
  agency_jobs::job_review::reported(&ground, 24, "1. The screen is changed.", None, true).await;

  let (status, member) = review(port, agent, 24, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["stage"], &member["review"]["round"]), (&json!(2), &json!(1)));
  assert_eq!(member["review"]["stages"], 3);
  assert_eq!(read(port, 24).await["review"]["stages"], json!(fixed_plan()));
  // The second stage goes out as a send the way the rework did; it is waited out, so no send of it still holds the
  // store when the test's database is dropped.
  until_state(port, 24, "stopped").await;
}

// The verification handed over by the orderer's pass — the road an implementation whose send did not say its step
// is done takes — is given that implementation's report and the diff of the job's branch against its main, and
// neither the investigation's report nor the item's background or conversation
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verification_stage_is_given_the_implementation_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "verifying-chat-agent";

  running(&scratch, "worker-v", 25, 65, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 25"#, vec![]).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-v", false, false).await;

  work_ahead(&base, "work/65");

  agency_jobs::job_review::reported(&ground, 25, "The guard is mended.", None, true).await;

  let (status, member) = review(port, agent, 25, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["review"]["stage"], json!(3), "the verification stage is handed over: {member}");

  let kept = owed_send(&scratch, 25).await[1].as_str().unwrap_or_default().to_owned();

  assert!(
    kept.contains("The guard is mended."),
    "the implementation's report is handed over: {kept}"
  );
  assert!(kept.contains("work.txt"), "the change's diff is handed over: {kept}");

  let heading = policy::job_review::JOB_REVIEW
    .stage_diff
    .trim_start()
    .split('{')
    .next()
    .unwrap_or_default()
    .trim();

  assert!(kept.contains(heading), "the diff stands under its own heading: {kept}");

  let session: Option<String> =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 25"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert_eq!(session, None, "the verification opens a fresh session");

  until_state(port, 25, "stopped").await;
}

// A review whose kept plan cannot be read opens no prompt on a plan of one stage: the error names the job and the
// column.
#[tokio::test]
async fn a_review_over_an_unreadable_plan_is_refused_naming_the_job_and_the_column() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "review_stages")
         VALUES (64, 109, 0, 'harness', 64, 'worker-b', 'starting', $1, '# Mend the guard', 'worker-01',
           'not json')"#,
      vec![now.into()],
    )
    .await;

  let why = agency_jobs::job_review::opened(&ground, 64).await.expect_err("the plan cannot be read");

  assert!(why.contains("job 64") && why.contains("review_stages"), "{why}");
}

// The investigation is the one stage given the item's background, what was found before filing it and the words it
// was asked in (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test]
async fn the_investigation_is_given_the_item_s_background_and_conversation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let now = now_ms();

  peers.lock().unwrap().items.insert(
    108,
    item(
      108,
      "leased",
      json!({
        "goal": "The guard refuses a good command.",
        "background": "The guard was written before the reader stood.",
        "found": "The guard reads the old field at src/guard.rs:40; its test passes the old field too.",
        "conversation": [
          { "speakerName": "the owner", "text": "The guard turns a good command away." },
          { "speakerName": "the supervisor", "text": "Mend it in the reader." }
        ],
      }),
    ),
  );
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent")
         VALUES (63, 108, 0, 'harness', 63, 'worker-b', 'starting', $1, '# Mend the guard', 'worker-01')"#,
      vec![now.into()],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 63)
    .await
    .expect("the review opens on the investigation");

  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.background.as_str()),
    "the background stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard was written before the reader stood."), "{opening}");
  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.found.as_str()),
    "what was found stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard reads the old field at src/guard.rs:40"), "{opening}");
  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.conversation.as_str()),
    "the conversation stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard turns a good command away."), "{opening}");
  assert!(opening.contains("Mend it in the reader."), "{opening}");
}

// The writing that carries a job on is what lets go of its report's check (docs/job-review.md, 「The checks」):
// refused, the check stays due and owed as it was, and the next verdict carries the job on. A row left standing
// under review with no check, no send, no wait and no question would be told to nobody and passed by nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_way_on_the_store_refuses_leaves_the_check_due_and_the_next_one_goes_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "refusing-chat-agent";

  peers.lock().unwrap().items.insert(71, item(71, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-x", 31, 71, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 31, "1. The first stage is whole.", None, true).await;

  // The store refuses the one writing that hands the next stage over.
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_handing CHECK
           (NOT ("review_stage" = 2 AND "review_waits" IS NULL))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 31, "pass", None).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 31).await;

  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("reviewing"), &json!(1), &json!("promises")),
    "the report is still owed its verdict: {stood}"
  );
  assert!(
    peers.lock().unwrap().reviews[&71].iter().all(|entry| entry["kind"] != json!("pass")),
    "a pass the store refused wrote no verdict: {:?}",
    peers.lock().unwrap().reviews[&71]
  );
  assert_eq!(owed(scratch.db(), "job-review:71").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it again: the next verdict carries the stage on and lets the check go with it.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_handing"#, vec![]).await;

  let (status, member) = review(port, agent, 31, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(2), &Value::Null),
    "{member}"
  );
  assert!(
    owed(scratch.db(), "job-review:71").await.unwrap().is_empty(),
    "nothing of it stands owed"
  );

  // The stage went out as a send, which finds no seat on this ground; it is waited out.
  until_state(port, 31, "stopped").await;
}

// A pass may carry the report written again for the person it is for: it stands beside the worker's own words in
// the item's review, moves onto the job's own line and is what the job ends with, and overwrites nothing
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_may_carry_the_report_written_again_for_the_person_it_is_for() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "rewording-chat-agent";

  running_at(&scratch, "worker-w", 41, 81, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 41, "Done. The guard refuses it now.", None, true).await;

  let (status, member) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 41,
      "action": "pass",
      "report": "The work is done: the guard refuses a good command.",
    })),
  )
  .await;

  assert_eq!(status, 200, "{member}");

  let entries = peers.lock().unwrap().reviews[&81].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();
  let of = |kind: &str| -> Vec<&Value> { entries.iter().filter(|entry| entry["kind"] == kind).collect() };

  assert!(kinds.ends_with(&["correction", "pass"]), "{kinds:?}");
  assert_eq!(kinds.iter().filter(|kind| **kind == "correction").count(), 1, "{kinds:?}");
  assert_eq!(of("correction")[0]["body"], "The work is done: the guard refuses a good command.");
  assert_eq!(of("correction")[0]["labels"]["corrects"], "report");
  assert_eq!(
    of("report")[0]["body"],
    "Done. The guard refuses it now.\n\n## What was found\n\n- Its send did not say with `bmo job done` that the \
     step is done, so the step is not taken as done whole.",
    "the worker's own words stand, with what was found beside them"
  );
  assert_eq!(read(port, 41).await["review"]["stage"], json!(3));
}

// A correction hands the job the sentences and moves the round on, and the count of times the work was sent back
// does not move with it (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_correction_goes_to_the_job_and_sends_the_work_back_no_further() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "correcting-chat-agent";

  running(&scratch, "worker-k", 42, 82, &[]).await;
  agency_jobs::job_review::reported(&ground, 42, "Done, with the row saying its words.", None, true).await;

  let (status, member) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 42,
      "action": "correct",
      "text": "i18n/locales/ko.yaml todo.state.awaiting: the row is to say the words of the queue, not its own.",
    })),
  )
  .await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["rejections"], &member["review"]["round"]), (&json!(0), &json!(2)));

  // The sentences go out as a send of the job. This ground stands no places, so the send fails as it goes out;
  // that it went out is what is read.
  until_state(port, 42, "stopped").await;

  let entries = peers.lock().unwrap().reviews[&82].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(kinds.ends_with(&["correction"]), "{kinds:?}");
  assert!(!kinds.contains(&"rejection"), "{kinds:?}");
  assert_eq!(
    entries
      .iter()
      .rev()
      .find(|entry| entry["kind"] == "correction")
      .expect("the correction")["labels"]["corrects"],
    "sentences"
  );
}

// A report handed with any other action is refused before anything is written: the verdict that lets the worker's
// words stand as they were is the pass's alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_written_again_belongs_to_a_pass_and_to_no_other_action() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "repeating-report-chat-agent";

  running(&scratch, "worker-m", 43, 83, &[]).await;
  agency_jobs::job_review::reported(&ground, 43, "Done.", None, true).await;

  let (status, body) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 43,
      "action": "reject",
      "text": "Go on: the checks are not run.",
      "report": "The work is whole.",
    })),
  )
  .await;

  assert_eq!(status, 400, "{body}");
  assert_eq!(body["code"], "bad-request");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&83].iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, ["report"], "a refusal writes nothing: {kinds:?}");
  drop(held);
}

#[tokio::test]
async fn a_cut_between_a_stage_and_its_send_leaves_the_job_where_it_stood() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-stage-chat-agent";

  peers.lock().unwrap().items.insert(75, item(75, "leased", json!({ "roomId": -5 })));
  peers.lock().unwrap().work_orders.insert(
    75,
    json!({
      "state": "saved",
      "steps": ["Investigate", "Implement", "Verify it whole"],
      "open": false,
      "liveStage": null
    }),
  );
  running(&scratch, "worker-a", 35, 75, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 35, "1. Investigated.", None, true).await;

  // The store refuses the one writing that hands the next stage over with its send: the stage, the plan, the
  // round, the wait and the check let go and the send going out stand or fall together (docs/job-review.md,
  // 「The checks」).
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_carry CHECK
           (NOT ("review_stage" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 35, "pass", None).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 35).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("reviewing"), &json!(1), &json!("promises")),
    "the job stands where it did, its report still owed its verdict: {stood}"
  );
  assert_eq!(
    kept(&scratch, 35).await,
    json!(["Investigate", "Implement"]),
    "the plan the job keeps did not move without its stage"
  );
  assert_eq!(owed(scratch.db(), "job-review:75").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it: the next verdict carries the stage, the plan and the send out together.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_carry"#, vec![]).await;

  let (status, member) = review(port, agent, 35, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["stage"], &member["review"]["stages"]), (&json!(2), &json!(3)));
  assert_eq!(
    kept(&scratch, 35).await,
    json!(fixed_plan()),
    "the plan it runs on is the fixed one, carried with the stage"
  );

  until_state(port, 35, "stopped").await;
}

// The round a sending back moves on goes out with its rework's send in one writing (docs/job-review.md,
// 「The checks」): the store refusing that writing leaves the count of times the work went back, the round and the
// stage where they stood, the report still owed its verdict and the orderer told the check again. The making again
// carries all of them out together.
#[tokio::test]
async fn a_cut_between_a_sending_back_and_its_send_leaves_the_count_and_the_round_unmoved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-reject-chat-agent";

  peers.lock().unwrap().items.insert(87, item(87, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-y", 47, 87, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 47, "Investigated, but on no ground.", None, true).await;

  // The store refuses the writing that carries the round, the count and the stage out with the rework's send.
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_sending CHECK
           (NOT ("review_round" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) =
    review(port, agent, 47, "reject", Some("Name the ground the finding stands on.")).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 47).await;

  assert_eq!(
    (&stood["review"]["round"], &stood["review"]["rejections"], &stood["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the round, the count and the check stand where they did: {stood}"
  );
  assert_eq!(stands(&scratch, 47).await["step"], Value::Null, "no rework went out");
  assert_eq!(owed(scratch.db(), "job-review:87").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it: the rework's send goes out with the round it moved on and the sending back counted.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_sending"#, vec![]).await;

  let (status, member) =
    review(port, agent, 47, "reject", Some("Name the ground the finding stands on.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(2), &json!(1), &Value::Null),
    "{member}"
  );
  assert_eq!(stands(&scratch, 47).await["step"], json!("work"), "the rework's send stands with them");

  until_state(port, 47, "stopped").await;
}

// A correction moves the round on and counts no sending back, and the round goes out with its send in the one
// writing too: refused, the round stands where it did with its check still due, and the same verdict made again
// hands the sentences over (docs/job-review.md, 「The checks」).
#[tokio::test]
async fn a_cut_between_a_correction_and_its_send_leaves_the_round_unmoved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-correct-chat-agent";

  peers.lock().unwrap().items.insert(88, item(88, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-z", 48, 88, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 48, "Done, with the row saying its own words.", None, true)
    .await;

  let sentences = "i18n/locales/ko.yaml todo.state.awaiting: the row is to say the words of the queue.";

  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_correcting CHECK
           (NOT ("review_round" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 48, "correct", Some(sentences)).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 48).await;

  assert_eq!(
    (&stood["review"]["round"], &stood["review"]["rejections"], &stood["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the round did not move without the send that carries the sentences: {stood}"
  );
  assert_eq!(stands(&scratch, 48).await["step"], Value::Null, "no send went out");

  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_correcting"#, vec![]).await;

  let (status, member) = review(port, agent, 48, "correct", Some(sentences)).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(2), &json!(0), &Value::Null),
    "{member}"
  );
  assert_eq!(
    stands(&scratch, 48).await["step"],
    json!("work"),
    "the sentences went out with the round"
  );

  until_state(port, 48, "stopped").await;
}

// A question's send is the one verdict that leaves the check due standing: the same report is examined again once
// its answer comes back, and nothing else of the review's position moves with it (docs/job-review.md,
// 「The checks」).
#[tokio::test]
async fn a_question_goes_out_with_its_check_still_due_and_no_round_moved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "asking-chat-agent";

  peers.lock().unwrap().items.insert(89, item(89, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-j", 49, 89, &[]).await;
  agency_jobs::job_review::reported(&ground, 49, "Done, on the road the brief names.", None, true).await;

  let (status, member) = review(port, agent, 49, "ask", Some("Which road answered the send?")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the same check stays due under the answer: {member}"
  );
  assert_eq!(
    stands(&scratch, 49).await,
    json!({ "stage": 2, "waits": null, "step": "question" }),
    "the question's send goes out with the round and the stage standing where they were"
  );

  until_state(port, 49, "stopped").await;
}

// The owner's own pass from the console (docs/job-review.md, 「The owner's pass」): it carries no send of his, it
// passes the stage due as the orderer would and ends a job at its last stage, and a job no longer under review takes
// none.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_s_pass_from_the_console_ends_a_job_at_its_last_stage_with_no_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-o", 31, 71, &fixed_plan(), 3).await;
  // A report standing under the orderer's check at the plan's last stage, as the close is reached.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = 'promises',
           "review_words" = 'The branch is ready.', "report" = 'The branch is ready.' WHERE "id" = 31"#,
      vec![],
    )
    .await;

  let (status, refused) = call(port, reqwest::Method::POST, "/jobs/nothing/owner-pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/31/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["state"], "ended", "{member}");
  assert_eq!(read(port, 31).await["report"], "The branch is ready.");

  let (status, refused) = call(port, reqwest::Method::POST, "/jobs/31/owner-pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("not-reviewing")), "{refused}");
}

// A job that was running before its row kept any node holds its stage number alone: it is read as the node of the
// default pipeline at that stage and goes on from there, its row keeping the nodes from its next move on.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_keeping_only_its_stage_number_goes_on_from_the_node_of_that_stage() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let fixed = fixed_plan();

  peers.lock().unwrap().items.insert(145, item(145, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ls", 101, 145, &fixed, 2).await;
  checkout_of(&scratch, home.path(), "worker-ls", false, false).await;
  assert_eq!(nodes(&scratch, 101).await, Value::Null);

  said_done(&ground, 101, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 101, "The guard is mended.", None, true)
    .await
    .unwrap();

  assert!(
    handed.words.contains("stage 3 of 3") && handed.words.contains(fixed[2]),
    "{}",
    handed.words
  );
  assert!(handed.words.contains(review.verifier_ask.trim()), "{}", handed.words);
  assert!(handed.words.contains("The guard is mended."), "{}", handed.words);
  assert_eq!(stands(&scratch, 101).await, json!({ "stage": 3, "waits": null, "step": "work" }));
  assert_eq!(nodes(&scratch, 101).await, dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 0)));

  peers.lock().unwrap().items.insert(146, item(146, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-lv", 102, 146, &fixed, 3).await;
  checkout_of(&scratch, home.path(), "worker-lv", false, false).await;
  assert_eq!(nodes(&scratch, 102).await, Value::Null);

  agency_jobs::job_review::reported(&ground, 102, "The guard still bites.", None, true).await;

  let words = owed_send(&scratch, 102).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("stage 2 of 3") && words.contains("The guard still bites."), "{words}");
  assert_eq!(stands(&scratch, 102).await, json!({ "stage": 2, "waits": null, "step": "work" }));
  assert_eq!(
    nodes(&scratch, 102).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("failed", 1, 1))
  );
}
