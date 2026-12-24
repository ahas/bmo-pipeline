//! Review nodes of a plan.

use super::*;

// A part's implementation that ends with a review node behind it hands its report to that review: the report
// stands under the implementation's stage, the job stands at the review's stage with the check due and the
// supervisor told, and the session the part's send left is kept for the rework (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_ending_at_a_review_node_stands_the_job_at_its_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(171, item(171, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv1", 71, 171, 2, 0).await;
  said_done_part(&ground, 71, 1).await;
  agency_jobs::job_review::reported(&ground, 71, "The road in is written.", None, true).await;

  let member = read(port, 71).await;

  assert_eq!(member["state"], "reviewing", "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"], &member["review"]["round"]),
    (&json!(3), &json!("promises"), &json!(1)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 71).await, [("part_review".to_owned(), 1)]);

  let entries = peers.lock().unwrap().reviews[&171].clone();
  let report = entries.iter().find(|entry| entry["kind"] == "report").expect("the report is entered");

  assert_eq!((&report["stage"], &report["body"]), (&json!(2), &json!("The road in is written.")));

  assert_eq!(
    last_order(&peers).as_deref(),
    Some("Job#171 review: job 71, stage 3/6, round 1, check promises")
  );

  let kept =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 71"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert!(
    kept.is_some_and(|session| session.contains("s-part")),
    "the part's session stays for the rework"
  );
}

// A part reworked after a rejection, whose report comes back to the review node, stands at the review in round 1:
// the round the rework ran in is the implementation's, not the review's.
#[tokio::test(flavor = "multi_thread")]
async fn a_reworked_part_reaches_its_review_node_in_the_first_round() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(179, item(179, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv9", 79, 179, 2, 1).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_round" = 2, "rejections" = 1 WHERE "id" = 79"#, vec![])
    .await;
  said_done_part(&ground, 79, 1).await;
  agency_jobs::job_review::reported(&ground, 79, "The road in is mended.", None, true).await;

  let member = read(port, 79).await;

  assert_eq!(
    (&member["review"]["stage"], &member["review"]["round"], &member["review"]["rejections"]),
    (&json!(3), &json!(1), &json!(1)),
    "{member}"
  );
  assert_eq!(
    last_order(&peers).as_deref(),
    Some("Job#179 review: job 79, stage 3/6, round 1, check promises")
  );
}

// A report that said nothing and left files outside a commit still ends at the review node, the review told what
// was found with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_that_did_not_say_its_step_done_still_goes_to_the_review_node_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(172, item(172, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv2", 72, 172, 2, 0).await;
  agency_jobs::job_review::reported(&ground, 72, "The road in is half written.", None, true).await;

  assert_eq!(read(port, 72).await["review"]["stage"], json!(3));
  assert!(
    last_entry(&peers, 172).contains(&policy::job_review::JOB_REVIEW.run_on_unsaid),
    "{}",
    last_entry(&peers, 172)
  );
}

// A rejection at a review node goes back along its `fail` edge to the implementation of the same part, and the send
// that carries it works that stage, which the job's row stands at; the count of rejections moves on.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_at_a_review_node_sends_the_part_back_to_its_implementation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-review-agent";

  peers.lock().unwrap().items.insert(173, item(173, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv3", 73, 173, 2, 0).await;
  said_done_part(&ground, 73, 1).await;
  agency_jobs::job_review::reported(&ground, 73, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 73, "reject", Some("The road in has no test.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["rejections"], &member["review"]["round"]),
    (&json!(2), &json!(1), &json!(2)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 73).await, [("implementation".to_owned(), 1)]);
  assert_eq!(stands(&scratch, 73).await["step"], "work");

  // This ground stands no places, so the rework's send fails as it goes out; that it went out is what is read.
  until_state(port, 73, "stopped").await;
}

// A pass at a review node hands the next part's implementation over, with the review's report as its content.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_at_a_review_node_hands_the_next_part_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-pass-agent";

  peers.lock().unwrap().items.insert(174, item(174, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv4", 74, 174, 2, 0).await;
  said_done_part(&ground, 74, 1).await;
  agency_jobs::job_review::reported(&ground, 74, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 74, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["rejections"]),
    (&json!(4), &json!(0)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 74).await, [("implementation".to_owned(), 2)]);

  until_state(port, 74, "stopped").await;
}

// A rejection at a review node whose `fail` edge was taken its most is put to the supervisor as a question, and the
// work is not sent back.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_past_the_most_of_a_review_node_s_edge_is_put_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-bounded-agent";

  peers
    .lock()
    .unwrap()
    .items
    .insert(175, item(175, "leased", json!({ "scope": "-1750" })));
  interleaved_at(&scratch, "worker-rv5", 75, 175, 2, 2).await;
  said_done_part(&ground, 75, 1).await;
  agency_jobs::job_review::reported(&ground, 75, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 75, "reject", Some("The road in still has no test.")).await;

  assert_eq!(
    (status, &member["review"]["stage"], &member["review"]["rejections"]),
    (200, &json!(3), &json!(0)),
    "{member}"
  );
  assert_eq!(member["review"]["question"], json!(1), "{member}");
  assert_eq!(stands(&scratch, 75).await["stage"], 3);

  let held = peers.lock().unwrap();
  let asked = held
    .calls
    .iter()
    .find(|call| call.method.as_str() == "POST" && call.path == "/questions")
    .expect("the question asked");

  assert_eq!(asked.body["addressee"], "supervisor");
}

// A verification that fails sends the work back to the last part's implementation, whose report goes to that part's
// review node again: the job stands at the stage of the second review.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_verification_sends_the_last_part_back_and_its_report_returns_to_its_review() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(176, item(176, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv6", 76, 176, 6, 0).await;
  agency_jobs::job_review::reported(&ground, 76, "The change does not pass.", None, true).await;

  assert_eq!(stands(&scratch, 76).await["stage"], 4, "back to the second part's implementation");
  assert_eq!(running_nodes(&scratch, 76).await, [("implementation".to_owned(), 2)]);

  said_done(&ground, 76, &[]).await;
  agency_jobs::job_review::reported(&ground, 76, "The second part is mended.", None, true).await;

  let member = read(port, 76).await;

  assert_eq!(
    (&member["state"], &member["review"]["stage"]),
    (&json!("reviewing"), &json!(5)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 76).await, [("part_review".to_owned(), 2)]);
}

// A question and a correction at a review node's stage work the seat of the node it examines, and a stage that calls
// a tool takes neither (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_question_at_a_review_node_is_carried_and_a_tool_stage_takes_none() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-ask-agent";

  peers.lock().unwrap().items.insert(177, item(177, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv7", 77, 177, 2, 0).await;
  said_done_part(&ground, 77, 1).await;
  agency_jobs::job_review::reported(&ground, 77, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 77, "ask", Some("Why this road?")).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(3)), "{member}");
  assert_eq!(stands(&scratch, 77).await["step"], "question");
  until_state(port, 77, "stopped").await;

  // A tool node's stage: nothing is asked of it.
  let tooled = crate::server::pipeline_graph::with_tool_and_instruction();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&tooled, Some(2), 5).unwrap();

  agency_jobs::pipeline_graph::install(tooled).unwrap();
  running_at(&scratch, "worker-rv8", 78, 178, &["a", "b", "c", "d", "e"], 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_check" = 'promises', "review_step" = NULL,
           "review_nodes" = $2 WHERE "id" = $1"#,
      vec![78.into(), serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;

  for action in ["ask", "correct"] {
    let (status, refused) = review(port, agent, 78, action, Some("A word.")).await;

    assert_eq!((status, refused["code"].as_str()), (409, Some("tool-node")), "{action}: {refused}");
  }
}

// The investigation's report passed at its review is the plan the implementation behind it is handed
// (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_at_the_investigation_s_review_hands_the_implementation_its_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let pipeline = crate::server::pipeline_graph::investigation_reviewed();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(1), 4).unwrap();

  agency_jobs::pipeline_graph::install(pipeline).unwrap();
  peers.lock().unwrap().items.insert(181, item(181, "leased", json!({ "roomId": -5 })));
  running_at(
    &scratch,
    "worker-rv11",
    81,
    181,
    &["Investigate", "Review it", "Implement", "Verify"],
    1,
  )
  .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 81"#,
      vec![serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;
  said_done(&ground, 81, &[]).await;
  agency_jobs::job_review::reported(&ground, 81, "Step 1: mend the guard.", None, true).await;

  let (status, member) = review(port, "plan-pass-agent", 81, "pass", None).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(3)), "{member}");

  let kept = owed_send(&scratch, 81).await[1].as_str().unwrap_or_default().to_owned();

  assert!(kept.contains("Step 1: mend the guard."), "{kept}");

  until_state(port, 81, "stopped").await;
}

// A pass at the investigation's review over a report with no steps takes the review's edge back instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_at_the_investigation_s_review_over_no_steps_sends_the_investigation_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let pipeline = crate::server::pipeline_graph::investigation_reviewed();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(1), 4).unwrap();

  agency_jobs::pipeline_graph::install(pipeline).unwrap();
  peers.lock().unwrap().items.insert(183, item(183, "leased", json!({ "roomId": -5 })));
  running_at(
    &scratch,
    "worker-rv13",
    83,
    183,
    &["Investigate", "Review it", "Implement", "Verify"],
    1,
  )
  .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 83"#,
      vec![serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;
  said_done(&ground, 83, &[]).await;
  agency_jobs::job_review::reported(&ground, 83, "The plan is in a file.", None, true).await;

  let (status, member) = review(port, "plan-pass-agent", 83, "pass", None).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(1)), "{member}");

  let words = owed_send(&scratch, 83).await[1].as_str().unwrap_or_default().to_owned();
  let policy_words = &policy::job_review::JOB_REVIEW;

  assert!(
    words.contains(&policy_words.plan_sent_back) && words.contains(policy_words.plan_again.trim()),
    "{words}"
  );

  let entries = peers.lock().unwrap().reviews[&183].clone();

  assert!(entries.iter().all(|entry| entry["kind"] != "pass"), "{entries:?}");
}
