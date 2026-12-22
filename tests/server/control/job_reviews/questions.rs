//! Blocked work asked of the supervisor.

use super::*;

// The supervisor's answer to a blocked job's question goes to the job itself, a choice with words or words alone,
// with nothing counted as sent back; a job that gave its checkout up while it waited takes it again
// (docs/job-review.md, 「The owner's word」).
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_to_a_blocked_question_sends_the_work_on_and_counts_nothing() {
  for (job, item_id, reply) in [
    (
      90,
      190,
      json!({ "questionId": 1, "choice": JOB_REVIEW.blocked_go_on, "text": "Use the spare key." }),
    ),
    (91, 191, json!({ "questionId": 1, "text": "Use the spare key." })),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
    let worker = format!("worker-{job}");

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    running_at(&scratch, &worker, job, item_id, &part_plan(), 3).await;
    checkout_of(&scratch, home.path(), &worker, false, false).await;
    say_blocked(&ground, job, "A key is missing.").await;
    agency_jobs::job_review::reported(&ground, job, "Nothing runs without it.", None, true).await;

    let orderer = Default::default();

    assert!(agency_jobs::job_review::blocked_due(scratch.db(), &vars, 1, &orderer).await.unwrap());

    let parked = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "review_parked""#;

    assert_eq!(scratch.count(parked, vec![job.into()]).await, 1);
    assert!(agency_jobs::job_review::answered_blocked(ground.clone(), None::<Arc<StandIn>>, &reply).await);

    let owed = owed_send(&scratch, job).await;
    let words = owed[1].as_str().unwrap_or_default();

    assert_eq!(owed[0], json!("work"), "{owed}");
    assert!(words.contains("Use the spare key."), "{words}");

    let counted = r#"SELECT "rejections" FROM "jobs" WHERE "id" = $1 AND "review_question" IS NULL"#;

    assert_eq!(scratch.count(counted, vec![job.into()]).await, 0);
    let nodes: Value = serde_json::from_str(&stands_nodes(&scratch, job).await.unwrap()).unwrap();
    let nodes = nodes["nodes"].as_object().unwrap();

    assert!(nodes.values().all(|node| node["loops"] == 0), "no edge is taken: {nodes:?}");

    {
      let held = peers.lock().unwrap();
      let entries = &held.reviews[&item_id];

      assert!(entries.iter().all(|entry| entry["kind"] != "rejection"), "{entries:?}");
      assert!(
        entries
          .iter()
          .any(|entry| entry["kind"] == "ruling" && entry["labels"]["blocked"] == "answer"),
        "{entries:?}"
      );
    }

    for _ in 0..600 {
      if scratch.count(parked, vec![job.into()]).await == 0 {
        break;
      }

      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(scratch.count(parked, vec![job.into()]).await, 0, "the checkout is taken again");
  }
}

// An answer that takes the work as it stands is not sent on: it is the orderer's to take as any ruling is.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_taking_the_work_as_it_stands_is_not_sent_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(192, item(192, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-92", 92, 192, &part_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-92", false, false).await;
  say_blocked(&ground, 92, "A key is missing.").await;
  agency_jobs::job_review::reported(&ground, 92, "Nothing runs without it.", None, true).await;

  let reply = json!({ "questionId": 1, "choice": JOB_REVIEW.take_it });

  assert!(!agency_jobs::job_review::answered_blocked(ground.clone(), None::<Arc<StandIn>>, &reply).await);
  assert_eq!(owed_send(&scratch, 92).await[0], Value::Null, "no send goes out");
}

// A send at any stage that says its work is blocked is asked of the supervisor at once, whoever examines: the work
// stays at its stage with nothing sent back and no edge of the plan taken (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_report_at_any_stage_asks_the_supervisor_and_counts_nothing() {
  for (job, item_id, stage) in [(97, 137, 4), (98, 138, 3)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
    let worker = format!("worker-{job}");

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    running_at(&scratch, &worker, job, item_id, &part_plan(), stage).await;
    checkout_of(&scratch, home.path(), &worker, false, false).await;

    let nodes = stands_nodes(&scratch, job).await;

    say_blocked(&ground, job, "The nodes cannot read pictures.").await;
    agency_jobs::job_review::reported(&ground, job, "The live check cannot pass.", None, true).await;

    asked_as_blocked(
      &scratch,
      &peers,
      job,
      item_id,
      &["cannot read pictures", "The live check cannot pass."],
    )
    .await;
    assert_eq!(stands(&scratch, job).await, json!({ "stage": stage, "waits": null, "step": null }));
    assert_eq!(stands_nodes(&scratch, job).await, nodes, "no edge is taken");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_question_that_cannot_be_put_is_told_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(139, item(139, "leased", json!({ "roomId": -5 })));
    held.failing.insert("/questions".to_owned());
  }

  running_at(&scratch, "worker-99", 99, 139, &part_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-99", false, false).await;
  say_blocked(&ground, 99, "A key is missing.").await;
  agency_jobs::job_review::reported(&ground, 99, "Nothing runs without it.", None, true).await;

  let order = last_order(&peers).expect("the orderer told");

  assert!(order.starts_with("Job#139 review: job 99, "), "{order}");
  assert_eq!(owed_send(&scratch, 99).await[0], Value::Null, "no send goes out");
}
