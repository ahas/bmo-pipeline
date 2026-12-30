//! Another item's finished investigation taken as a new item's plan: which
//! label counts, when no plan can be made, and a launch that starts at the implementation with the report.

use std::sync::Arc;

use agency_jobs::given_plan::{Unplanned, implementation_stage, plan, pointed};
use agency_jobs::watches::queue_idle::open_of;
use agency_server::control::{Front, router};
use agency_server::now_ms;
use agency_server::queue::orderer::JobService;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::job_reviews::ground_on_peers;
use crate::support::access::{call, front};
use crate::support::grounds::seeded_with;
use crate::support::peers::item;
use crate::support::rows::{holders, repository, seats_of_no_owner, stage_roles};
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";
const HOLDER: &str = "planning-supervisor";
const REPORT: &str = "The guard reads the old field. Step 3 mends it.";

fn labelled(labels: Value) -> Value {
  json!({ "id": 1, "title": "A change", "queueName": "todo", "labels": labels })
}

#[test]
fn the_label_counts_where_it_names_an_item_none_of_whose_commits_closed() {
  assert_eq!(pointed(&labelled(json!({ "plan-from": "52" }))), Some(52));
  assert_eq!(pointed(&labelled(json!({ "plan-from": " #52 " }))), Some(52));

  for labels in [json!({}), json!({ "plan-from": "soon" }), json!({ "plan-from": "0" })] {
    assert_eq!(pointed(&labelled(labels.clone())), None, "{labels}");
  }

  let mut closed = labelled(json!({ "plan-from": "52" }));

  closed["closeRecord"] = json!([{ "commit": "abc", "repository": "helper" }]);
  assert_eq!(pointed(&closed), None);
}

#[test]
fn the_queue_offers_an_item_with_a_given_plan_to_the_coder() {
  let open = open_of(&labelled(json!({ "plan-from": "52", "agent": "first" })), false).unwrap();

  assert_eq!((open.role.as_deref(), open.agent.as_deref()), (Some("coder"), Some("first")));

  let mut closed = labelled(json!({ "plan-from": "52" }));

  closed["closeRecord"] = json!([{ "commit": "abc", "repository": "helper" }]);
  assert_eq!(open_of(&closed, false).unwrap().role.as_deref(), Some("scout"));
}

// A job of item `of`, in `state`, holding `finding`.
async fn investigated(scratch: &Scratch, id: i64, of: i64, state: &str, finding: Option<&str>) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_finding")
         VALUES ($1, $2, 0, 'harness', $1, 'helper', $3, $4, 'work', $5)"#,
      vec![id.into(), of.into(), state.into(), now_ms().into(), finding.map(str::to_owned).into()],
    )
    .await;
}

#[tokio::test]
async fn a_plan_is_the_finished_investigation_of_the_same_account_s_item_and_is_refused_otherwise() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let service = JobService::of(ground.vars()).unwrap();
  let pipeline = agency_jobs::pipeline_graph::default();
  let new = labelled(json!({ "plan-from": "52", "account": "7" }));

  assert_eq!(implementation_stage(&pipeline), Some(2));

  peers
    .lock()
    .unwrap()
    .items
    .insert(52, item(52, "open", json!({ "labels": { "account": "7" } })));
  peers
    .lock()
    .unwrap()
    .items
    .insert(53, item(53, "open", json!({ "labels": { "account": "8" } })));
  investigated(&scratch, 3, 53, "ended", Some(REPORT)).await;

  let refused = async |from: i64| match plan(&ground.db, Some(&service), &new, from, &pipeline).await {
    Err(Unplanned::NoPlan(why)) => why,
    other => panic!("item {from}: {other:?}"),
  };

  assert!(refused(51).await.contains("does not exist"));
  assert!(refused(52).await.contains("no finished investigation"));
  assert!(refused(53).await.contains("another account's"));

  investigated(&scratch, 4, 52, "running", None).await;
  assert!(refused(52).await.contains("still under way"));

  // The report stands for the plan from the moment it is kept, whether or not its job has ended.
  scratch
    .run(r#"UPDATE "jobs" SET "review_finding" = $1 WHERE "id" = 4"#, vec![REPORT.into()])
    .await;

  let said = plan(&ground.db, Some(&service), &new, 52, &pipeline).await.unwrap();

  assert!(said.contains(REPORT) && said.contains("job 4"), "{said}");

  // The same source gives no plan to a line with no implementation right after its investigation.
  let mut other = (*pipeline).clone();

  other.node[1].key = "drafting".to_owned();
  assert_eq!(implementation_stage(&other), None);

  match plan(&ground.db, Some(&service), &new, 52, &other).await {
    Err(Unplanned::NoPlan(why)) => assert!(why.contains("no implementation"), "{why}"),
    other => panic!("{other:?}"),
  }
}

fn new_item(extra: Value) -> Value {
  let mut held = item(51, "open", json!({ "goal": "Mend the guard.", "labels": { "plan-from": "52" } }));

  held.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
  held
}

// A launch of item 51 as the queue's take makes it, its item carrying `labels` alone while the job service holds
// `held`: the answer, and the job's finding and seats taken once its launch has ended it.
async fn launched(
  scratch: &Scratch,
  labels: Value,
  held: Value,
  finding: Option<&str>,
) -> (u16, Value, Value, Option<String>) {
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  {
    let mut stands = peers.lock().unwrap();

    stands.leases.insert(1);
    stands.items.insert(51, held);
    stands.items.insert(52, item(52, "open", json!({})));
    stands.items.insert(60, item(60, "leased", json!({})));
  }

  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  stage_roles(scratch.db()).await;

  let road = ("deepseek", "deepseek-flash");

  for role in ["scout", "coder", "verifier"] {
    seats_of_no_owner(scratch.db(), role, &[road, road]).await;
  }

  holders(scratch.db(), &[HOLDER]).await;
  investigated(scratch, 5, 52, "ended", finding).await;

  let handed = json!({ "title": "item 51", "goal": "Mend the guard.", "labels": labels });
  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 51, "holderName": HOLDER, "assigneeName": "helper", "item": handed })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, job) = call(
    port,
    reqwest::Method::POST,
    "/jobs",
    Some(json!({
      "assignmentId": assignment["id"], "itemId": 51, "leaseId": 1, "holderName": HOLDER, "item": handed,
    })),
  )
  .await;

  if status != 201 {
    let held = call(port, reqwest::Method::GET, &format!("/assignments/{}", assignment["id"]), None)
      .await
      .1;

    assert_eq!(held["state"], "held", "{held}");

    return (status, job, Value::Null, None);
  }

  let id = job["id"].as_i64().unwrap();

  // The launch ends the job itself where no session can carry it; it is waited out, so nothing of it still holds the
  // store when the test's database is dropped.
  for _ in 0..100 {
    if scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "state" IN ('stopped', 'ended')"#,
        vec![id.into()],
      )
      .await
      == 1
    {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
  }

  let row = store::one(
    scratch.db(),
    r#"SELECT "stage_taken", "review_finding" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let taken = serde_json::from_str(&row.try_get::<String>("", "stage_taken").unwrap()).unwrap();

  (status, job, taken, row.try_get("", "review_finding").unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_given_plan_takes_the_coder_s_seat_is_passed_over_after_a_closed_commit_and_refuses_where_it_cannot_be_made()
 {
  // The queue names the seat it chose in the `agent` label.
  let chosen = json!({ "plan-from": "52", "agent": "coder-02" });
  let held = new_item(json!({ "found": "Step 3 is this item's." }));
  let closed = new_item(json!({ "closeRecord": [{ "commit": "abc", "repository": "helper" }] }));
  let unchosen = json!({ "plan-from": "52" });

  let scratch = Scratch::new().await;
  let (status, job, taken, finding) = launched(&scratch, chosen, held, Some(REPORT)).await;

  assert_eq!(status, 201, "a given plan: {job}");
  assert_eq!(job["roleName"], "coder", "a given plan: {job}");
  assert_eq!(taken["2"]["role"], "coder", "a given plan: {taken}");
  assert_eq!(taken["2"]["agent"], "coder-02", "a given plan: {taken}");
  assert!(taken.get("1").is_none(), "a given plan: {taken}");

  let finding = finding.unwrap();

  assert!(
    finding.contains(REPORT) && finding.contains("Step 3 is this item's."),
    "a given plan: {finding}"
  );

  let scratch = Scratch::new().await;
  let (status, job, taken, finding) = launched(&scratch, unchosen.clone(), closed, Some(REPORT)).await;

  assert_eq!(status, 201, "a closed commit: {job}");
  assert_eq!(job["roleName"], "scout", "a closed commit: {job}");
  assert_eq!(taken["1"]["role"], "scout", "a closed commit: {taken}");
  assert_eq!(finding, None, "a closed commit");

  let scratch = Scratch::new().await;
  let (status, refused, ..) = launched(&scratch, unchosen.clone(), new_item(json!({})), None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("no-plan")), "no plan to make: {refused}");
  assert_eq!(
    scratch.count(r#"SELECT COUNT(*) FROM "jobs" WHERE "item_id" = 51"#, vec![]).await,
    0,
    "no plan to make"
  );

  // An earlier job at work changes a file the plan's investigation named.
  let scratch = Scratch::new().await;

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt")
         VALUES (9, 60, 9, 'harness', 9, 'elsewhere', 'running', 0, 'work')"#,
      vec![],
    )
    .await;

  for (item, begun) in [(52, "null"), (60, "1")] {
    let kept = format!(
      r#"{{"files":[{{"repository":"helper","path":"src/a.rs"}}],"saidAt":{},"begunAt":{begun}}}"#,
      agency_server::now_ms()
    );

    agency_server::queue::settings::set(scratch.db(), &format!("item_changes:{item}"), &kept)
      .await
      .unwrap();
  }

  let (status, refused, ..) = launched(&scratch, unchosen, new_item(json!({})), Some(REPORT)).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("same-files")), "{refused}");
}

// A job that holds a plan as it opens starts at the implementation, is told the plan and no investigation, and hands
// the same plan to the verification.
#[tokio::test(flavor = "multi_thread")]
async fn a_given_plan_opens_the_implementation_and_reaches_the_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(120, item(120, "leased", json!({ "goal": "Mend the guard." })));
  repository(scratch.db(), "worker-g", "/checkouts/worker-g", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "review_finding")
         VALUES (71, 120, 0, 'harness', 71, 'worker-g', 'starting', $1, '# Mend the guard', 'worker-01', $2)"#,
      vec![now_ms().into(), REPORT.into()],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 71).await.unwrap();
  let words = &policy::job_review::JOB_REVIEW;

  assert!(opening.contains(REPORT), "{opening}");
  assert!(!opening.contains(words.first_stage.trim()), "{opening}");

  let row = store::one(scratch.db(), r#"SELECT "review_stage" FROM "jobs" WHERE "id" = 71"#, vec![])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(2));

  let opened = peers.lock().unwrap().reviews[&120].clone();
  let head = words.opened_on_plan.split('{').next().unwrap();

  assert!(opened[0]["body"].as_str().unwrap().starts_with(head), "{opened:?}");

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 71"#, vec![]).await;
  agency_jobs::job_review::say_done(&ground, 71, None, vec![], vec![], vec![], None, None, None)
    .await
    .unwrap();
  agency_jobs::job_review::reported(&ground, 71, "Implemented step 3.", None, true).await;

  let handed = store::one(
    scratch.db(),
    r#"SELECT "review_stage", "owed_words" FROM "jobs" WHERE "id" = 71"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(handed.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(3));

  let handed = handed.try_get::<Option<String>>("", "owed_words").unwrap().unwrap();

  assert!(handed.contains(REPORT), "{handed}");
}
