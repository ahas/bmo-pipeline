//! A supervisor of one room on the job routes (agency's `docs/supervisors.md`, 「A supervisor of one room」): an
//! item of another room, of none or unreadable is refused it before anything is changed, and one of its room is not.

use axum::Router;
use axum::extract::Path as Route;
use axum::http::StatusCode;
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::net::TcpListener;

use crate::support::access::{call, front};
use crate::support::grounds::seeded_with;
use crate::support::rows::supervisor;
use crate::support::scratch::Scratch;

const ROOM: i64 = -7;

// Item 1 stands in the room through its scope's binding, 2 in another room, 3 in none, and 4 in the room but takes
// its plan from 2; the service holds no other.
async fn job_service() -> String {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let held = get(|Route(id): Route<i64>| async move {
    let item = match id {
      1 => json!({ "id": 1, "scope": "project:3", "roomId": ROOM }),
      2 => json!({ "id": 2, "scope": "-8" }),
      3 => json!({ "id": 3 }),
      4 => json!({ "id": 4, "roomId": ROOM, "labels": { "plan-from": "2" } }),
      _ => return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": "no such item" }))),
    };

    (StatusCode::OK, axum::Json(item))
  });
  let app = Router::new().route("/items/{id}", held);

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  address
}

// Every route that works an item, asked by `agent` for `item`, whose job bears the item's number.
fn asks(agent: &str, item: i64) -> [(&'static str, Value); 8] {
  let launch = json!({ "assignmentId": 999, "itemId": item, "leaseId": 1, "holderName": agent,
                       "item": { "title": "t" } });

  [
    ("/item-rewrites", json!({ "agentName": agent, "itemId": item, "goal": "g" })),
    ("/job-stops", json!({ "agentName": agent, "itemId": item, "reason": "r" })),
    ("/job-stops", json!({ "agentName": agent, "jobId": item, "reason": "r" })),
    ("/job-moves", json!({ "agentName": agent, "jobId": item, "model": "m" })),
    ("/job-reviews", json!({ "agentName": agent, "jobId": item, "action": "pass" })),
    ("/assignments", json!({ "itemId": item, "holderName": agent, "item": { "title": "t" } })),
    ("/jobs", launch),
    (
      "/item-filings",
      json!({ "agentName": agent, "room": ROOM, "title": "t", "goal": "g", "queueName": "todo",
              "labels": { "plan-from": item.to_string() } }),
    ),
  ]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_supervisor_of_one_room_works_the_items_of_its_room_alone() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), job_service().await),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let port = front(ground).await;

  supervisor(scratch.db(), "of-the-room", &[("bound_room_id", ROOM.into())]).await;
  supervisor(scratch.db(), "of-any-room", &[]).await;

  for item in [1, 2, 3, 5] {
    scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
             "run_name", "state", "started_at", "prompt")
           VALUES ($1, $1, 0, 'harness', $1, 'worker-a', NULL, 'running', 0, 'work')"#,
        vec![i64::from(item).into()],
      )
      .await;
  }

  let post = async |path: &str, body: Value| call(port, reqwest::Method::POST, path, Some(body)).await;
  let refused = |answer: &(u16, Value)| answer.0 == 403 && answer.1["code"] == "forbidden";

  for item in [2, 3, 5] {
    for (path, body) in asks("of-the-room", item) {
      let answer = post(path, body.clone()).await;

      assert!(refused(&answer), "{path} {body}: {answer:?}");
    }
  }

  // Item 4 is of the room, and the plan its launch would take is not.
  let (path, body) = asks("of-the-room", 4)[6].clone();
  let answer = post(path, body).await;

  assert!(refused(&answer), "a launch carrying another room's plan: {answer:?}");

  let running = scratch.count(r#"SELECT COUNT(*) FROM "jobs" WHERE "state" = 'running'"#, vec![]).await;

  assert_eq!(running, 4, "a refused ask changes nothing");

  for (path, body) in asks("of-the-room", 1).into_iter().chain(asks("of-any-room", 2)) {
    let answer = post(path, body.clone()).await;

    assert!(!refused(&answer), "{path} {body}: {answer:?}");
  }

  for room in [json!(-8), Value::Null] {
    let answer = post(
      "/item-filings",
      json!({ "agentName": "of-the-room", "room": room, "title": "t", "goal": "g", "queueName": "todo" }),
    )
    .await;

    assert!(refused(&answer), "a filing from {room}: {answer:?}");
  }

  let answer = post(
    "/item-rewrites",
    json!({ "agentName": "of-the-room", "itemId": 1, "room": -8, "goal": "g" }),
  );

  assert!(refused(&answer.await), "words of another room");
}
