//! An overrun closed (agency's `docs/api.md`, 「A supervisor closes an overrun」): by one the warning was told to
//! or the platform's, on a finding that says something, once, and a fix filed for the same kind and repository
//! not filed again.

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

// The job service and the receiver in one: items 9101 and 9102 stand open, 9103 is done and 9104 dropped, and
// room -7 is answered by `voice`.
async fn services() -> String {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let items = get(|Route(id): Route<i64>| async move {
    let state = match id {
      9101 | 9102 => "open",
      9103 => "done",
      9104 => "dropped",
      _ => return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": "no such item" }))),
    };

    (StatusCode::OK, axum::Json(json!({ "id": id, "state": state })))
  });
  let voice = get(|| async { axum::Json(json!({ "voice": "voice" })) });
  let app = Router::new().route("/items/{id}", items).route("/rooms/{room}/answerers", voice);

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  address
}

// An open overrun of a test command on `web`, told to each of `told`.
async fn overrun(scratch: &Scratch, id: i64, told: &[(&str, Option<i64>)]) {
  scratch
    .run(
      r#"INSERT INTO "job_overruns" ("id", "job_id", "item_id", "repository", "kinds", "opened_at", "told_at")
         OVERRIDING SYSTEM VALUE VALUES ($1, $1, 1, 'web', $2, 0, 0)"#,
      vec![
        id.into(),
        r#"[{"kind":"test","limitMinutes":15,"takenMinutes":20}]"#.into(),
      ],
    )
    .await;

  for (name, room) in told {
    scratch
      .run(
        r#"INSERT INTO "job_overrun_recipients" ("overrun_id", "supervisor", "room_id") VALUES ($1, $2, $3)"#,
        vec![id.into(), (*name).into(), (*room).into()],
      )
      .await;
  }
}

fn finding(agent: &str, id: i64, done: &str) -> Value {
  json!({ "agentName": agent, "overrunId": id, "found": "f", "cause": "c", "done": done, "evidence": "e" })
}

fn filed(agent: &str, id: i64, item: i64) -> Value {
  let mut ask = finding(agent, id, "filed");

  ask["fixItem"] = json!(item);
  ask
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overrun_is_closed_once_by_one_it_reached_on_a_finding_that_says_something() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let address = services().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let port = front(ground).await;
  let post = async |body: Value| call(port, reqwest::Method::POST, "/overrun-closings", Some(body)).await;

  for name in ["lead", "other", "voice"] {
    supervisor(scratch.db(), name, &[("owner_account", 5_i64.into())]).await;
  }

  supervisor(scratch.db(), "platform", &[("owner_account", None::<i64>.into())]).await;
  supervisor(scratch.db(), "of-another-room", &[("bound_room_id", (-8_i64).into())]).await;

  for id in [1, 2, 3, 4] {
    overrun(&scratch, id, &[("lead", Some(ROOM)), ("of-another-room", Some(ROOM))]).await;
  }

  overrun(&scratch, 5, &[("", Some(ROOM))]).await;

  for field in ["found", "cause", "evidence"] {
    let mut ask = finding("lead", 1, "left");

    ask[field] = json!("  ");
    assert_eq!(post(ask).await.0, 400, "{field}");
  }

  assert_eq!(post(finding("lead", 1, "ignored")).await.0, 400);
  assert_eq!(post(finding("lead", 1, "filed")).await.0, 400, "filed names its item");
  assert_eq!(post(filed("lead", 1, 9103)).await.0, 400, "a done item");
  assert_eq!(post(filed("lead", 1, 9104)).await.0, 400, "a dropped item");
  assert_eq!(post(filed("lead", 1, 9999)).await.0, 400, "no item");
  assert_eq!(post(finding("lead", 99, "left")).await.0, 404);

  for stranger in ["other", "nobody", "of-another-room"] {
    let (status, said) = post(finding(stranger, 1, "left")).await;

    assert_eq!((status, &said["code"]), (403, &json!("forbidden")), "{stranger}");
  }

  let (status, closed) = post(filed("lead", 1, 9101)).await;

  assert_eq!((status, &closed["fixItem"]), (200, &json!(9101)), "{closed}");

  let (status, said) = post(finding("lead", 1, "left")).await;

  assert_eq!((status, &said["code"]), (409, &json!("conflict")));

  let (status, said) = post(filed("lead", 2, 9102)).await;

  assert_eq!((status, &said["code"]), (409, &json!("fix-already-filed")), "{said}");
  assert!(said["error"].as_str().unwrap().contains("#9101"), "{said}");
  assert_eq!(post(filed("lead", 2, 9101)).await.0, 200, "the item that stands for it");

  let mut apart = filed("platform", 3, 9102);

  apart["separate"] = json!(true);
  assert_eq!(post(apart).await.0, 200, "another cause");
  assert_eq!(post(finding("platform", 4, "left")).await.0, 200);
  assert_eq!(post(finding("lead", 5, "left")).await.0, 403);
  assert_eq!(post(finding("voice", 5, "left")).await.0, 200, "the room's voice was told");
}
