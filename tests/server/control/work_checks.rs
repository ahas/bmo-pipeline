//! The work checks' routes (docs/api.md, 「Work checks」): listed by anyone the front lets in, written only by a
//! platform administrator, each value held to the policy's bounds and each repository to one the store holds.

use reqwest::Method;
use serde_json::{Value, json};

use crate::support::access::{front, ground, send};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

const ADMIN: &str = "1";

async fn stood() -> (Scratch, u16) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (served, stub) = ground(&scratch, home.path()).await;

  stub.admin(1);
  repository(&served.db, "tools", "/tmp/tools", &[]).await;

  let port = front(served).await;

  // Kept for the test's life: the home holds the ground's machine and the relations stand-in.
  std::mem::forget(home);
  std::mem::forget(stub);

  (scratch, port)
}

fn body(name: &str) -> Value {
  json!({
    "name": name,
    "label": "A check",
    "command": "true",
    "words": "It failed: {output}",
    "repositories": [],
    "once": false,
    "enabled": true,
    "timeoutSeconds": 60
  })
}

async fn write(port: u16, method: Method, path: &str, key: Option<&str>, body: Value) -> (u16, Value) {
  send(port, method, path, key, None, body).await
}

#[tokio::test]
async fn an_administrator_adds_rewrites_and_removes_a_check() {
  let (_scratch, port) = stood().await;
  let (status, made) = write(port, Method::POST, "/work-checks", Some(ADMIN), body("mine")).await;

  assert_eq!(status, 201, "{made}");
  assert_eq!(made["name"], "mine");
  assert_eq!(made["timeoutSeconds"], 60);

  let (status, again) = write(port, Method::POST, "/work-checks", Some(ADMIN), body("mine")).await;

  assert_eq!((status, again["code"].as_str()), (409, Some("work-check-exists")));

  let mut change = body("mine");

  change.as_object_mut().unwrap().remove("name");
  change["label"] = json!("Renamed");
  change["repositories"] = json!(["tools", "tools"]);
  change["once"] = json!(true);
  change["enabled"] = json!(false);

  let (status, changed) = write(port, Method::PUT, "/work-checks/mine", Some(ADMIN), change).await;

  assert_eq!(status, 200, "{changed}");
  assert_eq!(changed["label"], "Renamed");
  assert_eq!(changed["repositories"], json!(["tools"]));
  assert_eq!((changed["once"].as_bool(), changed["enabled"].as_bool()), (Some(true), Some(false)));

  let (_, listed) = write(port, Method::GET, "/work-checks", Some(ADMIN), Value::Null).await;

  assert!(
    listed["checks"].as_array().unwrap().iter().any(|check| check["name"] == "mine"),
    "{listed}"
  );

  let (status, _) = write(port, Method::DELETE, "/work-checks/mine", Some(ADMIN), Value::Null).await;

  assert_eq!(status, 204);

  let (status, gone) = write(port, Method::DELETE, "/work-checks/mine", Some(ADMIN), Value::Null).await;

  assert_eq!((status, gone["code"].as_str()), (404, Some("no-work-check")));

  let mut whole = body("mine");

  whole.as_object_mut().unwrap().remove("name");

  let (status, gone) = write(port, Method::PUT, "/work-checks/mine", Some(ADMIN), whole).await;

  assert_eq!((status, gone["code"].as_str()), (404, Some("no-work-check")));
}

#[tokio::test]
async fn a_value_the_policy_bounds_is_refused() {
  let (_scratch, port) = stood().await;
  let long = "x".repeat(policy::work_checks::WORK_CHECKS.label_most + 1);
  let cases = [
    ("name", json!("Bad Name")),
    ("label", json!(long)),
    ("command", json!("  ")),
    ("words", json!("")),
    ("timeoutSeconds", json!(0)),
    ("timeoutSeconds", json!(policy::work_checks::WORK_CHECKS.timeout_most + 1)),
    ("repositories", json!(["nowhere"])),
  ];

  for (field, value) in cases {
    let mut ask = body("good");

    ask[field] = value;

    let (status, answer) = write(port, Method::POST, "/work-checks", Some(ADMIN), ask).await;

    assert_eq!(status, 400, "{field}: {answer}");
  }

  let (_, listed) = write(port, Method::GET, "/work-checks", Some(ADMIN), Value::Null).await;

  assert!(
    listed["checks"].as_array().unwrap().iter().all(|check| check["name"] != "good"),
    "{listed}"
  );
}

#[tokio::test]
async fn only_an_administrator_writes() {
  let (_scratch, port) = stood().await;
  let (_, made) = write(port, Method::POST, "/work-checks", Some(ADMIN), body("kept")).await;

  assert_eq!(made["name"], "kept");

  for key in [Some("2"), None] {
    for (method, path) in [
      (Method::POST, "/work-checks"),
      (Method::PUT, "/work-checks/kept"),
      (Method::DELETE, "/work-checks/kept"),
    ] {
      let (status, answer) = write(port, method, path, key, body("kept")).await;

      assert_eq!((status, answer["code"].as_str()), (403, Some("forbidden")), "{key:?} {path}");
    }
  }

  let (status, listed) = write(port, Method::GET, "/work-checks", Some("2"), Value::Null).await;

  assert_eq!(status, 200);
  assert!(listed["checks"].as_array().unwrap().iter().any(|check| check["name"] == "kept"));
}
