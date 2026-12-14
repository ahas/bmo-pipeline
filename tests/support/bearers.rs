//! A callee that writes down the bearer of every request it takes and answers a success only to a bearer it
//! accepts, refusing any other with the status it was given: the stand-in of a unit still on its old release (which
//! accepts the old token alone), of one on a release that takes keys, and of one that takes neither.

use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// The key a test's data root holds, and the old token a test's deployment names.
pub const KEY: &str = "key-of-agency-9f3a";
pub const OLD: &str = "old-token-of-agency-4c71";

/// One request as the callee took it.
#[derive(Clone, Debug)]
pub struct Heard {
  pub bearer: Option<String>,
  pub method: String,
  pub path: String,
  pub body: Value,
}

struct Held {
  heard: Mutex<Vec<Heard>>,
  accepted: Vec<String>,
  refusal: StatusCode,
}

/// A callee standing on a free port.
pub struct Callee {
  pub address: String,
  held: Arc<Held>,
}

impl Callee {
  /// A callee that accepts the bearers `accepted` and refuses every other, or none at all, with `refusal`.
  pub async fn accepting(accepted: &[&str], refusal: u16) -> Self {
    let held = Arc::new(Held {
      heard: Mutex::default(),
      accepted: accepted.iter().map(|token| (*token).to_owned()).collect(),
      refusal: StatusCode::from_u16(refusal).unwrap(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().fallback(take).with_state(held.clone());

    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    Self { address, held }
  }

  /// A callee on a release that takes only the old token.
  pub async fn old(refusal: u16) -> Self {
    Self::accepting(&[OLD], refusal).await
  }

  /// A callee on a release that takes keys.
  pub async fn new() -> Self {
    Self::accepting(&[KEY], 401).await
  }

  /// Every request taken so far, in order, each as the bearer it carried.
  pub fn bearers(&self) -> Vec<Option<String>> {
    self.held.heard.lock().unwrap().iter().map(|heard| heard.bearer.clone()).collect()
  }

  /// Every request taken so far, in order.
  pub fn heard(&self) -> Vec<Heard> {
    self.held.heard.lock().unwrap().clone()
  }
}

/// The bearers of a run of requests that carried `tokens`, in order.
pub fn carrying(tokens: &[&str]) -> Vec<Option<String>> {
  tokens.iter().map(|token| Some((*token).to_owned())).collect()
}

// What a callee answers a request it accepts: the members the unit's routes answer, whichever route it is.
fn accepted() -> Value {
  json!({
    "ok": true, "id": 1, "room": 5, "state": "open", "queueName": "todo", "items": [], "more": false,
    "path": "/handoffs/agent.md", "bytes": 3, "changed": [], "refused": []
  })
}

async fn take(
  State(held): State<Arc<Held>>,
  method: Method,
  uri: Uri,
  headers: HeaderMap,
  body: Bytes,
) -> Response {
  let bearer = headers
    .get("authorization")
    .and_then(|value| value.to_str().ok())
    .and_then(|value| value.strip_prefix("Bearer "))
    .map(str::to_owned);

  held.heard.lock().unwrap().push(Heard {
    bearer: bearer.clone(),
    method: method.to_string(),
    path: uri.path().to_owned(),
    body: serde_json::from_slice(&body).unwrap_or(Value::Null),
  });

  match bearer {
    Some(bearer) if held.accepted.contains(&bearer) => Json(accepted()).into_response(),
    _ => (held.refusal, Json(json!({ "code": "unauthorized", "error": "refused" }))).into_response(),
  }
}

/// A data root holding the key at `env/identity/agency.token`, as the testbed's identity step makes it.
pub fn data_root_with_key() -> tempfile::TempDir {
  let root = tempfile::tempdir().unwrap();

  put_key(root.path(), KEY);

  root
}

/// The key `key` written at `env/identity/agency.token` under `root`.
pub fn put_key(root: &Path, key: &str) {
  std::fs::create_dir_all(root.join("env/identity")).unwrap();
  std::fs::write(root.join("env/identity/agency.token"), format!("{key}\n")).unwrap();
}
