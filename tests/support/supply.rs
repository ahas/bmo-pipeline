//! What the supply tests stand on: a person, a supply hook's consumer of the test's own, the account service's chain and
//! a front over a ground.

use agency_server::control::{Front, router};
use agency_server::hooks::{Remote, register_remote};
use agency_server::places::Ground;
use agency_server::supply::hook::SupplyHook;
use axum::Json;
use axum::extract::{Path as Route, Query};
use axum::http::StatusCode;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// The person the runs are for.
pub const PERSON: i64 = 7;
/// The token the front is called under.
pub const TOKEN: &str = "secret";

/// A server a test stands on the loopback, taken down as the test ends.
pub struct Serving {
  pub port: u16,
  stop: Option<oneshot::Sender<()>>,
  served: Option<JoinHandle<()>>,
}

impl Serving {
  async fn stand(app: axum::Router) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = oneshot::channel::<()>();
    let served = tokio::spawn(async move {
      let _ = axum::serve(listener, app)
        .with_graceful_shutdown(async {
          let _ = stopped.await;
        })
        .await;
    });

    Self {
      port,
      stop: Some(stop),
      served: Some(served),
    }
  }

  /// Taken down: told to stop, and cut where its connections outlast a bounded wait.
  pub async fn down(mut self) {
    if let Some(stop) = self.stop.take() {
      let _ = stop.send(());
    }

    if let Some(served) = self.served.take() {
      let cut = served.abort_handle();

      if tokio::time::timeout(Duration::from_secs(5), served).await.is_err() {
        cut.abort();
      }
    }
  }
}

impl Drop for Serving {
  fn drop(&mut self) {
    if let Some(served) = self.served.take() {
      served.abort();
    }
  }
}

/// The agency front over a ground, on a port of its own.
pub async fn front(ground: Arc<Ground>) -> Serving {
  Serving::stand(router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()))).await
}

/// A call of the deployment's own to the front: its status and what it answered.
pub async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut asked = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    asked = asked.json(&body);
  }

  let answer = asked.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

type Script = HashMap<String, (StatusCode, Value)>;

/// A supply consumer on the loopback: it answers each ask posted to it as the test scripted `<op>:<source>`, else
/// `<op>`, else 500.
pub struct Consumer {
  pub url: String,
  script: Arc<Mutex<Script>>,
  serving: Serving,
}

impl Consumer {
  pub async fn stand() -> Self {
    let script: Arc<Mutex<Script>> = Arc::default();
    let scripted = script.clone();
    let app = axum::Router::new().fallback(move |Json(body): Json<Value>| async move {
      let op = body["ask"]["op"].as_str().unwrap_or_default().to_owned();
      let source = body["ask"]["source"].as_str().unwrap_or_default().to_owned();
      let script = scripted.lock().unwrap();
      let (status, answer) = script
        .get(&format!("{op}:{source}"))
        .or_else(|| script.get(&op))
        .cloned()
        .unwrap_or((StatusCode::INTERNAL_SERVER_ERROR, json!({})));

      (status, Json(answer))
    });
    let serving = Serving::stand(app).await;

    Self {
      url: format!("http://127.0.0.1:{}/supply", serving.port),
      script,
      serving,
    }
  }

  /// What an ask is answered from now: `answer` under 200.
  pub fn answers(&self, asked: &str, answer: Value) {
    self.replies(asked, StatusCode::OK, json!({ "answer": answer }));
  }

  /// What an ask is answered from now, its status and its whole body as given.
  pub fn replies(&self, asked: &str, status: StatusCode, body: Value) {
    self.script.lock().unwrap().insert(asked.to_owned(), (status, body));
  }

  /// Registered at the supply point of a ground, under no token.
  pub fn register(&self, ground: &Ground) {
    register_remote::<SupplyHook>(
      &ground.hooks,
      Remote {
        url: self.url.clone(),
        token: None,
      },
    )
    .expect("nothing in the test's process answers the supply point");
  }

  pub async fn down(self) {
    self.serving.down().await;
  }
}

// The chain as the stand-in answers it for the person: the account service's `supply.organisation`, open for them,
// whose path names their units.
pub fn resolved(key: &str) -> Value {
  let path = json!(["platform", "unit:3", "unit:4", format!("person:{PERSON}")]);

  // The provider families the walk asks stay on: this stand-in's word is about the order's settings.
  if key.starts_with("provider.") {
    return json!({ "value": true, "layers": [{ "link": "platform", "value": true }], "path": path });
  }

  assert_eq!(key, "supply.organisation", "agency reads no other supply setting");

  json!({
    "value": true,
    "layers": [{ "link": "platform", "value": true, "rule": "unit:3" }],
    "path": path,
  })
}

pub async fn account_service() -> (String, tokio::task::JoinHandle<()>) {
  account_service_with(resolved).await
}

// The same, the chain answering each setting as `resolved` says.
pub async fn account_service_with(resolved: fn(&str) -> Value) -> (String, tokio::task::JoinHandle<()>) {
  let app = axum::Router::new()
    .route(
      "/chain/kinds/{key}",
      axum::routing::put(|axum::Json(body): axum::Json<Value>| async move { axum::Json(body) }),
    )
    .route(
      "/chain/kinds/{key}/resolve",
      axum::routing::get(
        move |Route(key): Route<String>, Query(asked): Query<HashMap<String, String>>| async move {
          assert_eq!(asked.get("person"), Some(&PERSON.to_string()));

          axum::Json(resolved(&key))
        },
      ),
    );
  let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let serving = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (address, serving)
}
