//! A stand-in for the tool host a worker session's tool calls reach: it issues a session for each record, answers a
//! call of the tool `broken` as a result that says it failed, a call of `refused` as refused and any other as a text
//! result, and keeps what it was asked.

use std::sync::{Arc, Mutex};

use axum::extract::Path;
use axum::http::StatusCode;
use serde_json::{Value, json};

/// What the host was asked, oldest first.
#[derive(Default)]
pub struct Kept {
  pub issued: Vec<Value>,
  pub called: Vec<Value>,
  pub revoked: Vec<String>,
}

/// The variables that point a ground at the host standing on `socket`.
pub fn vars(socket: &std::path::Path) -> [(&'static str, String); 2] {
  [
    ("BMO_MCP_HOST_SOCKET", socket.to_string_lossy().into_owned()),
    ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer".to_owned()),
  ]
}

/// The host standing on `socket`, which a test reads what it was asked from.
pub fn stand(socket: &std::path::Path) -> Arc<Mutex<Kept>> {
  let kept = Arc::new(Mutex::new(Kept::default()));
  let listener = tokio::net::UnixListener::bind(socket).unwrap();
  let (issuing, calling, revoking) = (kept.clone(), kept.clone(), kept.clone());
  let app = axum::Router::new()
    .route(
      "/tool-sessions",
      axum::routing::post(move |axum::Json(mut record): axum::Json<Value>| {
        let issuing = issuing.clone();

        async move {
          issuing.lock().unwrap().issued.push(record.clone());
          record["token"] = json!("run-token");
          record["createdAt"] = json!(1);
          record["expiresAt"] = Value::Null;

          (StatusCode::CREATED, axum::Json(record))
        }
      }),
    )
    .route(
      "/tool-calls",
      axum::routing::post(move |axum::Json(ask): axum::Json<Value>| {
        let calling = calling.clone();

        async move {
          calling.lock().unwrap().called.push(ask.clone());

          let result = match ask["name"].as_str() {
            Some("refused") => {
              return (
                StatusCode::FORBIDDEN,
                axum::Json(json!({ "error": "this session may not call it", "code": "forbidden" })),
              );
            }
            Some("broken") => {
              json!({ "content": [{ "type": "text", "text": "disk full" }], "isError": true })
            }
            _ => json!({ "content": [{ "type": "text", "text": "formatted 3 files" }], "isError": false }),
          };

          (
            StatusCode::OK,
            axum::Json(json!({
              "namespace": ask["namespace"],
              "name": ask["name"],
              "result": result,
              "spentMs": 3,
            })),
          )
        }
      }),
    )
    .route(
      "/tool-sessions/{token}",
      axum::routing::delete(move |Path(token): Path<String>| {
        let revoking = revoking.clone();

        async move {
          revoking.lock().unwrap().revoked.push(token);

          StatusCode::NO_CONTENT
        }
      }),
    );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  kept
}

/// A host on `socket` that keeps nothing: one token issued to every record and every token taken back, which a
/// run's program waits for.
pub fn issuing(socket: &std::path::Path) {
  let listener = tokio::net::UnixListener::bind(socket).unwrap();
  let app = axum::Router::new()
    .route(
      "/tool-sessions",
      axum::routing::post(|| async { (StatusCode::CREATED, axum::Json(json!({ "token": "job-token" }))) }),
    )
    .fallback(|| async { StatusCode::NO_CONTENT });

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}
