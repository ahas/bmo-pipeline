//! A stand-in for the tool host a worker session's tool calls reach: it issues a session for each record, answers a
//! call of the tool `broken` as a result that says it failed, a call of `refused` as refused and any other as a text
//! result, and keeps what it was asked.

use std::sync::{Arc, Mutex};

pub use agency_testing::tool_host::Kept;
use axum::http::StatusCode;
use serde_json::{Value, json};

/// The variables that point a ground at the host standing on `socket`.
pub fn vars(socket: &std::path::Path) -> [(&'static str, String); 2] {
  [
    ("BMO_MCP_HOST_SOCKET", socket.to_string_lossy().into_owned()),
    ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer".to_owned()),
  ]
}

/// The host standing on `socket`, which a test reads what it was asked from.
pub fn stand(socket: &std::path::Path) -> Arc<Mutex<Kept>> {
  agency_testing::tool_host::stand(socket, |ask| match ask["name"].as_str() {
    Some("refused") => Err(json!({ "error": "this session may not call it", "code": "forbidden" })),
    Some("broken") => Ok(json!({ "content": [{ "type": "text", "text": "disk full" }], "isError": true })),
    _ => Ok(json!({ "content": [{ "type": "text", "text": "formatted 3 files" }], "isError": false })),
  })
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
