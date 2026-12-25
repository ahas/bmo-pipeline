//! An account service whose attachments name one service as filling a slot, as a data root's `env/web.env` names it.

use std::path::Path;

use serde_json::json;

/// The data root names a stand-in account service listing `address` as what fills `slot`, and holds agency's key.
pub fn filled(data_root: &Path, slot: &str, address: &str) {
  let attachments = json!({ "attachments": [{
    "service": "filler", "address": address, "name": {}, "icon": "", "fills": [{ "slot": slot }],
  }] });
  let app = axum::Router::new()
    .route("/attachments", axum::routing::get(move || async move { axum::Json(attachments) }));
  let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
  let web = format!("http://{}", listener.local_addr().unwrap());

  listener.set_nonblocking(true).unwrap();
  let listener = tokio::net::TcpListener::from_std(listener).unwrap();

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  std::fs::create_dir_all(data_root.join("env/identity")).unwrap();
  std::fs::write(data_root.join("env/web.env"), format!("WEB_ADDRESS={web}\nWEB_TOKEN=token\n")).unwrap();
  std::fs::write(data_root.join("env/identity/agency.token"), "agency-key\n").unwrap();
}
