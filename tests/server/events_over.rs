//! The pipeline's events published over agency's route (docs/api.md, 「Events」): posted one at a time under the
//! control token, in the order they were published, a draining agency's refusal asked again.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use agency_jobs::events::EventsOver;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const TOKEN: &str = "secret";

// An agency that refuses the first `refused` posts as a draining one does, and hands on each it takes with the
// bearer it came under.
async fn agency(refused: u32) -> (String, UnboundedReceiver<(String, Value)>) {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let (taken, events) = unbounded_channel();
  let asked = Arc::new(AtomicU32::new(0));
  let router = Router::new().route(
    "/events",
    post(move |headers: HeaderMap, Json(body): Json<Value>| async move {
      if asked.fetch_add(1, Ordering::SeqCst) < refused {
        let stopping = json!({ "code": "stopping", "error": "agency is stopping" });

        return (StatusCode::SERVICE_UNAVAILABLE, [(header::RETRY_AFTER, "3")], Json(stopping))
          .into_response();
      }

      let bearer = headers[header::AUTHORIZATION].to_str().unwrap().to_owned();

      taken.send((bearer, body.clone())).unwrap();
      (StatusCode::CREATED, Json(body)).into_response()
    }),
  );

  tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
  (base, events)
}

async fn published_in_order(refused: u32) {
  let (base, mut events) = agency(refused).await;
  let over = EventsOver::new(&base, TOKEN, Duration::from_millis(1)).unwrap();
  let published = [("job.created", 1), ("job.changed", 2), ("job.ended", 3)];

  for (kind, id) in published {
    over.publish(kind, json!({ "id": id }));
  }

  for (kind, id) in published {
    let taken = tokio::time::timeout(Duration::from_secs(30), events.recv())
      .await
      .expect("the event was posted within its bound")
      .unwrap();

    assert_eq!(taken, (format!("Bearer {TOKEN}"), json!({ "kind": kind, "data": { "id": id } })));
  }
}

#[tokio::test]
async fn events_are_posted_in_published_order_under_the_control_token_though_a_draining_agency_refuses_them_first()
 {
  for (case, refusals) in [("taken at once", 0), ("refused twice first", 2)] {
    println!("case: {case}");
    published_in_order(refusals).await;
  }
}
