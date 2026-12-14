//! A stopped job resumed (docs/api.md, 「assignments and jobs」; docs/job-review.md, 「A stopped job resumed」): a
//! launch with `resume` is refused on a turn holding another person's message, read from the turn the call
//! came from before anything is written, takes up the item's job that stopped past its first stage or is past its
//! verification without its close, and runs on the seat the item's labels name for that stage, the job naming the
//! one it resumed.

use std::sync::Arc;

use agency_server::control::{Front, router};
use agency_server::now_ms;
use agency_server::turn_marks;
use agency_server::turn_marks::Mark;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::grounds::seeded_with;
use crate::support::rows::{holders, repository, seats_of_no_owner, stage_roles};
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";
// Each test names a holder of its own, since a turn mark stands for the whole process.
const REFUSED: &str = "refused-supervisor";
const RESUMING: &str = "resuming-supervisor";
const UNCLOSED: &str = "unclosed-supervisor";
const CLOSING: &str = "closing-supervisor";

async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

fn item() -> Value {
  json!({ "title": "item 51", "goal": "Carry on.", "labels": {} })
}

fn owner(holder: &str) {
  turn_marks::carrying(
    holder,
    "run-1",
    Mark {
      chat_id: -5,
      privileged: true,
      answers: Vec::new(),
    },
  );
}

// A job of item 51 that ended as `state` says, standing at `stage` of a plan of three; no stage is past the last.
async fn ended_at(
  scratch: &Scratch,
  holder: &str,
  id: i64,
  state: &str,
  outcome: Option<&str>,
  stage: Option<i64>,
) {
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "outcome", "started_at", "prompt", "role", "review_stage", "review_stages")
         VALUES ($1, 51, 1, $2, $1, 'helper', $3, $4, $5, 'work', 'coder', $6, $7)"#,
      vec![
        id.into(),
        holder.to_owned().into(),
        state.into(),
        outcome.map(str::to_owned).into(),
        now.into(),
        stage.into(),
        json!(["plan one", "plan two", "plan three"]).to_string().into(),
      ],
    )
    .await;
}

async fn jobs_of_item(scratch: &Scratch) -> i64 {
  scratch.count(r#"SELECT COUNT(*) FROM "jobs" WHERE "item_id" = 51"#, vec![]).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_is_the_owner_s_alone_and_needs_a_job_stopped_past_its_investigation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  peers.lock().unwrap().leases.insert(1);
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  holders(scratch.db(), &[REFUSED]).await;

  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 51, "holderName": REFUSED, "assigneeName": "helper", "item": item() })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let assignment = assignment["id"].as_i64().unwrap();
  let resume = |extra: Value| {
    let mut body = json!({
      "assignmentId": assignment, "itemId": 51, "leaseId": 1, "holderName": REFUSED, "item": item(),
      "resume": true,
    });

    body.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
    call(port, reqwest::Method::POST, "/jobs", Some(body))
  };
  let nothing_written = async |jobs: i64| {
    assert_eq!(jobs_of_item(&scratch).await, jobs, "no job was written");
    assert_eq!(
      call(port, reqwest::Method::GET, &format!("/assignments/{assignment}"), None).await.1["state"],
      "held"
    );
  };

  ended_at(&scratch, REFUSED, 5, "stopped", None, Some(2)).await;

  let (status, refused) = resume(json!({})).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("no-turn")), "{refused}");
  nothing_written(1).await;

  turn_marks::carrying(
    REFUSED,
    "run-0",
    Mark {
      chat_id: -5,
      privileged: false,
      answers: Vec::new(),
    },
  );

  let (status, refused) = resume(json!({})).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("not-owner")), "{refused}");
  nothing_written(1).await;

  owner(REFUSED);
  turn_marks::ended(REFUSED, "run-0");

  // A job that stopped in the investigation is no resume, and a job that ended with an answer after the one that
  // stopped past it leaves nothing to take up.
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 1 WHERE "id" = 5"#, vec![]).await;

  let (status, refused) = resume(json!({})).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("nothing-to-resume")), "{refused}");
  nothing_written(1).await;

  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 5"#, vec![]).await;
  ended_at(&scratch, REFUSED, 6, "ended", None, Some(3)).await;

  let (status, refused) = resume(json!({})).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("nothing-to-resume")), "{refused}");
  nothing_written(2).await;

  // A plan of one stage has no verification a job could be past.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_stages" = '["plan one"]' WHERE "id" = 6"#,
      vec![],
    )
    .await;

  let (status, refused) = resume(json!({})).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("nothing-to-resume")), "{refused}");
  nothing_written(2).await;

  turn_marks::ended(REFUSED, "run-1");
}

// The job a resume of item 51 writes for `holder`, and the seats it took, once its launch has ended it.
async fn resumed_by(scratch: &Scratch, holder: &str) -> (Value, Value) {
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  peers.lock().unwrap().leases.insert(1);
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  stage_roles(scratch.db()).await;

  for role in ["scout", "coder", "verifier"] {
    seats_of_no_owner(scratch.db(), role, &[("deepseek", "deepseek-flash")]).await;
  }

  holders(scratch.db(), &[holder]).await;
  owner(holder);

  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 51, "holderName": holder, "assigneeName": "helper", "item": item() })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, resumed) = call(
    port,
    reqwest::Method::POST,
    "/jobs",
    Some(json!({
      "assignmentId": assignment["id"], "itemId": 51, "leaseId": 1, "holderName": holder, "item": item(),
      "resume": true,
    })),
  )
  .await;

  assert_eq!(status, 201, "{resumed}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "stage_taken" FROM "jobs" WHERE "id" = $1"#,
    vec![resumed["id"].as_i64().unwrap().into()],
  )
  .await
  .unwrap()
  .unwrap();
  let taken: Value = serde_json::from_str(&row.try_get::<String>("", "stage_taken").unwrap()).unwrap();

  // The launch ends the job itself where no session can carry it; it is waited out, so nothing of it still holds the
  // store when the test's database is dropped.
  let job = resumed["id"].as_i64().unwrap();

  for _ in 0..100 {
    if scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "state" IN ('stopped', 'ended')"#,
        vec![job.into()],
      )
      .await
      == 1
    {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
  }

  turn_marks::ended(holder, "run-1");

  (resumed, taken)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_takes_the_stopped_stage_s_seat_and_names_the_job_it_resumes() {
  let scratch = Scratch::new().await;

  // The job that stopped in the implementation, and a later one that stopped in the investigation.
  ended_at(&scratch, RESUMING, 5, "stopped", None, Some(2)).await;
  ended_at(&scratch, RESUMING, 6, "stopped", None, Some(1)).await;

  let (resumed, taken) = resumed_by(&scratch, RESUMING).await;

  assert_eq!(resumed["resumedFrom"], 5, "{resumed}");
  assert_eq!(resumed["roleName"], "coder", "{resumed}");
  assert_eq!(taken["2"]["role"], "coder", "{taken}");
  assert!(taken.get("1").is_none(), "{taken}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_ended_past_its_verification_without_its_close_is_resumed_on_the_verification() {
  let scratch = Scratch::new().await;

  // An earlier stop, the job that ended with an answer past its verification, and a launch that opened no review.
  ended_at(&scratch, UNCLOSED, 5, "stopped", None, Some(2)).await;
  ended_at(&scratch, UNCLOSED, 6, "ended", None, None).await;
  ended_at(&scratch, UNCLOSED, 7, "ended", Some("failed"), None).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stages" = NULL WHERE "id" = 7"#, vec![]).await;

  let (resumed, taken) = resumed_by(&scratch, UNCLOSED).await;

  assert_eq!(resumed["resumedFrom"], 6, "{resumed}");
  assert_eq!(resumed["roleName"], "verifier", "{resumed}");
  assert_eq!(taken["3"]["role"], "verifier", "{taken}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_stopped_during_its_close_is_resumed_on_the_verification() {
  let scratch = Scratch::new().await;

  ended_at(&scratch, CLOSING, 5, "stopped", None, None).await;

  let (resumed, taken) = resumed_by(&scratch, CLOSING).await;

  assert_eq!(resumed["resumedFrom"], 5, "{resumed}");
  assert_eq!(taken["3"]["role"], "verifier", "{taken}");
}
