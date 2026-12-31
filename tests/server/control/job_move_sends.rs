//! A job whose stage was moved to another seat while its send was carried (docs/job-review.md, 「A stage moved to
//! another seat」): the cut send hands the same stage back instead of ending the job, its answer dropped, and the
//! new session opens on the words the cut send went out with.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agency_jobs::agency::RunStops;
use agency_jobs::control::work::{job_send_ended, move_send};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::door::execution::cancelled;
use agency_server::places::Ground;
use agency_server::queue::running::EXECUTION_CANCEL_PREFIX;
use agency_server::queue::stops;
use agency_server::run_pickup::{InFlight, keep};
use agent_session::SendEnd;
use axum::Router;
use axum::extract::State;
use axum::routing::patch;
use bmo_agency_client::AgencyClient;
use harness_providers::Machine;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use server_base::now_ms;
use server_base::settings;
use tokio::sync::Notify;

use crate::support::scratch::Scratch;

const CARRIED: &str = "the words the moved send went out with";
const HANDOFF: &str = "The schema is migrated; the handler tests are what is left.";

fn ground_on(scratch: &Scratch, home: &Path) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service =
    Service::new(scratch.db().clone(), Config::read(|name| variables.get(name).cloned()).unwrap());
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), home.to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
    ],
    home.join("data"),
  );

  Ground::new(&service, &machine, None)
}

// A running job 41 at its second stage, its send run 100 carrying `CARRIED`.
async fn running_job(scratch: &Scratch, session: Option<&str>) {
  let began = now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt", "owed_words", "review_stage",
           "review_stages", "review_session")
         VALUES (41, 7, 9, 'harness', 10, 'worker', 100, 'job-41', 5, 'running', $1, 'work', $2, 2,
           '["a","b","c"]', $3)"#,
      vec![began.into(), CARRIED.into(), session.map(str::to_owned).into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "runs" ("id", "agent", "work_unit", "depth", "started_at")
         VALUES (100, 'worker', 'job-41', 0, $1)"#,
      vec![began.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (10, 7, 'harness', 'worker', 'running', $1, $1)"#,
      vec![began.into()],
    )
    .await;
}

async fn kept(scratch: &Scratch) -> (String, Option<String>, Option<String>) {
  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "outcome", "owed_words" FROM "jobs" WHERE "id" = 41"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  (
    row.try_get("", "state").unwrap(),
    row.try_get("", "outcome").unwrap(),
    row.try_get("", "owed_words").unwrap(),
  )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_ended_for_a_move_drops_its_answer_and_resumes_on_the_words_it_went_out_with() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path());

  running_job(&scratch, None).await;
  stops::mark_job_moved(
    scratch.db(),
    41,
    "The owner moved the implementation stage to the agent coder-02.",
  )
  .await
  .unwrap();
  settings::set(scratch.db(), &format!("{EXECUTION_CANCEL_PREFIX}job-41"), "1")
    .await
    .unwrap();
  assert!(cancelled(scratch.db(), &["job-41"]).await.unwrap());

  job_send_ended(&ground, 41, SendEnd::answered("job-41", HANDOFF)).await;

  let (state, outcome, words) = kept(&scratch).await;
  let words = words.expect("the stage's send keeps its words for the new seat");

  assert_eq!((state.as_str(), outcome), ("running", None), "a move ends no job");
  assert_eq!(words, CARRIED, "the new seat opens on the words the cut send went out with");
  assert!(!words.contains(HANDOFF), "the cut send's answer is dropped: {words}");
  assert_eq!(
    stops::job_move_reason(scratch.db(), 41).await.unwrap(),
    None,
    "the move mark is consumed"
  );
  assert!(
    !cancelled(scratch.db(), &["job-41"]).await.unwrap(),
    "the cancellation over the ended send is taken back, or the next send's name would be refused"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_over_a_send_asked_to_move_ends_the_job_stopped_as_a_stop_does() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path());

  running_job(&scratch, None).await;
  stops::mark_job_moved(scratch.db(), 41, "The owner moved the implementation stage.")
    .await
    .unwrap();
  stops::mark_job_stopped(scratch.db(), 41, "Stopped for the bench.").await.unwrap();

  job_send_ended(&ground, 41, SendEnd::answered("job-41", HANDOFF)).await;

  let (state, outcome, _) = kept(&scratch).await;

  assert_eq!((state.as_str(), outcome.as_deref()), ("stopped", Some("stopped")));
  assert_eq!(
    stops::job_move_reason(scratch.db(), 41).await.unwrap(),
    None,
    "no mark outlives the send"
  );
}

// An agency whose cancel of a run answers only once the test lets it: it says the request came, waits, then writes
// the cancel mark as agency does after reading the run's records, and answers.
struct Slow {
  db: DatabaseConnection,
  came: Notify,
  go: Notify,
}

async fn cancel_slowly(State(slow): State<Arc<Slow>>) -> axum::Json<Value> {
  slow.came.notify_one();
  slow.go.notified().await;
  settings::set(&slow.db, &format!("{EXECUTION_CANCEL_PREFIX}job-41"), "1").await.unwrap();

  axum::Json(json!({ "id": "job-41", "state": "cancelled", "cancelled": true, "dropped": [] }))
}

async fn slow_agency(scratch: &Scratch) -> (Arc<Slow>, AgencyClient) {
  let slow = Arc::new(Slow {
    db: scratch.db().clone(),
    came: Notify::new(),
    go: Notify::new(),
  });
  let app = Router::new().route("/executions/{id}", patch(cancel_slowly)).with_state(slow.clone());
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (slow, AgencyClient::new(&format!("http://127.0.0.1:{port}"), "secret").unwrap())
}

// Job 41 moved while its send `job-41` is kept in flight, the agency's cancel in the air, and the send ended.
async fn moving_with_the_cancel_late(
  scratch: &Scratch,
  ground: &Arc<Ground>,
) -> (Arc<Slow>, tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>) {
  running_job(scratch, None).await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-41@worker".into(),
      run: "job-41".into(),
      key: None,
      agent: "worker-41".into(),
      chat_id: None,
      ledger: None,
      job: Some(41),
      seat: None,
      handoff: None,
      started_at: now_ms() - 1_000,
    },
  )
  .await;

  let (slow, client) = slow_agency(scratch).await;
  let moving = {
    let ground = ground.clone();

    tokio::spawn(async move {
      let stops = RunStops::Over(client);

      assert!(move_send(&ground, &stops, 41, "The owner moved the stage.").await.unwrap());
    })
  };

  slow.came.notified().await;

  let ended = {
    let ground = ground.clone();

    tokio::spawn(async move {
      job_send_ended(&ground, 41, SendEnd::answered("job-41", HANDOFF)).await;
    })
  };

  (slow, moving, ended)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_ended_while_the_move_s_cancel_is_in_the_air_hands_the_stage_back_after_the_cancel_is_written()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = Arc::new(ground_on(&scratch, home.path()));
  let (slow, moving, mut ended) = moving_with_the_cancel_late(&scratch, &ground).await;

  assert!(
    tokio::time::timeout(Duration::from_millis(500), &mut ended).await.is_err(),
    "the end waits for the move's cancel to answer"
  );

  slow.go.notify_one();
  moving.await.unwrap();
  ended.await.unwrap();

  let (state, outcome, words) = kept(&scratch).await;

  assert_eq!((state.as_str(), outcome), ("running", None), "a move ends no job");
  assert_eq!(words.as_deref(), Some(CARRIED));
  assert_eq!(stops::job_move_reason(scratch.db(), 41).await.unwrap(), None);
  assert!(
    !cancelled(scratch.db(), &["job-41"]).await.unwrap(),
    "no cancel mark is left over to cut the run the new seat starts"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_marked_while_a_move_s_cancel_is_in_the_air_ends_the_job_stopped() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = Arc::new(ground_on(&scratch, home.path()));
  let (slow, moving, mut ended) = moving_with_the_cancel_late(&scratch, &ground).await;

  assert!(tokio::time::timeout(Duration::from_millis(500), &mut ended).await.is_err());

  stops::mark_job_stopped(scratch.db(), 41, "Stopped for the bench.").await.unwrap();
  slow.go.notify_one();
  moving.await.unwrap();
  ended.await.unwrap();

  let (state, outcome, _) = kept(&scratch).await;

  assert_eq!((state.as_str(), outcome.as_deref()), ("stopped", Some("stopped")));
}
