//! The ground of the job running now on a worker, read over the control route of a running server (docs/api.md,
//! 「run-ground」): the ground of the account its orderer's own variables hand its run, then the worker's own work
//! folder and its workbench folder; a worker no job runs on, and an orderer filed under no account, refused.

use bmo_agency_client::RunGround;

use crate::support::rows::{seats, supervisor};
use crate::support::scratch::Scratch;
use crate::support::standing;

/// The home an account's isolation node runs as, as the isolation policy puts it.
fn isolation_home(account: &str) -> String {
  agency_server::account_isolation::Isolation::of_account(account)
    .expect("a login id names an isolation node")
    .home
    .to_string_lossy()
    .into_owned()
}

/// A job of the id on a worker, of the item a hundred past its id, ordered by `orderer`, in `state`. It starts
/// now, so the server's look for runs a process left behind, which passes over a job inside its grace, leaves it
/// running.
async fn job(scratch: &Scratch, id: i64, worker: &str, orderer: &str, state: &str) {
  let now = agency_server::now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "room_id",
                             "state", "started_at", "prompt", "ordered_by")
         VALUES ($1, $2, 1, 'harness-a', 1, $3, NULL, $4, $5, 'work', $6)"#,
      vec![id.into(), (id + 100).into(), worker.into(), state.into(), now.into(), orderer.into()],
    )
    .await;
}

/// Stands a server over a data root of its own: account 7's supervisor and seat, a supervisor filed under no
/// account, a job of account 7's supervisor running on `w2`, one of the unfiled supervisor running on `w4`, and
/// one ended on `w3`.
async fn standing() -> (Scratch, tempfile::TempDir, standing::Standing) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  std::fs::create_dir_all(&data).unwrap();

  supervisor(scratch.db(), "seven-chat", &[("owner_account", 7i64.into())]).await;
  supervisor(scratch.db(), "unfiled-chat", &[("owner_account", Option::<i64>::None.into())]).await;
  seats(scratch.db(), "worker", &[("claude-code", "claude-opus-5")]).await;
  scratch
    .run(r#"UPDATE "role_agents" SET "owner_account" = 7 WHERE "name" = 'worker-01'"#, vec![])
    .await;
  job(&scratch, 901, "w2", "seven-chat", "running").await;
  job(&scratch, 902, "w3", "seven-chat", "done").await;
  job(&scratch, 903, "w4", "unfiled-chat", "running").await;

  let server = standing::stand_server(home.path(), &data, &scratch.address(), "secret");

  (scratch, home, server)
}

/// Asks the route of a standing server for one worker: the status and the body.
async fn ground(server: &standing::Standing, worker: &str) -> (u16, serde_json::Value) {
  let answer = reqwest::Client::new()
    .get(format!("http://127.0.0.1:{}/run-ground/{worker}", server.port))
    .bearer_auth("secret")
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_job_s_ground_is_its_orderer_s_account_s_and_its_worker_s_own_folders() {
  let (_scratch, home, server) = standing().await;
  let data = home.path().join("data");
  let workspace = |agent: &str| format!("{}/agent-workspaces/{agent}/scratch", data.display());

  let (status, body) = ground(&server, "w2").await;
  let answered: RunGround = serde_json::from_value(body).unwrap();

  assert_eq!(status, 200);
  assert_eq!((answered.worker.as_str(), answered.job, answered.item), ("w2", 901, 1001));
  assert_eq!(answered.account, 7, "the account the orderer's own variables hand the run");
  assert_eq!(
    answered.folders,
    vec![
      isolation_home("7"),
      workspace("seven-chat"),
      workspace("worker-01"),
      workspace("w2"),
      format!("{}/workbench/w2", data.display()),
    ],
    "the account's ground first, then the worker's own work folder and its workbench folder"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_no_job_runs_on_and_an_orderer_filed_under_no_account_are_refused() {
  let (_scratch, _home, server) = standing().await;

  let (status, body) = ground(&server, "w3").await;

  assert_eq!(
    (status, body["code"].as_str()),
    (404, Some("no-running-job")),
    "an ended job is no ground"
  );

  let (status, body) = ground(&server, "w4").await;

  assert_eq!((status, body["code"].as_str()), (422, Some("no-owner")), "{body}");
}
