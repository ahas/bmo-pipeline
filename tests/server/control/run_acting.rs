//! A run's program calling with its session token (docs/account-isolation.md, 「Relations」): the three routes that
//! take the token, `POST /work-done`, `POST /borrowings` and `DELETE /repositories/{name}`, pass only where the run is
//! open, its tuple `(agency/run:<id>, act_for, agency/user:<owner>)` stands and the owner holds what the route needs;
//! a run that has ended, one with no tuple and one whose owner holds nothing are refused 403, an account service that
//! does not answer 503, and a deployment naming none keeps accepting the token.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use agency_server::control::{Front, router};
use agency_server::places::Ground;
use agency_server::relations::{Relation, Subject, Tuple};
use agency_server::run_ledger::{Closing, Opening, open};
use agency_server::run_log::AgentKind;
use axum::http::StatusCode;
use reqwest::Method;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::grounds::{ground_with, standalone};
use crate::support::relations::Stub;
use crate::support::rows;
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";

// A tool host on the socket answering a session record to the issuer token alone: one token of the job's worker, one
// of a supervisor holding the capability to remove a repository.
fn session_host(socket: &Path) {
  let listener = tokio::net::UnixListener::bind(socket).unwrap();
  let app = axum::Router::new().route(
    "/tool-sessions/{token}",
    axum::routing::get(
      |headers: axum::http::HeaderMap, axum::extract::Path(token): axum::extract::Path<String>| async move {
        let issuer =
          headers.get("authorization").and_then(|value| value.to_str().ok()) == Some("Bearer issuer");
        let record = match token.as_str() {
          "worker-token" => Some(("worker-a", json!([]))),
          "head-token" => Some(("head-a", json!(["repositories.remove"]))),
          _ => None,
        };

        if !issuer {
          let refused = json!({ "code": "unauthorized", "error": "the token is not one the host knows" });

          return (StatusCode::UNAUTHORIZED, axum::Json(refused));
        }

        match record {
          Some((holder, capabilities)) => (
            StatusCode::OK,
            axum::Json(json!({
              "id": "record", "holderName": holder, "namespaces": [], "capabilities": capabilities,
              "grants": [], "shown": [], "variables": [], "labels": {}, "expiresAt": null, "createdAt": 0,
              "connected": [],
            })),
          ),
          None => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "code": "not-found", "error": "no session stands for that token" })),
          ),
        }
      },
    ),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

struct Standing {
  scratch: Scratch,
  stub: Stub,
  ground: Arc<Ground>,
  port: u16,
  _home: tempfile::TempDir,
}

// A front on a ground whose tool host answers the two tokens and whose account service is the stand-in, named to it
// where `named` is true, left unnamed where false and standalone where none. Account 1 is a platform administrator and 2 holds nothing; a job of worker-a is held by the
// supervisor head-a, which account 1 owns, and a repository of the same account is the one it borrows.
async fn standing(named: Option<bool>) -> Standing {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let socket = home.path().join("host.sock");

  std::fs::create_dir_all(&data).unwrap();
  session_host(&socket);

  let stub = Stub::serving(scratch.db(), "relations-token", axum::Router::new()).await;

  match named {
    Some(true) => stub.name_to(&data),
    Some(false) => {}
    None => standalone(&data),
  }

  let vars = BTreeMap::from([
    ("BMO_MCP_HOST_SOCKET".to_owned(), socket.to_string_lossy().into_owned()),
    ("BMO_MCP_HOST_ISSUER_TOKEN".to_owned(), "issuer".to_owned()),
  ]);
  let ground = Arc::new(ground_with(scratch.db().clone(), home.path(), &vars));
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground.clone()).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  stub.admin(1);
  rows::supervisor(scratch.db(), "head-a", &[("owner_account", 1i64.into())]).await;
  rows::supervisor(scratch.db(), "head-b", &[("owner_account", 2i64.into())]).await;
  rows::supervisor(scratch.db(), "head-none", &[("owner_account", Option::<i64>::None.into())]).await;
  rows::repository(scratch.db(), "tools", "/repos/tools", &[("owner_account", 1i64.into())]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "run_name")
         VALUES (1, 20, 7, 'head-a', 1, 'worker-a', 'running', $1, 'work', 'job-1')"#,
      vec![agency_server::now_ms().into()],
    )
    .await;

  Standing {
    scratch,
    stub,
    ground,
    port,
    _home: home,
  }
}

impl Standing {
  // A run opened in the ledger; the job's own where it is a checkout's, which `holder` is the held job's holder as it
  // opens.
  async fn run(&self, agent: &str, unit: &str, kind: AgentKind) -> i64 {
    let id = open(
      self.scratch.db(),
      &Opening {
        agent: agent.to_owned(),
        kind,
        chat_id: None,
        work_unit: unit.to_owned(),
        depth: 0,
        cap_ms: None,
        started_at: agency_server::now_ms(),
        started_by: None,
        search_id: None,
        round: None,
        message_id: None,
        title: None,
        stage: None,
        carried: false,
      },
    )
    .await
    .unwrap();

    if kind == AgentKind::Checkout {
      self
        .scratch
        .run(r#"UPDATE "jobs" SET "run_id" = $1 WHERE "id" = 1"#, vec![id.into()])
        .await;
    }

    id
  }

  // The job's run, opened while `holder` holds the job, which fixes the account the run stands for.
  async fn job_run(&self, holder: &str) -> i64 {
    self
      .scratch
      .run(r#"UPDATE "jobs" SET "holder_name" = $1 WHERE "id" = 1"#, vec![holder.into()])
      .await;

    let id = self.run("worker-a", "job-1", AgentKind::Checkout).await;

    self
      .scratch
      .run(r#"UPDATE "jobs" SET "holder_name" = 'head-a' WHERE "id" = 1"#, vec![])
      .await;

    id
  }

  // The run ends in the ledger and, as the run's end does, its tuple is taken away.
  async fn end(&self, run: i64) {
    agency_server::run_ledger::end(
      &self.ground,
      run,
      &Closing {
        finished_at: agency_server::now_ms(),
        outcome: "done".to_owned(),
        context_tokens: None,
        spent: None,
      },
    )
    .await
    .unwrap();
  }

  fn acts(&self, run: i64, owner: i64) {
    self
      .stub
      .grant(Tuple::new(Subject::Run(run), Relation::ActFor, format!("agency/user:{owner}")));
  }

  async fn call(&self, method: Method, path: &str, token: &str, body: Value) -> (u16, Value) {
    let answer = reqwest::Client::new()
      .request(method, format!("http://127.0.0.1:{}{path}", self.port))
      .bearer_auth(token)
      .json(&body)
      .send()
      .await
      .unwrap();

    (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
  }

  // The two job routes, each asked with the worker's token.
  async fn job_routes(&self) -> Vec<(&'static str, (u16, Value))> {
    let mut answers = Vec::new();

    for (path, body) in [
      ("/work-done", json!({ "runName": "job-1" })),
      ("/borrowings", json!({ "runName": "job-1", "repositoryName": "tools" })),
    ] {
      answers.push((path, self.call(Method::POST, path, "worker-token", body).await));
    }

    answers
  }
}

fn code(answered: &(u16, Value)) -> Option<&str> {
  answered.1["code"].as_str()
}

// Whether the run's judgement stopped the call.
fn stopped(answered: &(u16, Value)) -> bool {
  answered.0 == 503 || code(answered).is_some_and(|code| code.starts_with("run-"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_run_is_judged_by_its_tuple_and_ends_with_it() {
  let held = standing(Some(true)).await;
  let run = held.job_run("head-a").await;

  // The run is open, but no tuple stands for it: it acts for no one.
  for (path, answered) in held.job_routes().await {
    assert_eq!((answered.0, code(&answered)), (403, Some("run-not-acting")), "{path}: {answered:?}");
  }

  // With its tuple the run passes the judgement and goes on to what the route answers.
  held.acts(run, 1);

  for (path, answered) in held.job_routes().await {
    assert!(!stopped(&answered), "{path}: {answered:?}");
  }

  // The run ends and its tuple is taken away: it is refused as ended, and so it is where the tuple lingers.
  held.end(run).await;

  assert!(!held.stub.written().iter().any(|tuple| tuple.subject == Subject::Run(run)));

  for (path, answered) in held.job_routes().await {
    assert_eq!((answered.0, code(&answered)), (403, Some("run-ended")), "{path}: {answered:?}");
  }

  held.acts(run, 1);

  for (path, answered) in held.job_routes().await {
    assert_eq!((answered.0, code(&answered)), (403, Some("run-ended")), "{path}: {answered:?}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_whose_owner_holds_nothing_on_the_object_is_refused() {
  let held = standing(Some(true)).await;
  // Account 2's run of a job whose holder and repository are account 1's, with the tuple standing for it.
  let run = held.job_run("head-b").await;

  held.acts(run, 2);

  for (path, answered) in held.job_routes().await {
    assert_eq!((answered.0, code(&answered)), (403, Some("run-not-acting")), "{path}: {answered:?}");
  }

  // The same owner on a job of its own supervisor says its word.
  held
    .scratch
    .run(r#"UPDATE "jobs" SET "holder_name" = 'head-b' WHERE "id" = 1"#, vec![])
    .await;

  let said = held
    .call(Method::POST, "/work-done", "worker-token", json!({ "runName": "job-1" }))
    .await;

  assert!(!stopped(&said), "{said:?}");
}

async fn said_done(held: &Standing) -> (u16, Value) {
  held
    .call(Method::POST, "/work-done", "worker-token", json!({ "runName": "job-1" }))
    .await
}

// A job whose holder is gone from the registers says its word for the agent its send works on: the job's own line
// by the agent its row keeps, and the owner who edits that agent, not another's.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_holder_was_deleted_says_its_word_for_the_agent_its_send_works_on() {
  let held = standing(Some(true)).await;
  let run = held.job_run("head-b").await;

  held.acts(run, 2);

  for (seat, owner) in [("seat-of-two", 2_i64), ("seat-of-one", 1)] {
    held
      .scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "owner_account")
           VALUES ($1, 'worker', 'claude-code', 'model', $2)"#,
        vec![seat.into(), owner.into()],
      )
      .await;
  }

  held
    .scratch
    .run(
      r#"UPDATE "jobs" SET "holder_name" = 'deleted-seat', "item_agent" = 'seat-of-one' WHERE "id" = 1"#,
      vec![],
    )
    .await;

  let refused = said_done(&held).await;

  assert_eq!((refused.0, code(&refused)), (403, Some("run-not-acting")), "{refused:?}");

  held
    .scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'seat-of-two' WHERE "id" = 1"#, vec![])
    .await;

  let accepted = said_done(&held).await;

  assert!(!stopped(&accepted), "{accepted:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_run_of_an_agent_no_account_owns_stands_for_the_platform_that_owns_the_object() {
  let held = standing(Some(true)).await;
  let run = held.job_run("head-none").await;

  // The job is held by the platform's supervisor, which `system:root` owns: no tuple is written for a run of no
  // account, and the platform's own ownership is the standing.
  held
    .scratch
    .run(r#"UPDATE "jobs" SET "holder_name" = 'head-none' WHERE "id" = 1"#, vec![])
    .await;

  let said = held
    .call(Method::POST, "/work-done", "worker-token", json!({ "runName": "job-1" }))
    .await;

  assert!(!stopped(&said), "run {run}: {said:?}");
  assert!(!held.stub.written().iter().any(|tuple| tuple.subject == Subject::Run(run)));

  // The repository is account 1's, which the platform does not own.
  let borrowed = held
    .call(
      Method::POST,
      "/borrowings",
      "worker-token",
      json!({ "runName": "job-1", "repositoryName": "tools" }),
    )
    .await;

  assert_eq!((borrowed.0, code(&borrowed)), (403, Some("run-not-acting")), "{borrowed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_service_that_does_not_answer_refuses_a_run_s_call() {
  let held = standing(Some(true)).await;
  let run = held.job_run("head-a").await;

  held.acts(run, 1);
  held.stub.answering(false);

  for (path, answered) in held.job_routes().await {
    assert_eq!(answered.0, 503, "{path}: {answered:?}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_standalone_mode_takes_the_token_with_no_account_service() {
  // Standalone, which judges no relation, takes the token as it always did.
  let held = standing(None).await;

  held.job_run("head-a").await;

  for (path, answered) in held.job_routes().await {
    assert!(!stopped(&answered), "{path}: {answered:?}");
  }

  // A console deployment naming no account service has no relation to judge a run by, so it allows nothing.
  let unnamed = standing(Some(false)).await;

  unnamed.job_run("head-a").await;

  for (path, answered) in unnamed.job_routes().await {
    assert_eq!(answered.0, 503, "{path}: {answered:?}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repository_is_removed_by_a_run_only_while_it_is_open_and_acts_for_an_administrator() {
  let held = standing(Some(true)).await;
  let asked = || held.call(Method::DELETE, "/repositories/tools", "head-token", json!({}));

  // The supervisor holds the capability, but no run of it is open.
  let none = asked().await;

  assert_eq!((none.0, code(&none)), (403, Some("run-ended")), "{none:?}");

  let run = held.run("head-a", "unit-a", AgentKind::Supervisor).await;
  let acting = asked().await;

  assert_eq!((acting.0, code(&acting)), (403, Some("run-not-acting")), "{acting:?}");

  held.acts(run, 1);

  let first = asked().await;

  assert_eq!((first.0, code(&first)), (428, Some("confirmation-required")), "{first:?}");

  held.end(run).await;

  let ended = asked().await;

  assert_eq!((ended.0, code(&ended)), (403, Some("run-ended")), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_of_an_account_that_is_no_administrator_removes_no_repository() {
  let held = standing(Some(true)).await;

  // The run opens while the supervisor is account 2's, which is no platform administrator.
  held
    .scratch
    .run(r#"UPDATE "supervisors" SET "owner_account" = 2 WHERE "name" = 'head-a'"#, vec![])
    .await;

  let run = held.run("head-a", "unit-a", AgentKind::Supervisor).await;

  held.acts(run, 2);

  let refused = held.call(Method::DELETE, "/repositories/tools", "head-token", json!({})).await;

  assert_eq!((refused.0, code(&refused)), (403, Some("run-not-acting")), "{refused:?}");
}
