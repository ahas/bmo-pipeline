//! The ordered take (docs/agent-control.md, 「A free seat asks for the top item of its place」): a free seat of a
//! place asks its supervisor for the top item of that place it could take, and the answer is carried out.

mod asks;
mod failures;
mod order;
mod stages;
mod starts;
mod waits;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use agency_jobs::queue::stage_waits;
use agency_jobs::queue::take;
use agency_jobs::queue::take::{Ask, START, WAIT};
use agency_jobs::watches::queue_idle::{Open, Standing, WAITING_WHY_LABEL};
use agency_server::control::Front;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::GLOBAL_PLACE;
use agency_server::queue::orderer::{JobService, Orderer};
use agency_server::role_agents::RoleAgent;
use agency_server::run_pickup::{InFlight, keep};
use agency_server::watches::machine::{LaunchHeld, tell_launch_held};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use bmo_job_client::{ItemChange, ItemsRelabel};
use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use server_base::now_ms;

use crate::support::grounds::FRONT_TOKEN;
use crate::support::line::TestLine;
use crate::support::peers::accounts;
use crate::support::rows::{repository, supervisor, supports};
use crate::support::scratch::Scratch;

// ── a seat, an item and a standing, as one look at the queue holds them ─────────────────────────────────────

// The account every item and seat of these tests is for: an item's launch takes that account's seats alone.
const ACCOUNT: i64 = 7;

// One agent of the coder role on a road of Claude Code's, switched on, of `place`, not resting, the account's.
fn seat(name: &str, place: Option<&str>) -> RoleAgent {
  RoleAgent {
    account: None,
    name: name.to_owned(),
    label: None,
    role: "coder".to_owned(),
    owner_account: Some(ACCOUNT),
    owner_unit: None,
    home_node: None,
    provider: Some("claude-code".to_owned()),
    model: Some("claude-opus-5".to_owned()),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
    subagent_model: None,
    enabled: true,
    keeps_cache: false,
    place: place.map(str::to_owned),
    rest: false,
    peak_rest: false,
    peak_work_until: None,
    place_use: true,
    declared: false,
    editable: true,
    fixed: Vec::new(),
    locked: false,
    withdrawn: false,
    mcp_off: Vec::new(),
    declared_from: None,
    declared_by: None,
    road_in_use: None,
    copied_from: None,
    overrides: Vec::new(),
    ending: false,
    sessions: Default::default(),
    fold_ratio: None,
    prompt: None,
    provider_prompts: Default::default(),
    bundles: None,
    skills: None,
    added_at: 0,
    follows_asker: None,
    fallbacks: Vec::new(),
  }
}

fn item(id: i64, queue: &str) -> Open {
  Open {
    id,
    title: format!("item {id}"),
    assignee: Some("w1".to_owned()),
    role: Some("coder".to_owned()),
    queue: queue.to_owned(),
    account: Some(ACCOUNT),
    ..Open::default()
  }
}

fn standing(open: Vec<Open>, agents: Vec<RoleAgent>) -> Standing {
  Standing {
    accounts: [ACCOUNT].into(),
    open,
    agents,
    free: ["w1"].map(str::to_owned).to_vec(),
    known: ["w1"].map(str::to_owned).to_vec(),
    roles: vec!["coder".to_owned()],
    host: Some("w1".to_owned()),
    ..Standing::default()
  }
}

// ── the stand-in: the job service and the receiver in one ───────────────────────────────────────────────────

/// The token the deployment names the job service with: it names no caller, so the service answers a question the
/// supervisor alone asks with 403.
const DEPLOYMENT_TOKEN: &str = "job-token";
/// The supervisors' own token, the caller the service's settings mark as supervising the work.
const SUPERVISORS_TOKEN: &str = "supervisors-token";

/// One call the stand-in heard: the `METHOD /path` it came on, the body it carried and the bearer token it was
/// made under, which is who the service would read as its caller.
struct Call {
  line: String,
  body: Value,
  bearer: Option<String>,
}

/// The settling reply of each question, by its number: the choice it was answered with, and the reason or moment
/// the answer named.
type Answers = Arc<Mutex<BTreeMap<i64, (String, Option<String>)>>>;

#[derive(Clone, Default)]
struct Peers {
  calls: Arc<Mutex<Vec<Call>>>,
  items: Arc<Mutex<BTreeMap<i64, Value>>>,
  notes: Arc<Mutex<BTreeMap<i64, Vec<Value>>>>,
  orders: Arc<Mutex<BTreeMap<i64, Value>>>,
  questions: Arc<Mutex<i64>>,
  /// The settling reply each question was given, by its number.
  answers: Answers,
  /// The state of each question a test set one for, by its number.
  states: Arc<Mutex<BTreeMap<i64, String>>>,
  /// Whether the queue's reads are refused outright, as a job service mid-restart or one with its store gone
  /// answers them.
  refused: Arc<Mutex<bool>>,
  /// The items the service will not take an ask about, as one that no longer holds the item answers.
  refused_asks: Arc<Mutex<BTreeSet<i64>>>,
  /// Where the first two questions meet before either is answered, so two looks that ask at once both hold their
  /// question when the store is written.
  asks_meet: Option<Arc<tokio::sync::Barrier>>,
  /// The item the standing lease holds.
  leased: Arc<Mutex<Option<i64>>>,
  /// Whether somebody renames the item while it is leased.
  renamed_in_lease: Arc<Mutex<bool>>,
}

impl Peers {
  fn set(&self, number: i64, item: Value) {
    self.items.lock().unwrap().insert(number, item);
  }

  fn changed_at(&self, id: i64) -> i64 {
    self.items.lock().unwrap()[&id]["changedAt"].as_i64().unwrap_or_default()
  }

  // Somebody else's change of the item, or the lease's own: the moment of it moves with it.
  fn change(&self, id: i64, change: impl FnOnce(&mut Value)) {
    if let Some(item) = self.items.lock().unwrap().get_mut(&id) {
      change(item);
      item["changedAt"] = json!(item["changedAt"].as_i64().unwrap_or_default() + 1);
    }
  }

  /// Somebody renaming the item each time it is leased from now on.
  fn rename_in_lease(&self) {
    *self.renamed_in_lease.lock().unwrap() = true;
  }

  /// The service answering every queue read with 500 while `on` holds, and answering again once it does not.
  fn refuse_reads(&self, on: bool) {
    *self.refused.lock().unwrap() = on;
  }

  /// Whether a read of this stand-in is refused now.
  fn reading_refused(&self) -> bool {
    *self.refused.lock().unwrap()
  }

  /// The service refusing an ask about each of `items`, and taking every other ask: as one that no longer holds
  /// the item the question names answers it.
  fn refuse_ask_for(&self, items: &[i64]) {
    *self.refused_asks.lock().unwrap() = items.iter().copied().collect();
  }

  /// The settling reply a question was given, as the service would answer its replies.
  fn answer(&self, question: i64, choice: &str, text: Option<&str>) {
    self
      .answers
      .lock()
      .unwrap()
      .insert(question, (choice.to_owned(), text.map(str::to_owned)));
  }

  /// The state the service answers a question with from now on.
  fn question_state(&self, question: i64, state: &str) {
    self.states.lock().unwrap().insert(question, state.to_owned());
  }

  /// Whether every settling reply stands written for its question, as a read of them answers.
  fn replies(&self, question: i64) -> Value {
    let held = self
      .answers
      .lock()
      .unwrap()
      .get(&question)
      .map(|(choice, text)| {
        json!({ "id": question, "questionId": question, "choice": choice,
                                     "text": text, "settles": true, "source": "person" })
      })
      .into_iter()
      .collect::<Vec<_>>();

    json!({ "items": held, "more": false })
  }

  fn put(&self, id: i64, notes: &[Value], order: Value) {
    self.notes.lock().unwrap().insert(id, notes.to_vec());
    self.orders.lock().unwrap().insert(id, order);
  }

  fn saw(&self, called: &str) -> bool {
    !self.bodies(called).is_empty()
  }

  /// Every call whose `METHOD /path` begins as `called` says.
  fn bodies(&self, called: &str) -> Vec<Value> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.body.clone())
      .collect()
  }

  /// The `METHOD /path` line of every call that begins as `called` says, in the order they came.
  fn lines(&self, called: &str) -> Vec<String> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.line.clone())
      .collect()
  }

  /// The token every call whose `METHOD /path` begins as `called` says was made under, in the order they came:
  /// which caller the service would have read for each of them.
  fn bearers(&self, called: &str) -> Vec<Option<String>> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.bearer.clone())
      .collect()
  }

  /// Whether a label merge was asked of the service for `id` at all: the list route's call, whose body names the
  /// items it changes under `ids`.
  fn merged(&self, id: i64) -> Option<Value> {
    self
      .bodies("PATCH /items")
      .into_iter()
      .rev()
      .find(|body| body["ids"].as_array().is_some_and(|ids| ids.iter().any(|one| one.as_i64() == Some(id))))
  }

  /// The labels of one item as the stand-in holds them now, after every change it was given.
  fn labels(&self, id: i64) -> Value {
    self.items.lock().unwrap().get(&id).map_or(Value::Null, |item| item["labels"].clone())
  }

  /// The instructions handed to the receiver whose kind begins as `key` says.
  fn told(&self, key: &str) -> Vec<Value> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| {
        call.line == "POST /instructions"
          && call.body["kind"].as_str().is_some_and(|kind| kind.starts_with(key))
      })
      .map(|call| call.body.clone())
      .collect()
  }

  /// The calls whose summary says `said`.
  fn summaries(&self, said: &str) -> usize {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| {
        call.line == "POST /instructions"
          && call.body["summary"].as_str().is_some_and(|line| line.contains(said))
      })
      .count()
  }
}

// One item as the service answers it. Its own `Item` type reads every field of a member whole, so the stand-in
// fills what a test's fixture leaves out instead of answering with a body the service would never send.
fn member(id: i64, stored: &Value) -> Value {
  let text = |key: &str, falls: &str| stored[key].as_str().unwrap_or(falls).to_owned();
  // Every item names the account it is for, as a supervisor files it, unless the fixture names its own.
  let mut labels = stored["labels"].as_object().cloned().unwrap_or_default();

  labels.entry("account").or_insert_with(|| json!(ACCOUNT.to_string()));

  let labels = Value::Object(labels);

  json!({
    "id": id,
    "title": text("title", "work"),
    "brief": text("brief", ""),
    "background": stored.get("background").cloned().unwrap_or(Value::Null),
    "goal": text("goal", ""),
    "conversation": stored.get("conversation").cloned().unwrap_or_else(|| json!([])),
    "state": text("state", "open"),
    "queueName": text("queueName", "todo"),
    "position": stored["position"].as_i64().unwrap_or_default(),
    "priority": stored["priority"].as_i64().unwrap_or_default(),
    "labels": labels,
    "approvals": [],
    "createdAt": stored["createdAt"].as_i64().unwrap_or_default(),
    "changedAt": stored["changedAt"].as_i64().unwrap_or_default(),
  })
}

// The number a path names under its prefix: `/items/12`, `/items/12/notes`, `/leases/77`.
fn numbered(path: &str, prefix: &str) -> Option<i64> {
  path.strip_prefix(prefix)?.split('/').next()?.parse().ok()
}

// A question put to the stand-in: refused as the service refuses it, else given the next number.
async fn opened(peers: &Peers, body: &Value, bearer: Option<&str>) -> Response {
  // The service's own rule, held here so a question put under the wrong caller cannot pass a test: a question
  // the supervisor alone answers is taken from a caller the settings mark as supervising the work alone and
  // answered 403 `not-the-addressee` from any other, and a question any caller asks for a person is opened for
  // the supervisor instead (bmo-job's docs/api.md, 「The addressee」). Guessing none of it, this reads only
  // what the service reads.
  if body["supervisorOnly"].as_bool().unwrap_or(false) && bearer != Some(SUPERVISORS_TOKEN) {
    return (
      StatusCode::FORBIDDEN,
      axum::Json(json!({
        "code": "not-the-addressee",
        "error": "Only a caller that supervises the work asks a question the supervisor alone answers."
      })),
    )
      .into_response();
  }

  // An item the service holds no longer: the ask about it is refused, as `unknown-item`.
  if peers
    .refused_asks
    .lock()
    .unwrap()
    .contains(&body["itemId"].as_i64().unwrap_or_default())
  {
    let id = body["itemId"].as_i64().unwrap_or_default();

    return (
      StatusCode::UNPROCESSABLE_ENTITY,
      axum::Json(json!({ "code": "unknown-item", "error": format!("There is no item {id}.") })),
    )
      .into_response();
  }

  // The first two questions wait for each other, bounded, so the looks that put them are both past their
  // reads when either writes its ask.
  if let Some(meet) = peers.asks_meet.clone()
    && peers.bodies("POST /questions").len() <= 2
  {
    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), meet.wait()).await;
  }

  let mut next = peers.questions.lock().unwrap();
  *next += 1;

  (StatusCode::CREATED, axum::Json(json!({ "id": *next }))).into_response()
}

async fn served(State(peers): State<Peers>, request: Request) -> Response {
  let method = request.method().clone();
  let path = request.uri().path().to_owned();
  let bearer = request
    .headers()
    .get(axum::http::header::AUTHORIZATION)
    .and_then(|held| held.to_str().ok())
    .and_then(|held| held.strip_prefix("Bearer "))
    .map(str::to_owned);
  let read = axum::body::to_bytes(request.into_body(), 4_194_304).await.unwrap_or_default();
  let body: Value = serde_json::from_slice(&read).unwrap_or(Value::Null);

  peers.calls.lock().unwrap().push(Call {
    line: format!("{method} {path}"),
    body: if body.is_null() { json!({}) } else { body.clone() },
    bearer: bearer.clone(),
  });

  // A service that answers none of its reads, as one mid-restart or one whose store is gone does: the queue
  // cannot be read at all, so no look of the take runs. What is told to the receiver still goes.
  if method == axum::http::Method::GET && peers.reading_refused() {
    return (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(json!({ "code": "internal" }))).into_response();
  }

  match (method, path.as_str()) {
    (axum::http::Method::POST, "/questions") => opened(&peers, &body, bearer.as_deref()).await,
    (axum::http::Method::POST, "/leases") => {
      let id = body["itemId"].as_i64().unwrap_or_default();

      *peers.leased.lock().unwrap() = Some(id);
      peers.change(id, |item| {
        item["state"] = json!("leased");
        item["leaseId"] = json!(77);
      });

      (StatusCode::CREATED, axum::Json(json!({ "id": 77 }))).into_response()
    }
    (axum::http::Method::POST, "/instructions") => axum::Json(json!({ "id": 1 })).into_response(),
    (axum::http::Method::GET, _) if path.ends_with("/replies") => {
      let question = path["/questions/".len()..path.len() - "/replies".len()].parse().unwrap_or_default();

      axum::Json(peers.replies(question)).into_response()
    }
    (axum::http::Method::GET, _) if numbered(&path, "/questions/").is_some() => {
      let question = numbered(&path, "/questions/").unwrap_or_default();

      match peers.states.lock().unwrap().get(&question) {
        Some(state) => axum::Json(json!({ "id": question, "state": state })).into_response(),
        None => axum::Json(json!({ "id": 1 })).into_response(),
      }
    }
    // The queue list the minute pass reads: the global queue open and holding nothing.
    (axum::http::Method::GET, "/queues") => axum::Json(json!({
      "items": [{ "name": "todo", "state": "open", "holds": [] }],
      "more": false,
    }))
    .into_response(),
    // The open items as the minute pass reads them: every member it holds that stands open, whole.
    (axum::http::Method::GET, "/items") => {
      let mut open = peers
        .items
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, one)| one["state"] == "open")
        .map(|(_, one)| one.clone())
        .collect::<Vec<_>>();

      open.sort_by_key(|one| one["id"].as_i64().unwrap_or_default());

      axum::Json(json!({ "items": open, "more": false })).into_response()
    }
    (axum::http::Method::GET, _) if path.ends_with("/notes") => {
      let held = numbered(&path, "/items/")
        .and_then(|id| peers.notes.lock().unwrap().get(&id).cloned())
        .unwrap_or_default();

      axum::Json(json!({ "items": held })).into_response()
    }
    (axum::http::Method::GET, _) if path.ends_with("/work-order/tasks") => {
      let held = path
        .strip_prefix("/items/")
        .and_then(|rest| rest.strip_suffix("/work-order/tasks"))
        .and_then(|id| id.parse::<i64>().ok())
        .and_then(|id| peers.orders.lock().unwrap().get(&id).cloned());

      // Every step of a plan held for a launch stands waiting: no work of the job the launch would start has
      // reached any of them.
      match held {
        Some(order) => axum::Json(json!({
          "items": order["steps"].as_array().cloned().unwrap_or_default().iter().enumerate().map(|(at, step)| json!({
            "stage": at + 1,
            "title": step.as_str().or_else(|| step["text"].as_str()).unwrap_or_default(),
            "state": "waiting",
            "examined": true,
          })).collect::<Vec<_>>(),
        }))
        .into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    (axum::http::Method::GET, _) if path.ends_with("/work-order") => {
      let held = path
        .strip_prefix("/items/")
        .and_then(|rest| rest.strip_suffix("/work-order"))
        .and_then(|id| id.parse::<i64>().ok())
        .and_then(|id| peers.orders.lock().unwrap().get(&id).cloned());

      match held {
        Some(order) => axum::Json(order).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    (axum::http::Method::GET, _) if path.starts_with("/items/") => {
      let held = numbered(&path, "/items/").and_then(|id| peers.items.lock().unwrap().get(&id).cloned());

      match held {
        Some(item) => axum::Json(item).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    // The service's own rules, held to by reading the body as the service reads it: as its own type. `PATCH
    // /items` takes `ItemsRelabel`, where a label given null comes off and every other label stands, and answers
    // 200 with each item it would not change under `refused`. `PATCH /items/{itemId}` takes `ItemChange`, whose
    // `labels` are the whole set of them with text values only, so a merge sent there is no change the route reads
    // and is answered 400, and one whose values are text replaces every label the body does not name
    // (bmo-job's docs/api.md, 「items」). Neither rule is written out here, so a body shaped for the other road
    // cannot be waved through by a stand-in that guessed the rule.
    (axum::http::Method::PATCH, "/items") => {
      let asked = match serde_json::from_value::<ItemsRelabel>(body.clone()) {
        Ok(asked) if !asked.ids.is_empty() && !asked.labels.is_empty() => asked,
        _ => {
          return (StatusCode::BAD_REQUEST, axum::Json(json!({ "code": "bad-request" }))).into_response();
        }
      };
      let mut changed = Vec::new();
      let mut refused = Vec::new();

      for id in asked.ids {
        let mut held = peers.items.lock().unwrap();

        match held.get_mut(&id) {
          None => refused.push(json!({ "itemId": id, "code": "not-found", "error": "no such item" })),
          Some(one) => {
            let mut labels = one["labels"].as_object().cloned().unwrap_or_default();

            for (key, value) in &asked.labels {
              match value {
                None => labels.remove(key),
                Some(text) => labels.insert(key.clone(), json!(text)),
              };
            }

            one["labels"] = Value::Object(labels);
            changed.push(member(id, one));
          }
        }
      }

      axum::Json(json!({ "changed": changed, "refused": refused })).into_response()
    }
    (axum::http::Method::PATCH, _) if path.starts_with("/items/") => {
      let Some(id) = numbered(&path, "/items/") else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response();
      };

      let Ok(change) = serde_json::from_value::<ItemChange>(body.clone()) else {
        return (
          StatusCode::BAD_REQUEST,
          axum::Json(json!({ "code": "bad-request", "error": "the item route takes no such change" })),
        )
          .into_response();
      };

      if let Some(given) = change.labels {
        let mut held = peers.items.lock().unwrap();
        let one = held.entry(id).or_insert_with(|| json!({ "id": id }));

        // Replaced whole: every label the body does not name is gone.
        one["labels"] = serde_json::to_value(given).unwrap_or_default();
      }

      axum::Json(json!({ "id": id })).into_response()
    }
    (axum::http::Method::DELETE, _) if path.starts_with("/leases/") => {
      let renamed = *peers.renamed_in_lease.lock().unwrap();

      if let Some(id) = peers.leased.lock().unwrap().take() {
        peers.change(id, |item| {
          item["state"] = json!("open");
          item["leaseId"] = Value::Null;
          item["labels"]["wait-reason"] = json!("lease-released");

          if renamed {
            item["title"] = json!("renamed");
          }
        });
      }

      axum::Json(json!({})).into_response()
    }
    (axum::http::Method::GET, _) if path.ends_with("/private-room") => {
      axum::Json(json!({ "room": -700 })).into_response()
    }
    (axum::http::Method::GET, "/owners/project:3") => axum::Json(json!({ "room": "-300" })).into_response(),
    (axum::http::Method::GET, "/rooms/-300/answerers") => {
      axum::Json(json!({ "voice": "voice-3" })).into_response()
    }
    _ => axum::Json(json!({ "id": 1 })).into_response(),
  }
}

async fn stand(peers: &Peers) -> BTreeMap<String, String> {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().fallback(served).with_state(peers.clone());

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  [
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_TOKEN".to_owned(), DEPLOYMENT_TOKEN.to_owned()),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), SUPERVISORS_TOKEN.to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]
  .into()
}

// One ask standing open for `number` on `agent`, as the take would have written it.
async fn stand_an_ask(scratch: &Scratch, number: i64, agent: &str, question: i64) -> Ask {
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "asked_at", "told_at")
         VALUES ($1, $2, 'todo', $3, 'open', 0, 0)"#,
      vec![number.into(), agent.into(), question.into()],
    )
    .await;

  take::by_question(scratch.db(), question).await.expect("read").expect("the ask")
}

// A seat of the global place on a road, or with none where `road` is false.
async fn seat_row(scratch: &Scratch, name: &str, road: bool) {
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "place", "rest", "owner_account")
         VALUES ($1, 'coder', $2, $3, 1, 'todo', 0, $4)"#,
      vec![
        name.into(),
        road.then_some("claude-code").into(),
        road.then_some("claude-opus-5").into(),
        ACCOUNT.into(),
      ],
    )
    .await;
}

async fn counted(db: &DatabaseConnection, statement: &str) -> i64 {
  store::one(db, statement, vec![])
    .await
    .expect("read")
    .and_then(|row| row.try_get::<i64>("", "count").ok())
    .unwrap_or_default()
}

// One minute pass over the stand-in, on a front of the caller's own so its look's stall is read back from where
// that pass left it: no gate, and no node service to read the machine by.
async fn minute_pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<agency_server::control::Front>,
) -> Result<(), String> {
  agency_jobs::watches::queue_idle::pass(
    db,
    vars,
    &crate::support::gates::none(),
    std::path::Path::new("/nonexistent"),
    &peers::machines::NoMachines,
    front,
  )
  .await
}

/// What stands on `number` now: the state of the ask the take has open or kept for it, or `none` where it holds
/// nothing — an ask taken back is no longer standing, and what it held is free to be asked about.
async fn ask_state(db: &DatabaseConnection, number: i64) -> String {
  take::standing_asks(db)
    .await
    .expect("the asks")
    .into_iter()
    .find(|ask| ask.item == number)
    .map_or("none".to_owned(), |ask| ask.state)
}

fn ask_of(number: i64, agent: &str, state: &str) -> Ask {
  Ask {
    id: number,
    item: number,
    agent: agent.to_owned(),
    place: GLOBAL_PLACE.to_owned(),
    question: number * 10,
    state: state.to_owned(),
    why: (state == "refused").then(|| "the machine's room holds the launch".to_owned()),
    ..Ask::default()
  }
}

/// One ask standing kept for its block to pass, as the take would have left it.
async fn stand_kept(scratch: &Scratch, number: i64, agent: &str, question: i64, changed: i64) {
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "decision",
                                   "asked_at", "told_at", "answered_at", "item_changed")
         VALUES ($1, $2, 'todo', $3, 'pending', 'start', 0, 0, 1, $4)"#,
      vec![number.into(), agent.into(), question.into(), changed.into()],
    )
    .await;
}
