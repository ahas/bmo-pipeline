//! The account service's relations as a test stands them: an HTTP stand-in on the routes agency calls
//! (`/relations/check`, `/relations/checks`, `PUT` and `DELETE /relations`), named to a data root through its
//! `env/web.env`. It keeps the tuples written to it, and answers beside them the owner relation of every row the
//! test's store files under an account or a unit, so it stands in step with the store as a reconciled service does.
//! `owner` and `admin` hold `editor` and `viewer`, a platform administrator holds `admin`, `editor` and `viewer` on
//! every object, and a unit's relation reaches each account written `member` of the unit.
//! A test whose account service answers other routes too serves them beside the relations on one port
//! (`Stub::serving`). It is spawned on the test's runtime and goes with it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use agency_server::relations::{PLATFORM, Relation, Relations, Subject, Tuple};
use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{post, put};
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

/// The key agency holds in a data root a stand-in is named to, where the test made none.
const AGENCY_KEY: &str = "agency-test-key";

/// The token the stand-in takes, unless the test names its own.
const TOKEN: &str = "relations-token";

/// A stand-in for the account service's relations.
#[derive(Clone)]
pub struct Stub {
  pub address: String,
  state: Shared,
}

#[derive(Clone)]
struct Shared {
  written: Arc<Mutex<BTreeSet<Tuple>>>,
  db: Option<DatabaseConnection>,
  answering: Arc<Mutex<bool>>,
  token: String,
  /// The keys the stand-in knows, each the namespace it belongs to.
  keys: Arc<Mutex<BTreeMap<String, String>>>,
  /// What a caller was granted by its declaration or by the test: the unit, the relation and the object.
  granted: Arc<Mutex<BTreeSet<(String, String, String)>>>,
  /// The declarations made, each with the key it came under, and whether the stand-in refuses them.
  declared: Arc<Mutex<Vec<(String, Value)>>>,
  refusing_declarations: Arc<Mutex<bool>>,
}

impl Stub {
  /// A stand-in answering from the tuples written alone.
  pub async fn new() -> Self {
    Self::serve(None, TOKEN, axum::Router::new()).await
  }

  /// A stand-in answering the store's owner relations beside the tuples written, named to `data` in its
  /// `env/web.env`.
  pub async fn on(db: &DatabaseConnection, data: &Path) -> Self {
    let stub = Self::serve(Some(db.clone()), TOKEN, axum::Router::new()).await;

    stub.name_to(data);
    stub
  }

  /// A stand-in answering the store's owner relations behind `token`, with the test's own `routes` of the account
  /// service on the same port; the test names its address where its ground reads the service's.
  pub async fn serving(db: &DatabaseConnection, token: &str, routes: axum::Router) -> Self {
    Self::serve(Some(db.clone()), token, routes).await
  }

  async fn serve(db: Option<DatabaseConnection>, token: &str, routes: axum::Router) -> Self {
    let state = Shared {
      written: Arc::default(),
      db,
      answering: Arc::new(Mutex::new(true)),
      token: token.to_owned(),
      keys: Arc::default(),
      granted: Arc::default(),
      declared: Arc::default(),
      refusing_declarations: Arc::default(),
    };
    let app = axum::Router::new()
      .route("/relations/check", post(check))
      .route("/relations/checks", post(checks))
      .route("/relations", put(write).delete(remove))
      .route("/relations/designed", put(declare))
      .route("/callers/check", post(caller_check))
      .with_state(state.clone())
      .merge(routes);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());

    tokio::spawn(async move { axum::serve(listener, app).await });

    Self { address, state }
  }

  /// The variables naming the stand-in as the account service.
  pub fn variables(&self) -> Vec<(String, String)> {
    vec![
      ("WEB_ADDRESS".to_owned(), self.address.clone()),
      ("WEB_TOKEN".to_owned(), self.state.token.clone()),
    ]
  }

  /// A client of the stand-in, as agency's code reaches the account service.
  pub fn relations(&self) -> Relations {
    Relations::new(tool_call::account_service::AccountService {
      address: self.address.clone(),
      token: self.state.token.clone(),
      ..Default::default()
    })
  }

  /// The stand-in named as the account service in `data`'s `env/web.env`, as a deployment's account service stands
  /// once agency has declared its design: agency holds a key, which the stand-in knows, and the platform's supply and
  /// secret space (`agency/supply:platform`, `agency/secret-space:platform`) as `relations.toml` gives them.
  pub fn name_to(&self, data: &Path) {
    self.name_variables(data);

    let file = data.join("env/identity/agency.token");

    if !file.exists() {
      std::fs::create_dir_all(file.parent().unwrap()).unwrap();
      std::fs::write(&file, format!("{AGENCY_KEY}\n")).unwrap();
    }

    let key = std::fs::read_to_string(&file).unwrap().trim().to_owned();

    self.key(&key, "agency");
    self.allow("agency", "viewer", "agency/supply:platform");
    self.allow("agency", "viewer", "agency/secret-space:platform");
  }

  /// The stand-in named as the account service in `data`'s `env/web.env` and nothing more: no key of agency's, so no
  /// row of its design stands.
  pub fn name_variables(&self, data: &Path) {
    let file = data.join("env/web.env");
    let kept: Vec<String> = std::fs::read_to_string(&file)
      .unwrap_or_default()
      .lines()
      .filter(|line| !line.starts_with("WEB_ADDRESS=") && !line.starts_with("WEB_TOKEN="))
      .map(str::to_owned)
      .collect();
    let lines: Vec<String> = kept
      .into_iter()
      .chain(self.variables().into_iter().map(|(name, value)| format!("{name}={value}")))
      .collect();

    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, lines.join("\n") + "\n").unwrap();
  }

  /// A person granted `admin` on the platform.
  pub fn admin(&self, user: i64) -> &Self {
    self.grant(Tuple::admin(user))
  }

  /// A tuple written as a call to the service would write it.
  pub fn grant(&self, tuple: Tuple) -> &Self {
    self.state.written.lock().unwrap().insert(tuple);
    self
  }

  /// The tuples written to it, by a test or by agency.
  pub fn written(&self) -> BTreeSet<Tuple> {
    self.state.written.lock().unwrap().clone()
  }

  /// A key of the unit `namespace`, which the stand-in knows from now on.
  pub fn key(&self, key: &str, namespace: &str) -> &Self {
    self.state.keys.lock().unwrap().insert(key.to_owned(), namespace.to_owned());
    self
  }

  /// A relation the unit `namespace` holds on `object`, as its declaration would give it.
  pub fn allow(&self, namespace: &str, relation: &str, object: &str) -> &Self {
    self.state.granted.lock().unwrap().insert((
      namespace.to_owned(),
      relation.to_owned(),
      object.to_owned(),
    ));
    self
  }

  /// The relations declared, as the lines of each declaration with the key it came under.
  pub fn declared(&self) -> Vec<(String, Value)> {
    self.state.declared.lock().unwrap().clone()
  }

  /// Whether the stand-in refuses a declaration 400, as it does a line it does not take.
  pub fn refusing_declarations(&self, refusing: bool) {
    *self.state.refusing_declarations.lock().unwrap() = refusing;
  }

  /// Whether the stand-in answers; one that does not answers every call 503.
  pub fn answering(&self, answering: bool) {
    *self.state.answering.lock().unwrap() = answering;
  }
}

fn authorised(state: &Shared, headers: &HeaderMap) -> Result<(), StatusCode> {
  if !*state.answering.lock().unwrap() {
    return Err(StatusCode::SERVICE_UNAVAILABLE);
  }

  match headers.get("authorization").and_then(|value| value.to_str().ok()) {
    Some(value) if value == format!("Bearer {}", state.token) => Ok(()),
    _ => Err(StatusCode::UNAUTHORIZED),
  }
}

fn tuple_of(body: &Value) -> Option<Tuple> {
  let subject = match body["subject"].as_str()?.split_once(':')? {
    ("user", id) => Subject::User(id.parse().ok()?),
    ("unit", id) => Subject::Unit(id.parse().ok()?),
    ("system", "root") => Subject::System,
    ("service", "github") => Subject::Service("github"),
    ("agency/run", id) => Subject::Run(id.parse().ok()?),
    _ => return None,
  };
  let relation = match body["relation"].as_str()? {
    "owner" => Relation::Owner,
    "member" => Relation::Member,
    "viewer" => Relation::Viewer,
    "editor" => Relation::Editor,
    "admin" => Relation::Admin,
    "act_for" => Relation::ActFor,
    _ => return None,
  };

  Some(Tuple::new(subject, relation, body["object"].as_str()?))
}

// Every tuple standing: those written and the store's owner relations.
async fn standing(state: &Shared) -> BTreeSet<Tuple> {
  let mut all = state.written.lock().unwrap().clone();

  if let Some(db) = &state.db {
    all.extend(agency_server::relations::owned(db).await.unwrap_or_default());
  }

  all
}

// Whether `asked` holds among `all`: written as it is, implied by `owner` or `admin` on the object, held by a unit
// the subject is a member of, or, on an object of a service, `admin`, `editor` or `viewer` held by a platform
// administrator, who governs every object as the account service's rules say.
fn holds(all: &BTreeSet<Tuple>, asked: &Tuple) -> bool {
  let direct = |subject: Subject| {
    all.contains(&Tuple::new(subject, asked.relation, asked.object.clone()))
      || matches!(asked.relation, Relation::Editor | Relation::Viewer)
        && [Relation::Owner, Relation::Admin]
          .iter()
          .any(|implying| all.contains(&Tuple::new(subject, *implying, asked.object.clone())))
  };
  let governs = asked.object != PLATFORM
    && matches!(asked.relation, Relation::Admin | Relation::Editor | Relation::Viewer)
    && matches!(asked.subject, Subject::User(_))
    && all.contains(&Tuple::new(asked.subject, Relation::Admin, PLATFORM));

  governs
    || direct(asked.subject)
    || all.iter().any(|tuple| {
      tuple.subject == asked.subject
        && tuple.relation == Relation::Member
        && tuple
          .object
          .strip_prefix("unit:")
          .and_then(|id| id.parse().ok())
          .is_some_and(|unit| direct(Subject::Unit(unit)))
    })
}

async fn check(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
  authorised(&state, &headers)?;

  let asked = tuple_of(&body).ok_or(StatusCode::BAD_REQUEST)?;

  // A service's relation is what a declaration or the test granted it.
  let granted = match asked.subject {
    Subject::Service(name) => caller_holds(&state, name, asked.relation.name(), &asked.object),
    _ => false,
  };

  Ok(Json(json!({ "allowed": granted || holds(&standing(&state).await, &asked) })))
}

async fn checks(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
  authorised(&state, &headers)?;

  let asked: Vec<Tuple> = body["checks"]
    .as_array()
    .ok_or(StatusCode::BAD_REQUEST)?
    .iter()
    .map(tuple_of)
    .collect::<Option<_>>()
    .ok_or(StatusCode::BAD_REQUEST)?;
  let all = standing(&state).await;

  Ok(Json(
    json!({ "allowed": asked.iter().map(|tuple| holds(&all, tuple)).collect::<Vec<_>>() }),
  ))
}

async fn write(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
  authorised(&state, &headers)?;
  state.written.lock().unwrap().insert(tuple_of(&body).ok_or(StatusCode::BAD_REQUEST)?);

  Ok(Json(json!({})))
}

async fn remove(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
  authorised(&state, &headers)?;
  state.written.lock().unwrap().remove(&tuple_of(&body).ok_or(StatusCode::BAD_REQUEST)?);

  Ok(Json(json!({})))
}

// `PUT /relations/designed`: the unit's declaration, taken under a key the stand-in knows.
async fn declare(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
  authorised(&state, &headers)?;

  let key = headers
    .get("caller-key")
    .and_then(|value| value.to_str().ok())
    .ok_or(StatusCode::UNAUTHORIZED)?;
  let namespace = state.keys.lock().unwrap().get(key).cloned().ok_or(StatusCode::UNAUTHORIZED)?;

  if *state.refusing_declarations.lock().unwrap() {
    return Err(StatusCode::BAD_REQUEST);
  }

  let lines = body["relations"].as_array().cloned().unwrap_or_default();

  for line in &lines {
    let (Some(subject), Some(relation), Some(object)) =
      (line["subject"].as_str(), line["relation"].as_str(), line["object"].as_str())
    else {
      return Err(StatusCode::BAD_REQUEST);
    };

    if let Some(caller) = subject.strip_prefix("service:") {
      state
        .granted
        .lock()
        .unwrap()
        .insert((caller.to_owned(), relation.to_owned(), object.to_owned()));
    }
  }

  state.declared.lock().unwrap().push((namespace, body));

  Ok(StatusCode::NO_CONTENT)
}

// Whether the unit holds `relation` on `object`: given on the object or on its whole kind, `editor` holding `viewer`.
fn caller_holds(state: &Shared, caller: &str, relation: &str, object: &str) -> bool {
  let kind = object.rsplit_once(':').map(|(kind, _)| format!("{kind}:*"));
  let given = |wanted: &str| {
    state.granted.lock().unwrap().iter().any(|(unit, held, on)| {
      unit == caller && held == wanted && (on == object || kind.as_deref() == Some(on.as_str()))
    })
  };

  given(relation) || relation == "viewer" && given("editor")
}

// `POST /callers/check`: the unit a key belongs to, and whether it holds what was asked.
async fn caller_check(
  State(state): State<Shared>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
  authorised(&state, &headers)?;

  let caller = body["key"].as_str().and_then(|key| state.keys.lock().unwrap().get(key).cloned());
  let holds = match (&caller, body["relation"].as_str(), body["object"].as_str()) {
    (Some(caller), Some(relation), Some(object)) => caller_holds(&state, caller, relation, object),
    _ => false,
  };

  Ok(Json(json!({ "caller": caller, "holds": holds })))
}
