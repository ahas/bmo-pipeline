//! A pipeline apart across a restart, its own or agency's: it stands as its program beside agency's server, with
//! the answers to its sends and to the session reads that find one going scripted in front of that server,
//! everything else passed through to it.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agency_server::run_pickup::LET_GO;
use agency_server::send_keys::{KeptEnd, PREFIX};
use agent_session::SendEnd;
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use policy::resident_run::RESIDENT_RUN;
use policy::worker_words::WORKER_WORDS;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use super::sessions_over::{Prepared, prepared};
use crate::support::connections::Seat;
use crate::support::standing::{self, Standing};

pub(super) const TOKEN: &str = "secret";
const BOUND: Duration = Duration::from_secs(120);

// One send of a session, held until the test answers it.
pub(super) struct Sent {
  session: String,
  pub(super) body: Value,
  answer: oneshot::Sender<(StatusCode, Value)>,
}

impl Sent {
  fn prompt(&self) -> &str {
    self.body["prompt"].as_str().unwrap()
  }

  pub(super) fn answered(self, end: SendEnd) {
    let answer = KeptEnd::of(&self.session, "", &end).answer();

    let _ = self.answer.send((StatusCode::CREATED, answer));
  }
}

pub(super) fn done() -> SendEnd {
  SendEnd::answered("run", "All done.")
}

// The end agency keeps of a job's send it let go at its restart.
fn let_go(continues: Option<&str>) -> SendEnd {
  SendEnd {
    ending: Some(LET_GO.to_owned()),
    continues: continues.map(str::to_owned),
    ..SendEnd::failed("run", "no record names it", None)
  }
}

pub(super) struct Script {
  agency: String,
  starts: Mutex<Vec<Value>>,
  going: Mutex<Option<(String, String)>>,
  // Session starts wait on it, so a test writes what the first send finds before that send goes out.
  open: watch::Sender<bool>,
  sends: mpsc::UnboundedSender<Sent>,
  // The supply choices told to agency through this bridge, by the name each was told under. A slot ask passing
  // empties it: agency keeps each choice in its memory alone, and a restart inside a wait for a seat takes them
  // with it (docs/supply.md, 「Choosing a source as a run starts」).
  supply: Mutex<BTreeMap<String, Value>>,
  // What stood under those names as each session start came, the first start's look first.
  supply_at_start: Mutex<Vec<BTreeMap<String, Value>>>,
}

async fn through(State(script): State<Arc<Script>>, request: Request) -> Response {
  let (parts, body) = request.into_parts();
  let body = axum::body::to_bytes(body, 16 << 20).await.unwrap();
  let path: Vec<&str> = parts.uri.path().trim_start_matches('/').split('/').collect();
  let asked_a_seat = parts.method == Method::POST && path.as_slice() == ["slot-requests"];

  match (parts.method.as_str(), path.as_slice()) {
    ("POST", ["sessions"]) => {
      script.supply_at_start.lock().unwrap().push(script.supply.lock().unwrap().clone());
      let _ = script.open.subscribe().wait_for(|open| *open).await;
      script.starts.lock().unwrap().push(serde_json::from_slice(&body).unwrap());
    }
    ("POST", ["sessions", session, "messages"]) => {
      let (answer, answered) = oneshot::channel();
      let sent = Sent {
        session: (*session).to_owned(),
        body: serde_json::from_slice(&body).unwrap(),
        answer,
      };
      let _ = script.sends.send(sent);
      let Ok((status, said)) = answered.await else {
        return StatusCode::BAD_GATEWAY.into_response();
      };

      return (status, axum::Json(said)).into_response();
    }
    ("GET", ["sessions", session]) => {
      let going = script.going.lock().unwrap().clone();

      if let Some((_, run)) = going.filter(|(going, _)| going == session) {
        let member = json!({
          "id": session, "agentName": "helper", "scope": "role", "roomId": null, "provider": "p", "model": "m",
          "place": null, "generation": 1, "holder": null, "prefixChangeReason": null, "options": {},
          "runGoing": run,
        });

        return axum::Json(member).into_response();
      }
    }
    ("PUT", ["supply-choices", name]) => {
      script
        .supply
        .lock()
        .unwrap()
        .insert((*name).to_owned(), serde_json::from_slice(&body).unwrap());
    }
    _ => {}
  }

  let url = format!("{}{}", script.agency, parts.uri.path_and_query().map_or("/", |path| path.as_str()));
  let mut headers = parts.headers;

  headers.remove(header::HOST);
  headers.remove(header::CONTENT_LENGTH);

  let answer = reqwest::Client::new()
    .request(parts.method, url)
    .headers(headers)
    .body(body)
    .send()
    .await;
  let Ok(answer) = answer else { return StatusCode::BAD_GATEWAY.into_response() };

  if asked_a_seat {
    // The job waits on its seat now: agency restarting inside that wait leaves it holding no told choice.
    script.supply.lock().unwrap().clear();
  }

  let mut passed = Response::builder().status(answer.status());

  if let Some(kind) = answer.headers().get(header::CONTENT_TYPE) {
    passed = passed.header(header::CONTENT_TYPE, kind);
  }

  passed.body(Body::from_stream(answer.bytes_stream())).unwrap()
}

// A job launched by a pipeline apart, held before its first send goes out.
pub(super) struct Scene {
  pipeline: Option<Standing>,
  pub(super) agency: Standing,
  // The pipeline's own, and the front's before agency.
  pub(super) ports: (u16, u16),
  pub(super) script: Arc<Script>,
  sends: mpsc::UnboundedReceiver<Sent>,
  pub(super) job: i64,
  _relations: crate::support::relations::Stub,
  pub(super) prepared: Prepared,
}

impl Scene {
  pub(super) async fn new() -> Self {
    Self::on(false).await
  }

  // The scene with the worker role's order on a registration the test's person owns: its sends go out on that
  // road, and the supply chosen for them is the person's own model (docs/supply.md, 「Owned supply」).
  pub(super) async fn registered() -> Self {
    Self::on(true).await
  }

  async fn on(registered: bool) -> Self {
    let prepared = prepared().await;
    let relations = crate::support::relations::Stub::on(prepared.scratch.db(), &prepared.data).await;
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let routes = format!("http://127.0.0.1:{port}");
    let host = prepared.host.to_string_lossy().into_owned();
    let agency = standing::stand_server_seated(
      Seat::take_of(2),
      prepared.home.path(),
      &prepared.data,
      &prepared.scratch.address(),
      TOKEN,
      &[
        ("AGENCY_JOB_ROUTES", &routes),
        ("BMO_MCP_HOST_SOCKET", &host),
        ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer"),
      ],
    );

    if registered {
      // The registration the test's person owns, and the supervisor that orders the job standing on it: the
      // job's role names no road of its own, so its send follows its asker's road, and that road is then the
      // person's own model (docs/supply.md, 「Owned supply」).
      prepared
        .scratch
        .run(
          r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
                "thinking", "walked", "added_at", "keeps_research", "owner_account")
             VALUES ('flash-next', 'Flash Next', 'flash-next', 200000, 8000, 1, 0, 1, 0, $1)"#,
          vec![crate::support::rows::OWNER.into()],
        )
        .await;
      prepared
        .scratch
        .run(
          r#"INSERT INTO "registered_model_addresses" ("registration", "node", "position", "url", "key_owned")
             VALUES ('flash-next', 'n1', 1, 'http://[::1]:9/v1/chat/completions', 0)"#,
          vec![],
        )
        .await;
      // The scene's person has the provider of their own model on, which the prepared store leaves off, and
      // the gateway's key stands under the data root so the road reads as present on this machine.
      prepared
        .scratch
        .run(
          r#"INSERT INTO "settings" ("key", "value") VALUES ('provider_switch:registered', 'on')
             ON CONFLICT ("key") DO UPDATE SET "value" = 'on'"#,
          vec![],
        )
        .await;
      let key = prepared.data.join("env").join("llm-gateway.key");

      std::fs::create_dir_all(key.parent().unwrap()).unwrap();
      std::fs::write(&key, "a key\n").unwrap();
      std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    crate::support::rows::seated_on_order(prepared.scratch.db(), "worker").await;
    crate::support::grounds::own_seeded(prepared.scratch.db()).await;
    let harness: &[(&str, sea_orm::Value)] = if registered {
      &[("provider", "registered".into()), ("model", "flash-next".into())]
    } else {
      &[]
    };
    crate::support::rows::supervisor(prepared.scratch.db(), "harness", harness).await;

    let (sends, sent) = mpsc::unbounded_channel();
    let script = Arc::new(Script {
      agency: format!("http://127.0.0.1:{}", agency.port),
      starts: Mutex::default(),
      going: Mutex::default(),
      open: watch::Sender::new(false),
      sends,
      supply: Mutex::default(),
      supply_at_start: Mutex::default(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front = listener.local_addr().unwrap().port();
    let router = Router::new().fallback(through).with_state(script.clone());

    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let mut scene = Self {
      pipeline: None,
      agency,
      ports: (port, front),
      script,
      sends: sent,
      job: 0,
      _relations: relations,
      prepared,
    };

    scene.stand_pipeline().await;
    scene.launch().await;
    scene
  }

  // The pipeline ended where it stood, as a kill ends it, and started again.
  async fn stand_pipeline(&mut self) {
    self.pipeline = None;

    let (home, data) = (self.prepared.home.path().to_owned(), self.prepared.data.clone());
    let (store, ports) = (self.prepared.scratch.address(), self.ports);
    let host = self.prepared.host.to_string_lossy().into_owned();
    let pipeline = tokio::task::spawn_blocking(move || {
      let variables = [("BMO_MCP_HOST_SOCKET", host.as_str()), ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer")];

      standing::stand_pipeline(&home, &data, &store, TOKEN, ports, &variables)
    });

    self.pipeline = Some(pipeline.await.unwrap());
  }

  pub(super) async fn call(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> Value {
    let mut request = reqwest::Client::new()
      .request(method, format!("http://127.0.0.1:{}{path}", self.agency.port))
      .bearer_auth(TOKEN);

    if let Some(body) = body {
      request = request.json(&body);
    }

    request.send().await.unwrap().json().await.unwrap()
  }

  async fn launch(&mut self) {
    let item = json!({ "title": "A harmless item", "goal": "Answer that nothing is to be done." });
    let assignment = self
      .call(
        reqwest::Method::POST,
        "/assignments",
        Some(json!({ "itemId": 41, "holderName": "harness", "assigneeName": "helper", "item": item })),
      )
      .await;
    let job = self
      .call(
        reqwest::Method::POST,
        "/jobs",
        Some(json!({
          "assignmentId": assignment["id"], "itemId": 41, "leaseId": 1, "holderName": "harness", "item": item,
        })),
      )
      .await;

    self.job = job["id"].as_i64().unwrap_or_else(|| panic!("the job was not launched: {job}"));
  }

  // A word kept for the job, and the first send let out.
  async fn word_then_open(&self, word: &str) {
    self
      .prepared
      .scratch
      .run(
        r#"INSERT INTO "job_words" ("job_id", "text", "said_by", "said_at") VALUES ($1, $2, 'harness', 0)"#,
        vec![self.job.into(), word.into()],
      )
      .await;
    self.open();
  }

  pub(super) fn open(&self) {
    self.script.open.send_replace(true);
  }

  pub(super) async fn sent(&mut self) -> Sent {
    tokio::time::timeout(BOUND, self.sends.recv()).await.expect("a send was sent").unwrap()
  }

  // What the bridge had seen told of supply when the job's first session start came.
  pub(super) fn supply_at_start(&self) -> BTreeMap<String, Value> {
    self
      .script
      .supply_at_start
      .lock()
      .unwrap()
      .first()
      .cloned()
      .expect("the job started a session")
  }

  // The job gone to its review with the last send's answer, the words said into the send listed under it.
  async fn reviewed(&self) {
    let (state, report) = self.ended().await;

    assert_eq!(state, "reviewing", "{report}");
    assert!(report.starts_with("All done."), "{report}");
  }

  // The job once it no longer runs: its state and report.
  async fn ended(&self) -> (String, String) {
    tokio::time::timeout(BOUND, async {
      loop {
        let job = self.call(reqwest::Method::GET, &format!("/jobs/{}", self.job), None).await;
        let state = job["state"].as_str().unwrap_or_default();

        if !matches!(state, "starting" | "running" | "") {
          return (state.to_owned(), job["report"].as_str().unwrap_or_default().to_owned());
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
      }
    })
    .await
    .expect("the job ended")
  }

  async fn count(&self, query: &str, value: sea_orm::Value) -> i64 {
    self.prepared.scratch.count(query, vec![value]).await
  }

  // Whether the job's one kept word stands marked handed, and how often its log says a send carried it.
  async fn word(&self) -> (bool, i64) {
    let handed = self
      .count(
        r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = $1 AND "handed_at" IS NOT NULL"#,
        self.job.into(),
      )
      .await;
    let line = policy::fill_marks(&WORKER_WORDS.job.carried, &[("count", "1")]);
    let told = self.count(r#"SELECT COUNT(*) FROM "agent_log" WHERE "text" = $1"#, line.into()).await;

    (handed == 1, told)
  }
}

// The choice the send goes out on, told under both its names before its session opens: the seat was asked
// while agency held the choice, and its restart inside that wait took the memory of it, so the tell that the
// launch reads must come after the seat is given (docs/supply.md, 「Choosing a source as a run starts」).
async fn told_again_before_the_start(scene: &mut Scene, source: &str) {
  scene.open();
  scene.sent().await.answered(done());
  scene.reviewed().await;

  let worker: String = store::one(
    scene.prepared.scratch.db(),
    r#"SELECT "worker_name" FROM "jobs" WHERE "id" = $1"#,
    vec![scene.job.into()],
  )
  .await
  .expect("the job's row reads")
  .expect("the job stands")
  .try_get("", "worker_name")
  .expect("its checkout names itself");
  let told = scene.supply_at_start();

  assert_eq!(told.len(), 2, "the choice came under two names: {told:?}");
  let checkout = told.get(&worker).expect("the choice told under the checkout's name");
  let job = told.get(&format!("job:{}", scene.job)).expect("the choice told under the job's name");

  assert_eq!(checkout["source"]["kind"], source, "{checkout}");
  assert_eq!(
    checkout["account"],
    Value::from(crate::support::rows::OWNER),
    "the choice is the owner's"
  );
  assert_eq!(job, checkout, "both names carry the same choice");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_after_agency_restarted_while_the_job_waited_for_a_seat_tells_its_supply_again() {
  let mut scene = Scene::new().await;

  told_again_before_the_start(&mut scene, "personal").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_on_a_model_the_person_owns_after_agency_restarted_while_the_job_waited_for_a_seat_tells_its_supply_again()
 {
  let mut scene = Scene::registered().await;

  told_again_before_the_start(&mut scene, "owned").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_waited_on_again_marks_the_words_it_carried_delivered() {
  let mut scene = Scene::new().await;

  scene.word_then_open("Also say hello.").await;

  let first = scene.sent().await;

  assert!(first.prompt().contains("Also say hello."), "{}", first.prompt());

  let run = first.body["name"].as_str().unwrap().to_owned();
  *scene.script.going.lock().unwrap() = Some((first.session.clone(), run));
  scene.stand_pipeline().await;

  let again = scene.sent().await;

  assert_eq!((&again.session, &again.body["key"]), (&first.session, &first.body["key"]));
  again.answered(done());

  scene.reviewed().await;
  assert_eq!(scene.word().await, (true, 1), "as a send that answered leaves them");
  assert_eq!(
    scene
      .count(
        r#"SELECT COUNT(*) FROM "settings" WHERE "key" = $1"#,
        format!("job-words-carried:{}", scene.job).into()
      )
      .await,
    0
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_agency_let_go_goes_out_again_on_the_session_its_program_worked_in() {
  let mut scene = Scene::new().await;

  scene.open();
  scene.sent().await.answered(let_go(Some("prog-1")));

  let again = scene.sent().await;

  assert!(again.prompt().starts_with(&RESIDENT_RUN.resumed_words), "{}", again.prompt());
  assert_eq!(scene.script.starts.lock().unwrap().last().unwrap()["continues"], "prog-1");
  again.answered(done());

  scene.reviewed().await;
  assert_eq!(
    scene
      .count(
        r#"SELECT COUNT(*) FROM "agent_log" WHERE "job_id" = $1 AND "text" = 'agency restarted before this job''s send went out, so the job is launched again from what its row keeps.'"#,
        scene.job.into(),
      )
      .await,
    1
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_let_go_while_the_pipeline_was_away_goes_out_again_with_the_words_no_program_took() {
  let mut scene = Scene::new().await;

  scene.word_then_open("Also say hello.").await;

  let first = scene.sent().await;
  let key = first.body["key"].as_str().unwrap().to_owned();
  let kept = KeptEnd::of(&first.session, &key, &let_go(None));

  scene.pipeline = None;
  scene
    .prepared
    .scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ($1, $2)"#,
      vec![
        format!("{PREFIX}{}:{key}", first.session).into(),
        serde_json::to_string(&kept).unwrap().into(),
      ],
    )
    .await;
  scene.stand_pipeline().await;

  let attached = scene.sent().await;

  assert_eq!(attached.body["key"], key.as_str(), "the send is repeated under its key");
  attached.answered(let_go(None));

  let again = scene.sent().await;

  assert_ne!(again.session, first.session, "the job goes out on a session of its own");
  assert!(again.prompt().contains("Also say hello."), "{}", again.prompt());
  again.answered(done());

  scene.reviewed().await;
  assert_eq!(scene.word().await, (true, 1), "the send that carried them to its end marked them");
}
