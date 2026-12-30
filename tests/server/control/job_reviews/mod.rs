//! A job's review (docs/job-review.md): an answered send puts the job under review rather than ending it, its
//! checkout and lease kept; the investigation and the implementation, which name no examiner, running on to the
//! stage behind them with their reports — the verification given the change's diff beside the implementation's —
//! and nothing told to the orderer; the orderer's moves refused where they do not fit — no send, a job not
//! under review,
//! the owner asked before the ceiling; a report examined by its one check and ended on its verdict, a job of one
//! stage ending once that check passes, a job of several going on to its next stage, even once its close merged
//! its commit, and the stage a plan marks for the live system held while its item still waits to go live and
//! handed by the pass that reads the deployment — handed once, standing at its own stage, whether the deployment
//! finished before the examination reached it or after, and going on from its own report rather than being handed
//! again; a job standing at a check the policy holds not passed over as it stands; a move's
//! answer read through the agency's own client while the job stays under review; and a rejection counted, its
//! round moved on and its rework turned out; the owner asked once for one question, an escalation made again taking the question that
//! waits, which stays open until a reply settles it; and the seat a job holds kept through its review and across
//! a restart, so its next stage runs on its agent before a job waiting for that agent starts.

mod checks;
mod close;
mod diffs;
mod moves;
mod parts;
mod questions;
mod resumed;
mod review_nodes;
mod rework;
mod run_on;
mod said;
mod seats;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use agency_jobs::control::work;
use agency_server::Service;
use agency_server::config::Config;

use agency_jobs::watches::job_events::{CURSOR_KEY, QUESTION_OWED};
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::{Asked, Wanted};
use agency_server::outbox::{owed, restarted, send_due};
use agency_server::places::Ground;
use agency_server::queue::settings;
use harness_providers::Machine;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};

use crate::support::access::{call, front};
use crate::support::grounds::{deepseek_balance, let_in_seat, seeded, seeded_with};
use crate::support::peers::{Peers, item, stand};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;

// The pass with no gate deployed, so a word for a job goes as written. The front stands on a home of the pass's
// own, taken down with it: an ask's answer is carried across the server's own boundary.
pub(super) async fn pass(
  db: &sea_orm::DatabaseConnection,
  vars: &std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  agency_jobs::watches::job_events::pass(db, vars, &crate::support::gates::none(), &front).await
}

pub(super) fn ground(scratch: &Scratch, home: &std::path::Path) -> Arc<Ground> {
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

  Arc::new(Ground::new(&service, &machine, None))
}

// A ground naming the stand-in as its job service and its receiver, with the stand-in and its settings.
pub(in crate::server::control) async fn ground_on_peers(
  scratch: &Scratch,
  home: &std::path::Path,
) -> (Arc<Ground>, Peers, BTreeMap<String, String>) {
  let (peers, vars) = stand().await;

  let service = Service::new(scratch.db().clone(), Config::read(|_| None).unwrap());
  let env = [
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
  ]
  .into_iter()
  .chain(vars.clone());
  let ground = Arc::new(Ground::new(&service, &Machine::with_env(env, home.join("data")), None));

  (ground, peers, vars)
}

// The send the job's row owes and the words it carries, and what it stands held for: a pass that is refused
// moves none of them.
pub(super) async fn owed_send(scratch: &Scratch, job: i64) -> Value {
  let row = store::one(
    scratch.db(),
    r#"SELECT "review_step" AS "t", "owed_words" AS "w", "held_for" AS "h" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap();
  match row {
    Some(row) => json!([
      row.try_get::<Option<String>>("", "t").ok().flatten(),
      row.try_get::<Option<String>>("", "w").ok().flatten(),
      row.try_get::<Option<String>>("", "h").ok().flatten()
    ]),
    None => Value::Null,
  }
}

// What the job's row keeps as the checks owed once the change is live that the word running a stage on named.
pub(super) async fn kept_checks(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_live_checks" AS "c" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "c").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

// What the job's row keeps as its plan, which a pass writes from the plan it read.
pub(super) async fn kept(scratch: &Scratch, job: i64) -> Value {
  let kept = store::one(
    scratch.db(),
    r#"SELECT "review_stages" AS "s" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten())
  .unwrap_or_default();

  serde_json::from_str(&kept).unwrap_or(Value::Null)
}

// The plan every job runs in, as the policy names its stages' words.
pub(super) static RUNNING: std::sync::LazyLock<std::sync::Arc<policy::job_review::Pipeline>> =
  std::sync::LazyLock::new(agency_jobs::pipeline_graph::default);

pub(super) fn fixed_plan() -> Vec<&'static str> {
  RUNNING.node.iter().map(|node| node.instruction.as_str()).collect()
}

// A repository's checkout with one running job on an item in `stages` stages, its assignment running.
// A job running on `worker`: given no stages, at the implementation stage of the plan every item runs in, which
// runs on on its send's word that the step is done; given stages, at the first of them. A test of the verifier's
// ruling or the close names its stage with `running_at`.
pub(super) async fn running(scratch: &Scratch, worker: &str, job: i64, item: i64, stages: &[&str]) {
  let fixed = fixed_plan();
  let (stages, stage): (&[&str], i64) = if stages.is_empty() {
    (&fixed, i64::try_from(fixed.len()).unwrap_or(1).clamp(1, 2))
  } else {
    (stages, 1)
  };

  running_at(scratch, worker, job, item, stages, stage).await;
}

// The same, at `stage`, counted from 1.
pub(in crate::server::control) async fn running_at(
  scratch: &Scratch,
  worker: &str,
  job: i64,
  item: i64,
  stages: &[&str],
  stage: i64,
) {
  let now = now_ms();

  repository(scratch.db(), worker, &format!("/checkouts/{worker}"), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', $3, 'running', $4, $4)"#,
      vec![job.into(), item.into(), worker.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_step")
         VALUES ($1, $2, 0, 'harness', $1, $3, 'running', $4, 'work', $5, $6, 'work')"#,
      vec![
        job.into(),
        item.into(),
        worker.into(),
        now.into(),
        serde_json::to_string(stages).unwrap().into(),
        stage.into(),
      ],
    )
    .await;
}

pub(super) async fn read(port: u16, job: i64) -> Value {
  call(port, reqwest::Method::GET, &format!("/jobs/{job}"), None).await.1
}

// What the job's review holds itself to be waiting on, as its row keeps it.
pub(super) async fn waits(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_waits" AS "w" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "w").ok().flatten())
  .map(Value::from)
  .unwrap_or(Value::Null)
}

// Where the job's row says its review stands: the stage under way, what the review waits on, and the kind of send
// it has going out.
pub(super) async fn stands(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_stage" AS "stage", "review_waits" AS "waits", "review_step" AS "step"
         FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .map(|row| {
    json!({
      "stage": row.try_get::<Option<i64>>("", "stage").unwrap(),
      "waits": row.try_get::<Option<String>>("", "waits").unwrap(),
      "step": row.try_get::<Option<String>>("", "step").unwrap(),
    })
  })
  .unwrap_or(Value::Null)
}

// What the job's row keeps as each stage's own seat, by the stage's number, or null where it keeps none.
pub(super) async fn taken(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "stage_taken" AS "t" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "t").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

pub(super) async fn review(
  port: u16,
  agent: &str,
  job: i64,
  action: &str,
  text: Option<&str>,
) -> (u16, Value) {
  call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({ "agentName": agent, "jobId": job, "action": action, "text": text })),
  )
  .await
}

// The seat of the agent a job's send was let in on, standing let in as a job's slot request does.
pub(in crate::server::control) async fn seated(scratch: &Scratch, job: i64) {
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ($1, $1, $2, 'job', 'coder', '/checkouts/', 'deepseek', 'deepseek-flash', '', 1, 'active', 0,
           'foreground', 'coder-05')"#,
      vec![format!("seat-{job}").into(), format!("job-{job}").into()],
    )
    .await;
}

pub(super) async fn seat_state(scratch: &Scratch, job: i64) -> i64 {
  scratch
    .count(
      r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = $1 AND "state" = 'active'"#,
      vec![format!("job-{job}").into()],
    )
    .await
}

// Waits until the job stands in `state`, however its send comes to it.
pub(super) async fn until_state(port: u16, job: i64, state: &str) -> Value {
  for _ in 0..200 {
    let member = read(port, job).await;

    if member["state"] == state {
      return member;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("job {job} never stood {state}: {}", read(port, job).await);
}

// A job that stopped at `stage` of the fixed plan, and the job resumed from it, still `starting`.
pub(super) async fn stopped_and_resumed(
  scratch: &Scratch,
  stopped: i64,
  resumed: i64,
  item: i64,
  stage: i64,
) {
  let now = now_ms();

  repository(scratch.db(), "worker-r", "/checkouts/worker-r", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "review_stages", "review_stage", "review_finding")
         VALUES ($1, $2, 0, 'harness', $1, 'worker-r', 'stopped', $3, '# Mend the guard', 'worker-01', $4, $5,
                 'The guard reads the old field.')"#,
      vec![
        stopped.into(),
        item.into(),
        now.into(),
        serde_json::to_string(&fixed_plan()).unwrap().into(),
        stage.into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES ($1, $2, 0, 'harness', $1, 'worker-r', 'starting', $3, '# Mend the guard', 'worker-01', $4)"#,
      vec![resumed.into(), item.into(), now.into(), stopped.into()],
    )
    .await;
}

// One entry of an item's review record, written under the ref of the job `job` whose review kept it.
#[allow(clippy::too_many_arguments)]
pub(super) fn push_review(
  peers: &Peers,
  item: i64,
  job: i64,
  kind: &str,
  stage: i64,
  actor: &str,
  labels: Value,
  body: &str,
) {
  let mut held = peers.lock().unwrap();
  let entries = held.reviews.entry(item).or_default();
  let at = entries.len() as i64 + 1;

  entries.push(json!({
    "id": at, "itemId": item, "kind": kind, "body": body, "actorName": actor,
    "ref": format!("job:{job}"), "stage": stage, "round": at, "labels": labels,
  }));
}

// The verifier's failed verdict, already the whole instruction the implementation was handed on.
pub(super) const VERIFIER_REJECTION: &str = "The verifier checked the change and it does not pass:\n\n\
The guard test is missing.\n\nMend what it found in this checkout, commit every change, and end this send with \
your report naming the commits.";

// A checkout of the repository `name`, standing on `work/<item>` with one commit adding a file of `lines` lines of
// about a hundred bytes each, the first and last line carrying `name`.
pub(super) async fn changed_repository(
  scratch: &Scratch,
  home: &std::path::Path,
  name: &str,
  item: i64,
  lines: usize,
) -> String {
  use crate::support::git::{at, git};

  if store::one(
    scratch.db(),
    r#"SELECT 1 AS "one" FROM "repositories" WHERE "name" = $1"#,
    vec![name.into()],
  )
  .await
  .unwrap()
  .is_none()
  {
    repository(scratch.db(), name, &format!("/checkouts/{name}"), &[]).await;
  }

  let base = checkout_of(scratch, home, name, false, false).await;
  let pad = "x".repeat(70);
  let body: String = (0..lines)
    .map(|at| match at {
      0 => format!("first {name} {pad}\n"),
      last if last + 1 == lines => format!("last {name} {pad}\n"),
      middle => format!("line {middle:07} {pad}\n"),
    })
    .collect();

  git(&["-C", &at(std::path::Path::new(&base)), "checkout", "-q", "-b", &format!("work/{item}")]);
  std::fs::write(std::path::Path::new(&base).join("big.txt"), body).unwrap();
  git(&["-C", &base, "add", "big.txt"]);
  git(&["-C", &base, "commit", "-q", "-m", "work"]);

  base
}

pub(super) fn change_files(ground: &Ground, worker: &str, item: i64) -> std::path::PathBuf {
  agency_server::places::dev::item_scratches(ground, worker)
    .join(item.to_string())
    .join("change")
}

// One send's ask of a job's seat, as the job's send asks it: under the job's owner, at its checkout, naming the
// one agent its item names.
pub(super) fn send_ask(job: i64, send: i64, agent: &str) -> Asked<'_> {
  Asked {
    request_key: format!("job-{job}-{send}-1"),
    owner: format!("{}{job}", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/seated"),
      fixed: None,
      agent: Some(agent),
    },
    ..Asked::default()
  }
}

// A model of the registry under `name`, placed at an address, which a seat on it needs to be usable.
pub(super) async fn registered(scratch: &Scratch, name: &str) {
  scratch
    .run(
      r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
            "thinking", "walked", "added_at", "keeps_research", "languages")
         VALUES ($1, $1, 'served', 200000, 8000, 1, 1, 1, 0, '["English"]')"#,
      vec![name.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "registered_model_addresses" ("registration", "node", "position", "url", "key_owned")
         VALUES ($1, 'n1', 1, 'http://[::1]:9/v1/chat/completions', 0)"#,
      vec![name.into()],
    )
    .await;
}

// A job at its implementation stage, which names `agent` for its seat, on the first of the coder agents the test
// registers; the other agents of the role it registers are `others`, each given as its name and whether it is on.
pub(super) async fn seated_at_implementation(
  scratch: &Scratch,
  job: i64,
  item: i64,
  agent: &str,
  others: &[(&str, bool)],
) {
  registered(scratch, "example-one").await;

  for (name, on) in others {
    scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "rest")
           VALUES ($1, 'coder', 'registered', 'example-one', $2, 0)"#,
        vec![(*name).into(), i64::from(*on).into()],
      )
      .await;
  }

  running(scratch, "worker-gone", job, item, &["one", "two", "three"]).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": agent, "model": null, "role": "coder" },
      "verification": { "agent": null, "model": null, "role": "verifier" }
    }
  });

  scratch
    .run(
      &format!(
        r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
             "stage_seats" = $2, "item_agent" = 'scout-01', "role" = 'scout',
             "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = {job}"#
      ),
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;
}

// The agent the job's stage seats name for the stage `key`.
pub(super) async fn stage_agent(scratch: &Scratch, job: i64, key: &str) -> Option<String> {
  let row =
    store::one(scratch.db(), r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
      .await
      .unwrap()
      .unwrap();
  let seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  seats["stages"][key]["agent"].as_str().map(str::to_owned)
}

pub(super) async fn item_agent(scratch: &Scratch, job: i64) -> Option<String> {
  store::one(scratch.db(), r#"SELECT "item_agent" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .unwrap()
    .unwrap()
    .try_get::<Option<String>>("", "item_agent")
    .unwrap()
}

// The job's send carried to its end on a stand-in that answers it.
pub(super) async fn carried_once(ground: Arc<Ground>, job: i64) {
  work::carry_review_send(
    ground,
    Some(StandIn::answering(&[("The stage is done.", "s-1")])),
    job,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;
}

// The stage wait record kept for a job's stage, none where none stands.
pub(super) async fn stage_wait(scratch: &Scratch, job: i64, key: &str) -> Option<Value> {
  let text = settings::get(scratch.db(), &format!("stage_seat_wait:{job}:{key}")).await.unwrap()?;

  Some(serde_json::from_str(&text).unwrap())
}

// Waits until the job's stage wait stands, and answers its record.
pub(super) async fn wait_written(scratch: &Scratch, job: i64, key: &str) -> Value {
  tokio::time::timeout(Duration::from_secs(30), async {
    loop {
      if let Some(wait) = stage_wait(scratch, job, key).await {
        return wait;
      }

      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the stage waits for its supervisor")
}

// The supervisor names `agent` for the job's stage `key`, as a move writes its kept stage seats.
pub(super) async fn name_stage(scratch: &Scratch, job: i64, key: &str, agent: &str) {
  let row =
    store::one(scratch.db(), r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
      .await
      .unwrap()
      .unwrap();
  let mut seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  seats["stages"][key]["agent"] = json!(agent);
  seats["named"] = json!([key]);

  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" = $2 WHERE "id" = $1"#,
      vec![job.into(), seats.to_string().into()],
    )
    .await;
}

// A job's send asking for a seat of its role, on the road its send goes out on; `agent` names the one seat it
// asks for alone where it names one (docs/role-agents.md, 「Which agent a run takes」).
pub(super) fn stage_ask<'a>(job: i64, agent: Option<&'a str>) -> Asked<'a> {
  Asked {
    request_key: format!("job-{job}-stage"),
    owner: format!("{}{job}", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/seated"),
      fixed: Some(agency_server::order::Entry {
        provider: "deepseek".into(),
        account: None,
        model: "deepseek-flash".into(),
        effort: None,
        thinking: None,
        thinking_budget: None,
        answer_tokens: None,
        advisor: None,
        subagent_model: None,
      }),
      agent,
    },
    place_key: Some("seated"),
    seat_place: Some("todo"),
    account: None,
    ..Asked::default()
  }
}

// One seat of the worker role kept busy by another job's active seat, so a stage's line passes it over.
pub(super) async fn kept_busy(scratch: &Scratch, token: &str, seat: &str) {
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ($1, $1, 'job-999999', 'job', 'worker', '/checkouts/busy', 'deepseek', 'deepseek-flash', '', 1,
           'active', 0, 'foreground', $2)"#,
      vec![token.into(), seat.into()],
    )
    .await;
}

// The nodes of the interleaved plan in the order a job of two parts reaches them, the investigation, each part's
// implementation and review in turn, and the verification.
pub(super) const INTERLEAVED: [&str; 6] = [
  "investigation",
  "implementation",
  "part_review",
  "implementation",
  "part_review",
  "verification",
];

// A job of two parts on `worker` whose row names the interleaved plan, standing at `stage`.
pub(super) async fn interleaved_job(scratch: &Scratch, worker: &str, job: i64, item: i64, stage: i64) {
  agency_jobs::pipeline_graph::install(crate::server::pipeline_graph::interleaved()).unwrap();
  running_at(scratch, worker, job, item, &INTERLEAVED, stage).await;

  let node = |state: &str, part: i64| json!({ "state": state, "part": part, "loops": 0, "run": null });
  let nodes = json!({ "pipeline": "Interleaved test", "version": 1, "nodes": {
    "investigation": node("done", 1),
    "implementation": node("done", 1),
    "part_review": node("running", 1),
    "verification": node("waiting", 1),
  } });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $2, "review_nodes" = $3 WHERE "id" = $1"#,
      vec![
        job.into(),
        json!(["The road in", "The road out"]).to_string().into(),
        nodes.to_string().into(),
      ],
    )
    .await;
}

// A job of two parts running the interleaved plan, standing at `stage` with `loops` of the review's `fail` edge taken.
pub(super) async fn interleaved_at(
  scratch: &Scratch,
  worker: &str,
  job: i64,
  item: i64,
  stage: i64,
  loops: i64,
) {
  let pipeline = crate::server::pipeline_graph::interleaved();
  let mut nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(stage), 6).unwrap();

  nodes.nodes.get_mut("part_review").unwrap().loops = loops;
  agency_jobs::pipeline_graph::install(pipeline).unwrap();
  running_at(scratch, worker, job, item, &INTERLEAVED, stage).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $2, "review_nodes" = $3,
           "review_session" = '{"provider":"registered","model":"narrow","session":"s-part"}'
         WHERE "id" = $1"#,
      vec![
        job.into(),
        json!(["The road in", "The road out"]).to_string().into(),
        serde_json::to_string(&nodes).unwrap().into(),
      ],
    )
    .await;
}

// The nodes the job's row keeps standing as running, with the part each runs.
pub(super) async fn running_nodes(scratch: &Scratch, job: i64) -> Vec<(String, i64)> {
  let row = store::one(
    scratch.db(),
    r#"SELECT "review_nodes" AS "n" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let nodes: Value = serde_json::from_str(&row.try_get::<String>("", "n").unwrap()).unwrap();

  nodes["nodes"]
    .as_object()
    .unwrap()
    .iter()
    .filter(|(_, at)| at["state"] == "running")
    .map(|(key, at)| (key.clone(), at["part"].as_i64().unwrap()))
    .collect()
}

// A job at its implementation under agency's own review, its report standing and the question agency asks about it
// out, its work sent back `rejections` times before, answered with `answer`, its send having said that the work is
// done where `said` names the checks owed once it is live; agency's own review then makes its move.
pub(super) async fn answered_to_agency(
  scratch: &Scratch,
  ground: &Arc<Ground>,
  job: i64,
  item: i64,
  rejections: i64,
  answer: &str,
  said: Option<&[&str]>,
) {
  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(scratch, &format!("worker-{job}"), job, item, &fixed_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'The guard is written.', "rejections" = $2
         WHERE "id" = $1"#,
      vec![job.into(), rejections.into()],
    )
    .await;

  if let Some(live_checks) = said {
    said_done(ground, job, live_checks).await;
  }

  agency_jobs::job_review::reported(ground, job, answer, None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;
}

// The body of the last report written into an item's review record, where one was written.
pub(super) fn last_report(peers: &Peers, item: i64) -> Option<String> {
  peers
    .lock()
    .unwrap()
    .reviews
    .get(&item)?
    .iter()
    .rev()
    .find(|entry| entry["kind"] == "report")
    .and_then(|entry| entry["body"].as_str().map(str::to_owned))
}

// The order the orderer was last told, where it was told one.
pub(super) fn last_order(peers: &Peers) -> Option<String> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .last()
    .and_then(|told| told["said"]["order"].as_str().map(str::to_owned))
}

// The body of the last entry written onto an item's review: the report as it was written, with what was found beside it.
pub(super) fn last_entry(peers: &Peers, item: i64) -> String {
  peers.lock().unwrap().reviews[&item]
    .last()
    .and_then(|entry| entry["body"].as_str().map(str::to_owned))
    .unwrap_or_default()
}

// The orderer was told of no check on any job.
pub(super) fn told_of_no_check(peers: &Peers) {
  let checks = told_checks(peers);

  assert!(checks.is_empty(), "no orderer was told of a check: {checks:?}");
}

// The checks orderers were told of.
pub(super) fn told_checks(peers: &Peers) -> Vec<Value> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .into_iter()
    .filter(|told| told["kind"].as_str().is_some_and(|kind| kind.starts_with("job-review:")))
    .collect()
}

// The job's work went back to it with agency's own question, one more sending back counted.
pub(super) async fn sent_back_with_the_question(scratch: &Scratch, peers: &Peers, job: i64, item: i64) {
  let owed = owed_send(scratch, job).await;

  assert_eq!(owed[0], json!("work"), "{owed}");
  assert!(
    owed[1]
      .as_str()
      .is_some_and(|words| words.contains(&policy::job_review::JOB_REVIEW.self_question)),
    "{owed}"
  );

  let count = scratch
    .count(
      r#"SELECT "review_round" + 10 * "rejections" FROM "jobs" WHERE "id" = $1"#,
      vec![job.into()],
    )
    .await;

  assert_eq!(count, 12, "the round moved on and the sending back was counted");

  let entries = peers.lock().unwrap().reviews[&item].clone();

  assert!(entries.iter().any(|entry| entry["kind"] == "rejection"), "{entries:?}");
  told_of_no_check(peers);
}

// Says for the job's send that its work is blocked on `why`, at no part and no node.
pub(super) async fn say_blocked(ground: &Ground, job: i64, why: &str) {
  let none = Vec::new;

  agency_jobs::job_review::say_done(
    ground,
    job,
    None,
    none(),
    none(),
    none(),
    Some(why.to_owned()),
    None,
    None,
  )
  .await
  .expect("the blocked word is kept");
}

// A blocked question asked at once: one stands, and the orderer was told of no check.
pub(super) async fn asked_as_blocked(
  scratch: &Scratch,
  peers: &Peers,
  job: i64,
  item: i64,
  texts: &[&str],
) {
  one_blocked_question(scratch, peers, job, item, texts).await;
  told_of_no_check(peers);
}

// One blocked question stands, addressed to the supervisor alone with nothing that would settle it unanswered, no
// send goes out, and nothing was counted as sent back.
pub(super) async fn one_blocked_question(
  scratch: &Scratch,
  peers: &Peers,
  job: i64,
  item: i64,
  texts: &[&str],
) {
  {
    let held = peers.lock().unwrap();
    let asked: Vec<_> = held
      .calls
      .iter()
      .filter(|call| call.method.as_str() == "POST" && call.path == "/questions")
      .collect();

    assert_eq!(asked.len(), 1, "one question is put");

    let body = &asked[0].body;

    assert_eq!(
      [&body["supervisorOnly"], &body["addressee"], &body["choices"]],
      [
        &json!(true),
        &json!("supervisor"),
        &json!([&policy::job_review::JOB_REVIEW.blocked_go_on, &policy::job_review::JOB_REVIEW.take_it]),
      ]
    );
    assert!(body.get("recommendation").is_none() && body.get("waitMs").is_none(), "{body}");

    let text = body["text"].as_str().unwrap_or_default();

    assert!(texts.iter().all(|part| text.contains(part)), "{text}");

    let entries = &held.reviews[&item];

    assert!(entries.iter().all(|entry| entry["kind"] != "rejection"), "{entries:?}");
  }

  let counted = scratch
    .count(
      r#"SELECT "rejections" FROM "jobs" WHERE "id" = $1 AND "state" = 'reviewing'
           AND "review_question" IS NOT NULL"#,
      vec![job.into()],
    )
    .await;

  assert_eq!(counted, 0, "no sending back is counted");
  assert_eq!(owed_send(scratch, job).await[0], Value::Null, "no send goes out");
}

// A configured check, enabled, for the tests of the checks run when the work is said to be done.
pub(super) async fn work_check(scratch: &Scratch, name: &str, command: &str, words: &str) {
  scratch
    .run(
      r#"INSERT INTO "work_checks" ("name", "label", "command", "words", "enabled", "timeout_seconds", "updated_at")
         VALUES ($1, $1, $2, $3, true, 30, 0)
         ON CONFLICT ("name") DO UPDATE SET "command" = excluded."command""#,
      vec![name.into(), command.into(), words.into()],
    )
    .await;
}

pub(super) async fn say_done_for_checks(
  ground: &Arc<Ground>,
  job: i64,
) -> Result<(), agency_server::control::Refused> {
  agency_jobs::job_review::say_done(ground, job, None, Vec::new(), Vec::new(), Vec::new(), None, None, None)
    .await
    .map(|_| ())
}

// The verification is told what the checks found: those the word ran where the checkouts stand as they did, else
// checks run as the stage opens, so work a supervisor passed is told with its failures.
pub(super) async fn verification_told(
  scratch: &Scratch,
  home: &std::path::Path,
  job: i64,
  item: i64,
  said_first: bool,
) -> String {
  let (ground, _peers, _vars) = ground_on_peers(scratch, home).await;
  let port = front(ground.clone()).await;
  let worker = format!("worker-{job}");

  running(scratch, &worker, job, item, &["Investigate", "Implement", "Verify"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = $1"#, vec![job.into()])
    .await;
  checkout_of(scratch, home, &worker, true, false).await;

  if said_first {
    work_check(scratch, "lint", "true", "unused").await;
    say_done_for_checks(&ground, job).await.expect("the checks pass");
    work_check(scratch, "lint", "exit 1", "Mend it.").await;
  } else {
    work_check(scratch, "lint", "echo red; exit 1", "Mend {repository}: {output}").await;
  }

  agency_jobs::job_review::reported(&ground, job, "The guard is mended.", None, true).await;

  // A word said that the step is done runs the stage on by itself; a pass is the supervisor's.
  if !said_first {
    let (status, member) = review(port, "verifying-chat-agent", job, "pass", None).await;

    assert_eq!(status, 200, "{member}");
  }

  let kept = owed_send(scratch, job).await[1].as_str().unwrap_or_default().to_owned();

  if !said_first {
    until_state(port, job, "stopped").await;
  }

  kept
}

// The plan of an item whose stages run on: its stages, each with whether the orderer examines its work as it
// ends. The item, its work order and its tasks stand as the job service holds them.
pub(super) fn running_on(peers: &Peers, item: i64, worker: &str, steps: &[(&str, bool)]) {
  let mut held = peers.lock().unwrap();

  held.items.insert(item, item_row_of(item));
  held.work_orders.insert(
    item,
    json!({
      "itemId": item,
      "state": "saved",
      "steps": steps.iter().map(|(words, _)| *words).collect::<Vec<_>>(),
      "open": false,
      "liveStage": null,
    }),
  );
  held.tasks.insert(
    item,
    steps
      .iter()
      .enumerate()
      .map(|(place, (words, examined))| {
        json!({
          "id": place as i64 + 1,
          "itemId": item,
          "stage": place as i64 + 1,
          "title": words,
          "repository": null,
          "examined": examined,
          "state": if place == 0 { "current" } else { "waiting" },
          "assigneeName": worker,
          "after": null,
        })
      })
      .collect(),
  );
}

// An item row of a leased item worked in its room.
pub(super) fn item_row_of(item: i64) -> Value {
  json!({ "id": item, "title": "Mend the guard", "brief": "The guard refuses a good command.", "state": "leased" })
}

// A checkout of `worker` on a remote of its own, holding `committed` and, where asked, a file no commit took.
pub(in crate::server::control) async fn checkout_of(
  scratch: &Scratch,
  home: &std::path::Path,
  worker: &str,
  committed: bool,
  open: bool,
) -> String {
  use crate::support::git::{at, git};

  let base = at(&home.join(worker));
  let remote = at(&home.join(format!("{worker}.git")));

  git(&["init", "-q", "-b", "main", &base]);
  git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "start"]);
  git(&["clone", "-q", "--bare", &base, &remote]);
  git(&["-C", &base, "remote", "add", "origin", &remote]);
  git(&["-C", &base, "fetch", "-q", "origin"]);
  git(&["-C", &base, "branch", "-q", "-u", "origin/main", "main"]);

  if committed {
    std::fs::write(home.join(worker).join("work.txt"), "done\n").unwrap();
    git(&["-C", &base, "add", "work.txt"]);
    git(&["-C", &base, "commit", "-q", "-m", "work"]);
  }

  if open {
    std::fs::write(home.join(worker).join("its guard note.txt"), "left out\n").unwrap();
  }

  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = $2"#,
      vec![base.clone().into(), worker.into()],
    )
    .await;

  base
}

// The job's send says that its work is done, as `bmo job done` says it, naming `live_checks`.
pub(super) async fn said_done(ground: &Arc<Ground>, job: i64, live_checks: &[&str]) {
  said_done_in(ground, job, live_checks, &[]).await;
}

// The same, naming the part of the work the send carried out, as `--did-part` does.
pub(super) async fn said_done_part(ground: &Arc<Ground>, job: i64, part: i64) {
  agency_jobs::job_review::say_done(
    ground,
    job,
    None,
    Vec::new(),
    Vec::new(),
    Vec::new(),
    None,
    Some(part),
    None,
  )
  .await
  .expect("the word that the part is done is kept");
}

// The same, naming the parts the investigation divided the work into.
pub(super) async fn said_done_in(ground: &Arc<Ground>, job: i64, live_checks: &[&str], parts: &[&str]) {
  agency_jobs::job_review::say_done(
    ground,
    job,
    None,
    live_checks.iter().map(|check| (*check).to_owned()).collect(),
    parts.iter().map(|part| (*part).to_owned()).collect(),
    Vec::new(),
    None,
    None,
    None,
  )
  .await
  .expect("the word that the work is done is kept");
}

// The job's checkout stands busy under another assignment, so a send its review hands over never goes out to fail
// on a ground with no places: it stands as handed, with the permission it was handed under.
pub(super) async fn sends_held(scratch: &Scratch, job: i64, worker: &str) {
  scratch
    .run(r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = $1"#, vec![job.into()])
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, 0, 'harness', $2, 'held', 0, 0)"#,
      vec![(job + 1000).into(), worker.into()],
    )
    .await;
}

// One failed verification, the rework it sends back and that rework running on to the verification again.
pub(super) async fn failed_and_reworked(ground: &Arc<Ground>, job: i64) {
  agency_jobs::job_review::reported(ground, job, "The guard still bites.", None, true).await;
  said_done(ground, job, &[]).await;
  agency_jobs::job_review::reported(ground, job, "The guard is mended.", None, true)
    .await
    .expect("the rework ran on to the verification");
}

// The plan of work an investigation divided into parts: the investigation, an implementation for each part, and
// one verification of the whole after the last.
pub(super) fn part_plan() -> [&'static str; 4] {
  ["The work divides.", "Implement one", "Implement two", "Check the whole"]
}

pub(super) const KEPT_SESSION: &str =
  r#"{"provider":"claude-code","model":"claude-sonnet-5","session":"left-1"}"#;

// A job of `plan` standing at `stage`, holding the session its last send left, a finding and a prompt of its own.
pub(super) async fn parted_at(scratch: &Scratch, worker: &str, job: i64, item: i64, stage: i64) {
  running_at(scratch, worker, job, item, &part_plan(), stage).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $2, "review_finding" = 'The finding is the guard.',
           "prompt" = '# The job prompt line', "review_parts" = '["Mend the guard","Mend its test"]'
         WHERE "id" = $1"#,
      vec![job.into(), KEPT_SESSION.into()],
    )
    .await;
}

pub(super) async fn kept_session(scratch: &Scratch, job: i64) -> Option<String> {
  store::one(scratch.db(), r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .unwrap()
    .unwrap()
    .try_get::<Option<String>>("", "review_session")
    .unwrap()
}

// Where the job's row keeps each node of its pipeline to stand, or null where it keeps none.
pub(super) async fn nodes(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_nodes" AS "n" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "n").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

// The default pipeline's nodes as a row keeps them: each node's state, which of its runs that is of, and how many
// times its fail edge was taken.
pub(super) fn dev_nodes(
  investigation: (&str, usize, i64),
  implementation: (&str, usize, i64),
  verification: (&str, usize, i64),
) -> Value {
  let node =
    |(state, part, loops): (&str, usize, i64)| json!({ "state": state, "part": part, "loops": loops });

  json!({ "pipeline": "AHAS Dev", "version": 1, "nodes": {
    "investigation": node(investigation),
    "implementation": node(implementation),
    "verification": node(verification),
  } })
}

// The moves the job's review wrote into its log, in order: each with its code, the stage it was made at and who
// made it.
pub(super) async fn review_moves(scratch: &Scratch, job: i64) -> Vec<Value> {
  store::all(
    scratch.db(),
    r#"SELECT "metadata" AS "m" FROM "agent_log" WHERE "job_id" = $1 AND "kind" = 'note' ORDER BY "id""#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .iter()
  .filter_map(|row| row.try_get::<Option<String>>("", "m").ok().flatten())
  .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
  .filter_map(|metadata| {
    let made = metadata.get("jobReview")?;

    Some(json!([made["code"], made["stage"], made["actor"]]))
  })
  .collect()
}

pub(super) async fn stands_nodes(scratch: &Scratch, job: i64) -> Option<String> {
  store::one(scratch.db(), r#"SELECT "review_nodes" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .unwrap()
    .and_then(|row| row.try_get::<Option<String>>("", "review_nodes").unwrap())
}

// A commit the checkout holds beyond its main on the item's branch, so the close is owed over it.
pub(super) fn commit_ahead(base: &str, home: &std::path::Path, worker: &str, branch: &str) {
  use crate::support::git::{at, git};

  let at = at(std::path::Path::new(base));

  git(&["-C", &at, "checkout", "-q", "-b", branch]);
  std::fs::write(home.join(worker).join("guard.txt"), "cut\n").unwrap();
  git(&["-C", &at, "add", "guard.txt"]);
  git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);
}

// The item's branch checked out in `base` with one commit adding `work.txt`.
pub(super) fn work_ahead(base: &str, branch: &str) {
  crate::support::git::git(&["-C", base, "checkout", "-q", "-b", branch]);
  commit_file(base, "work.txt", "done\n");
}

// A resumed verification of `item` over a checkout standing on `work/<item>` with one commit, adding `work.txt`;
// answers the checkout and that commit, which the stage's earlier verdict is made on.
pub(super) async fn judged_work(
  scratch: &Scratch,
  home: &std::path::Path,
  stopped: i64,
  resumed: i64,
  item: i64,
) -> (String, String) {
  use crate::support::git::{at, git};

  stopped_and_resumed(scratch, stopped, resumed, item, 3).await;

  let base = checkout_of(scratch, home, "worker-r", false, false).await;

  git(&["-C", &at(std::path::Path::new(&base)), "checkout", "-q", "-b", &format!("work/{item}")]);
  std::fs::write(std::path::Path::new(&base).join("work.txt"), "done\n").unwrap();
  git(&["-C", &base, "add", "work.txt"]);
  git(&["-C", &base, "commit", "-q", "-m", "work"]);

  let judged = git(&["-C", &base, "rev-parse", "HEAD"]);

  (base, judged)
}

// Another commit on the branch of `base`, adding `file` with `body`.
pub(super) fn commit_file(base: &str, file: &str, body: &str) {
  std::fs::write(std::path::Path::new(base).join(file), body).unwrap();
  crate::support::git::git(&["-C", base, "add", file]);
  crate::support::git::git(&["-C", base, "commit", "-q", "-m", file]);
}

// The verifier's report of the stage, the verdict a later verification is given, written on the commit `judged`.
pub(super) fn verdict_on(peers: &Peers, item: i64, job: i64, stage: i64, judged: &str, words: &str) {
  push_review(peers, item, job, "report", stage, "verifier", json!({ "head.worker-r": judged }), words);
}

pub(super) fn last_verdict_heading() -> String {
  policy::job_review::JOB_REVIEW
    .last_verdict
    .trim_start()
    .split('{')
    .next()
    .unwrap_or_default()
    .trim()
    .lines()
    .next()
    .unwrap_or_default()
    .to_owned()
}
