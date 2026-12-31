//! A send in flight across agency's own restart, picked up again (docs/sessions.md, 「A restart hands the
//! session over」).

mod after_restart;
mod ends;
mod job_panes;
mod standing;
mod thrown_away;

use std::collections::HashMap;
use std::sync::Arc;

use agency_jobs::control::work::reap_stale;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::herdr_backend::SessionChanged;
use agency_server::lines::place::Place;
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::run_pickup::*;
use harness_providers::Machine;
use serde_json::json;
use server_base::now_ms;

use crate::support::grounds::{deepseek_balance, job_slot, seeded, slot_now};
use crate::support::scratch::Scratch;

fn ground(scratch: &Scratch, home: &std::path::Path) -> Arc<Ground> {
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

  crate::piped::piped(Ground::new(&service, &machine, None))
}

// A line of a pane program's record, as the terminal client appends it.
fn append(place: &Place, line: serde_json::Value) {
  use std::io::Write as _;

  std::fs::create_dir_all(&place.path).unwrap();

  let mut file = std::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(place.path.join("loop.jsonl"))
    .unwrap();

  writeln!(file, "{line}").unwrap();
}

fn started(place: &Place, id: &str, name: &str) {
  append(
    place,
    json!({ "kind": "start", "id": id, "name": name, "title": "a send", "at": 1, "typed": false }),
  );
}

fn answered(place: &Place, id: &str, text: &str) {
  append(
    place,
    json!({ "kind": "answer", "id": id, "text": text, "model": "[\"deepseek\",\"deepseek-flash\"]",
            "usage": { "inputTokens": 10, "outputTokens": 5, "cacheReadTokens": 0 } }),
  );
  append(place, json!({ "kind": "end", "id": id }));
}

fn in_flight(
  run: &str,
  agent: &str,
  chat_id: Option<i64>,
  ledger: Option<i64>,
  job: Option<i64>,
) -> InFlight {
  InFlight {
    session: format!("{agent}@worker"),
    run: run.to_owned(),
    key: None,
    agent: agent.to_owned(),
    chat_id,
    ledger,
    job,
    seat: None,
    handoff: None,
    started_at: now_ms() - 1_000,
  }
}

async fn in_flight_sends(scratch: &Scratch) -> Vec<InFlight> {
  agency_server::run_pickup::in_flight(scratch.db()).await.unwrap()
}

// A job's row a test stands, running since `started_at` under the run `job-<id>` in worker-a's checkout.
async fn running_job(scratch: &Scratch, id: i64, started_at: i64) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "room_id", "state", "started_at", "prompt")
         VALUES ($1, 1, 0, 'harness', 0, 'worker-a', $2, 7, 'running', $3, 'apart')"#,
      vec![id.into(), format!("job-{id}").into(), started_at.into()],
    )
    .await;
}

async fn job_state(scratch: &Scratch, id: i64) -> (String, Option<String>) {
  let row =
    store::one(scratch.db(), r#"SELECT "state", "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .unwrap()
      .unwrap();

  (row.try_get("", "state").unwrap(), row.try_get("", "report").unwrap())
}

// A thrown-away session's place as the process before left it, marked as the session's own.
fn apart_place(ground: &Ground, session: &str) -> (String, Place) {
  let id = agent_session::SessionId(session.to_owned());
  let name = agency_server::apart_places::place_name(&id);

  agency_server::apart_places::mark(ground, &name, &id, None).unwrap();

  (name.clone(), Place::of(&ground.roots.data, &name))
}

// A moment as a Claude Code transcript stamps its lines.
fn stamp(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at).unwrap().to_rfc3339()
}

// Lines appended to a Claude Code session's transcript.
fn transcribe(transcript: &std::path::Path, lines: &[serde_json::Value]) {
  use std::io::Write as _;

  let mut file = std::fs::OpenOptions::new().create(true).append(true).open(transcript).unwrap();

  for line in lines {
    writeln!(file, "{line}").unwrap();
  }
}

// A Claude Code pane's place as the process before left it with a send going: the place's run naming the
// send, the program standing in it, the hooks' start and submit, and the session's transcript holding the
// prompt. Answers the transcript's path and the hooks' payload.
fn claude_code_send(
  place: &Place,
  run: &str,
  began: i64,
  program: u32,
) -> (std::path::PathBuf, serde_json::Value) {
  use agency_server::door::place_run::{begin_run, record_call};

  let identity = agent_host::identity::ProcessIdentity::of(program as i32).unwrap();
  let transcript = place.path.join("session-s.jsonl");
  let payload = json!({ "session_id": "s", "transcript_path": transcript });

  begin_run(&place.path, run, "a send", began, Default::default()).unwrap();
  std::fs::write(
    place.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": began, "recent": [], "paneId": "w1:p2" })
    .to_string(),
  )
  .unwrap();
  record_call(&place.path, "start", &payload, began + 1, false, None).unwrap();
  record_call(&place.path, "submit", &payload, began + 2, false, None).unwrap();
  transcribe(
    &transcript,
    &[json!({ "type": "user", "timestamp": stamp(began + 3), "message": { "content": "the work" } })],
  );

  (transcript, payload)
}

// The send's answer written to the transcript and its stop recorded by the hooks, which closes the run.
fn claude_code_answers(
  place: &Place,
  transcript: &std::path::Path,
  payload: &serde_json::Value,
  text: &str,
) {
  let at = now_ms();

  transcribe(
    transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(at),
              "message": { "id": "m1", "model": "deepseek-flash",
                           "content": [{ "type": "text", "text": text }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(at + 1) }),
    ],
  );
  agency_server::door::place_run::record_call(&place.path, "stop", payload, at + 2, false, None).unwrap();
}

// What Claude Code's hook says of a send its failed request ended, while agency's gateway restarted.
const NO_TABLE: &str = "API Error: 503 the gateway has no table to serve yet";

async fn kept_now(scratch: &Scratch, run: &str) -> bool {
  agency_server::run_pickup::kept(scratch.db(), run).await
}

// How many lines of a run's log hold exactly this text.
async fn logged_count(scratch: &Scratch, run: &str, text: &str) -> i64 {
  scratch
    .count(
      r#"SELECT COUNT(*) AS "n" FROM "agent_log" WHERE "run" = $1 AND "text" = $2"#,
      vec![run.into(), text.into()],
    )
    .await
}

async fn logged(scratch: &Scratch, run: &str, text: &str) -> bool {
  logged_count(scratch, run, text).await > 0
}

// A pane of its own a kept send went out in, its program this test's own process, which stands while the test
// runs, and its transcript the one given.
fn own_pane_of(transcript: &std::path::Path, started_at: i64) -> OwnPane {
  let identity = agent_host::identity::ProcessIdentity::of(std::process::id() as i32).unwrap();

  OwnPane {
    execution: "own".into(),
    pane: None,
    transcript: transcript.to_path_buf(),
    session: "s".into(),
    program: Some(agency_server::door::liveness::Program {
      pid: identity.pid,
      birth: Some(identity.birth),
    }),
    started_at,
    provider: "claude-code".into(),
    model: "claude-sonnet-5".into(),
    effort: None,
    role: None,
    line: None,
    cwd: None,
  }
}
