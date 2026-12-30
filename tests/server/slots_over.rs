//! The pipeline's seats reached over agency's slot routes (docs/api.md, 「Sessions」): each thing the pipeline asks
//! of the line answers on the routes as in process, and a job run over them asks and gives back the same seats.

use std::sync::Arc;
use std::time::Duration;

use agency_jobs::seats::{AgencySeats, Seats};
use agency_server::agent_roles;
use agency_server::order::Entry;
use agency_server::order_run::dispatch::{self, Asked, Request, Wanted};
use serde_json::{Value, json};

use super::sessions_over::{Prepared, Ran, ended_on, prepared};
use crate::support::access::{self, TOKEN};
use crate::support::grounds::{deepseek_balance, seeded};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::standing;

fn asked<'a>(key: &str, agent: &'a str) -> Asked<'a> {
  Asked {
    request_key: key.to_owned(),
    owner: format!("{}7", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/worker"),
      fixed: Some(Entry {
        provider: "deepseek".into(),
        account: None,
        model: "deepseek-flash".into(),
        effort: Some("low".into()),
        thinking: None,
        thinking_budget: None,
        answer_tokens: None,
        advisor: None,
        subagent_model: None,
      }),
      agent: Some(agent),
    },
    place_key: Some("checkout-7"),
    seat_place: Some("a-queue"),
    title: Some("A harmless item"),
    account: Some("7"),
    ..Asked::default()
  }
}

// What a request holds beside what the line gives each its own.
fn held(request: &Request) -> Value {
  let mut held = serde_json::to_value(request).unwrap();

  for own in ["sequence", "token", "requestKey", "enqueuedAt", "leasedAt", "endedAt"] {
    held.as_object_mut().unwrap().remove(own);
  }

  held
}

#[tokio::test(flavor = "multi_thread")]
async fn the_seats_over_the_slot_routes_answer_as_the_line_in_process() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;

  deepseek_balance(&ground, 5.0).await;

  // One switched-on agent on DeepSeek, of the account the asks name, so its line holds one run.
  let role = agent_roles::named(&ground.db, "worker").await.unwrap().unwrap();
  let agent = role
    .agents
    .iter()
    .find(|agent| agent.enabled && agent.entry().is_some_and(|road| road.provider == "deepseek"))
    .expect("the seeded role holds an agent on DeepSeek")
    .name
    .clone();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "enabled" = CASE WHEN "name" = $1 THEN 1 ELSE 0 END,
           "owner_account" = 7 WHERE "role" = 'worker'"#,
      vec![agent.clone().into()],
    )
    .await;

  let port = access::front(ground.clone()).await;
  let base = format!("http://127.0.0.1:{port}");
  let here = Seats::Here(&ground);
  let over = Seats::Over(Arc::new(AgencySeats::new(&base, TOKEN).unwrap()));

  assert_eq!(over.first_waits(&asked("job-7-first", &agent)).await, Ok(false));

  let first = over.ask(&asked("job-7-1-0", &agent)).await.unwrap();

  assert_eq!(
    (
      first.source.as_str(),
      first.agent_wanted.as_deref(),
      first.account.as_deref(),
      first.seat_place.as_deref(),
      first.effort.as_deref()
    ),
    (dispatch::JOB, Some(agent.as_str()), Some("7"), Some("a-queue"), Some("low"))
  );

  let second = here.ask(&asked("job-7-1-1", &agent)).await.unwrap();

  assert_eq!(held(&first), held(&second), "one ask is one request on either road");

  let let_in = over.admit(&first).await.unwrap().expect("the first in the line is let in");

  assert_eq!((let_in.state.as_str(), let_in.seat.as_deref()), ("active", Some(agent.as_str())));
  assert!(matches!(over.admit(&second).await, Ok(None)), "the line holds one run");
  assert_eq!(over.first_waits(&asked("job-7-first", &agent)).await, Ok(true));
  assert_eq!(here.first_waits(&asked("job-7-first", &agent)).await, Ok(true));

  let owner = format!("{}7", dispatch::JOB_OWNER);

  for state in ["active", "waiting", "released"] {
    let newest = here.newest(&owner, state).await.unwrap().map(|held| held.token);

    assert_eq!(over.newest(&owner, state).await.unwrap().map(|held| held.token), newest, "{state}");
  }

  over.give_back(&second.token, "cancelled: the job was called off").await.unwrap();

  let cancelled = over.read(&second.token).await.unwrap().unwrap();

  assert_eq!(
    (cancelled.state.as_str(), cancelled.outcome.as_deref(), cancelled.ended_by.as_deref()),
    ("cancelled", Some("cancelled: the job was called off"), Some("holder"))
  );

  over.job_ended(7, "stopped: it was called off").await;

  let released = here.read(&first.token).await.unwrap().unwrap();

  assert_eq!(
    (released.state.as_str(), released.outcome.as_deref(), released.ended_by.as_deref()),
    ("released", Some("its job ended: stopped: it was called off"), Some("owner"))
  );
  assert!(matches!(over.read("no-such-token").await, Ok(None)));
  assert_eq!(over.give_back("no-such-token", "cancelled").await, Ok(()));
}

// The job's slot requests once its end has given them all back.
async fn given_back(db: &sea_orm::DatabaseConnection, id: i64) -> Vec<Value> {
  for _ in 0..200 {
    let rows = store::all(
      db,
      r#"SELECT "source", "role", "agent_wanted", "account", "provider", "model", "effort", "seat_place",
           "seat", "state", "outcome", "ended_by"
         FROM "role_slot_requests" WHERE "owner" = $1 ORDER BY "sequence""#,
      vec![format!("{}{id}", dispatch::JOB_OWNER).into()],
    )
    .await
    .unwrap();
    let text = |row: &sea_orm::QueryResult, column: &str| {
      row.try_get::<Option<String>>("", column).unwrap().unwrap_or_default()
    };

    if !rows.is_empty() && rows.iter().all(|row| ["released", "cancelled"].contains(&&*text(row, "state")))
    {
      return rows
        .iter()
        .map(|row| {
          json!({
            "source": text(row, "source"), "role": text(row, "role"), "agent": text(row, "agent_wanted"),
            "account": text(row, "account"), "provider": text(row, "provider"), "model": text(row, "model"),
            "effort": text(row, "effort"), "seatPlace": text(row, "seat_place"), "seat": text(row, "seat"),
            "state": text(row, "state"), "outcome": text(row, "outcome"), "endedBy": text(row, "ended_by"),
          })
        })
        .collect();
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("the job {id} did not give its seat back");
}

// The seats are read while the server stands: the job reads as ended before its server has given them back.
async fn run_until_given_back(road: (&str, &str)) -> (Ran, Vec<Value>) {
  let Prepared {
    scratch,
    home,
    data,
    host,
  } = prepared().await;
  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  crate::support::grounds::settled(scratch.db(), home.path()).await;

  let server = standing::stand_server_with(
    home.path(),
    &data,
    &scratch.address(),
    TOKEN,
    &[
      road,
      ("BMO_MCP_HOST_SOCKET", &host.to_string_lossy()),
      ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer"),
    ],
  );
  let (id, end) = ended_on(server.port, &scratch, home.path(), true).await;
  let seats = given_back(scratch.db(), id).await;
  let ran = Ran {
    end,
    id,
    said: server.said.clone(),
    scratch,
  };

  (ran, seats)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_run_over_the_slot_routes_ends_and_gives_its_seat_back_as_one_run_in_process() {
  let (here, here_seats) = run_until_given_back(("AGENCY_JOB_SLOTS", "")).await;
  let (over, seats) = run_until_given_back(("AGENCY_JOB_SLOTS", "http")).await;
  let stood = |ran: &Ran| ran.said.iter().any(|line| line.contains("the jobs' seats are reached over"));

  assert_eq!((stood(&here), stood(&over)), (false, true));
  assert_eq!(here.end.0, "ended", "{}", here.end.2);
  assert_eq!(over.end, here.end);

  assert_eq!(seats, here_seats);

  // A send let in on its seat leaves its stage under way, whichever road the seat was asked over.
  for ran in [&here, &over] {
    let taken: String = store::one(
      ran.scratch.db(),
      r#"SELECT "stage_taken" FROM "jobs" WHERE "id" = $1"#,
      vec![ran.id.into()],
    )
    .await
    .unwrap()
    .unwrap()
    .try_get("", "stage_taken")
    .unwrap();

    assert!(taken.contains(r#""begun":true"#), "{taken}");
  }

  let seat = seats.last().unwrap();

  assert_eq!((&seat["source"], &seat["state"]), (&json!("job"), &json!("released")), "{seat}");
  assert_eq!(seat["agent"], seat["seat"], "{seat}");
  assert_ne!(seat["account"], "", "{seat}");
  assert!(seat["outcome"].as_str().unwrap().starts_with("its job ended: "), "{seat}");
}

// The take-up runs before the routes are served, so a release it waited on would keep the server from coming up.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_over_the_slot_routes_comes_up_and_gives_back_what_its_take_up_finds_held() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;

  repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;
  // One job already ended and one the last process left running, each still holding its request.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "room_id", "state", "outcome", "started_at", "prompt")
         VALUES
           (7301, 1, 0, 'harness', 0, 'bmo-cli', 7, 'ended', 'done', 0, 'one'),
           (7302, 2, 0, 'harness', 0, 'bmo-cli', 7, 'running', NULL, 0, 'two')"#,
      vec![],
    )
    .await;

  let mut tokens = Vec::new();

  for id in [7301, 7302] {
    let asked = Asked {
      request_key: format!("job-{id}-1-0"),
      owner: format!("{}{id}", dispatch::JOB_OWNER),
      wanted: Wanted {
        role: "worker",
        path: Some("/checkouts/worker"),
        fixed: None,
        agent: None,
      },
      ..Asked::default()
    };
    let held = dispatch::enqueue(&ground, &asked, dispatch::JOB, async |_, _| Ok(())).await.unwrap();

    tokens.push(held.token);
  }

  let _server = standing::stand_server_with(
    home.path(),
    &home.path().join("data"),
    &scratch.address(),
    TOKEN,
    &[("AGENCY_JOB_SLOTS", "http")],
  );
  let mut given = Vec::new();

  for _ in 0..200 {
    given.clear();

    for token in &tokens {
      let held = dispatch::request(&ground.db, token).await.unwrap().unwrap();

      given.push((held.state, held.outcome.unwrap_or_default()));
    }

    if given.iter().all(|(state, _)| state == "cancelled") {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(
    given,
    [
      ("cancelled".to_owned(), "its job ended: ended, done".to_owned()),
      (
        "cancelled".to_owned(),
        "its job ended: stopped: the agency process that ran it went away".to_owned()
      ),
    ]
  );
}
