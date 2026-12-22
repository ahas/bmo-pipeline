use super::assignments::release;
use super::carrying::{is_carrying, run_open};
use super::identity::worker_node;
use super::resume::reattached;
use super::row::{job, publish};
use crate::seats;
use agency_server::control::Refused;
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::run_ledger;
use agency_server::run_ledger::Closing;
use agency_server::run_log::lines::Line;
use agency_server::run_log::{AgentKind, RunLog, Target};
use store::{all, run};

// The reason a job's end gives its slot back with: its state and, where it names one, its outcome.
pub(super) fn ending(state: &str, outcome: Option<&str>) -> String {
  match outcome.filter(|outcome| !outcome.is_empty() && *outcome != state) {
    Some(outcome) => format!("{state}, {outcome}"),
    None => state.to_owned(),
  }
}

/// How long after it began a job is old enough to be read as gone when no live execution stands behind it:
/// past any launch window, so a launch still placing its send is never mistaken for one the process lost.
pub const REAP_GRACE_MS: i64 = 2 * 60 * 1000;

/// What a stopped job's report says where its stop named no reason.
pub const STOPPED: &str = "The job was stopped from outside before it finished.";

/// What a job with no live execution behind it is told: the process that ran it went away.
pub const REAPED: &str = "The agency process that ran this job went away before the job could write its own end (a restart), so the job is stopped.";

// A job's live execution: an open execution row of its worker's, laid on the worker line, begun at the job's
// own start. The worker runs one job at a time, so one that begins in the job's first minute is its own.
async fn live_execution(
  db: &sea_orm::DatabaseConnection,
  worker: &str,
  started_at: i64,
) -> Result<bool, Refused> {
  Ok(
    agency_server::door::execution::worker_open_between(
      db,
      worker,
      started_at - 1_000,
      started_at + 60_000,
    )
    .await?,
  )
}

/// A job found `starting` or `running` with no live execution behind it, ended as stopped with the reason
/// (docs/api.md, 「assignments and jobs」): the process that ran it went away, so no later end would ever be
/// written. Its assignment is released, its open run closed, its lease returned and its report told to the
/// room, exactly as any other end. A job whose worker stands on another machine is left, since its execution
/// is no record this machine keeps. Answers how many jobs ended.
pub async fn reap_stale(ground: &Ground) -> Result<usize, Refused> {
  // Before any job is ended below, whose own release says more than its row does.
  ended_seats_given_back(ground).await?;

  let now = now_ms();
  let rows = all(
    &ground.db,
    r#"SELECT "id", "worker_name", "assignment_id", "run_id", "run_name", "started_at", "state"
       FROM "jobs" WHERE "state" IN ('starting', 'running') ORDER BY "id""#,
    vec![],
  )
  .await?;
  let mut reaped = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id")?;
    let worker: String = row.try_get("", "worker_name")?;
    let run_id: Option<i64> = row.try_get("", "run_id")?;
    let started_at: i64 = row.try_get("", "started_at")?;
    let state: String = row.try_get("", "state")?;

    if now - started_at < REAP_GRACE_MS || is_carrying(id) || reattached(ground, id).await {
      continue;
    }

    // A worker on a node runs elsewhere: its execution is no row this machine holds.
    let node: Option<String> = worker_node(ground, &worker).await?;

    if node.is_some() {
      println!("job {id}: left {state}: its worker {worker} stands on {}", node.unwrap_or_default());
      continue;
    }

    // A send kept in flight is the pickup's: it hands the job its end once the send's record holds one.
    let run_name: Option<String> = row.try_get("", "run_name").ok().flatten();

    if let Some(run_name) = run_name.filter(|name| !name.is_empty())
      && agency_server::run_pickup::kept(&ground.db, &run_name).await
    {
      continue;
    }

    let live = live_execution(&ground.db, &worker, started_at).await?;
    let run_open = run_open(&ground.db, run_id).await;

    if live && (run_open || run_id.is_none()) {
      continue;
    }

    let report = format!("{REAPED} It was {state} when the process ended.");

    if run(
      &ground.db,
      r#"UPDATE "jobs" SET "state" = 'stopped', "outcome" = 'stopped', "report" = $1, "ended_at" = $2
         WHERE "id" = $3 AND "state" IN ('starting', 'running')"#,
      vec![report.clone().into(), now.into(), id.into()],
    )
    .await?
      == 0
    {
      continue;
    }

    noted(ground, id, "stopped", Some("the agency process that ran it went away (a restart)")).await;
    seats::of(ground)
      .job_ended_aside(id, "stopped: the agency process that ran it went away")
      .await;

    if let Some(assignment) = row.try_get::<Option<i64>>("", "assignment_id").ok().flatten()
      && assignment > 0
      && let Err(why) = release(&ground.db, assignment).await
    {
      eprintln!("job {id}: its assignment {assignment} was not released: {}", why.error);
    }

    if let Some(run_id) = run_id.filter(|run| *run > 0) {
      let closing = Closing {
        finished_at: now,
        outcome: "stopped".to_owned(),
        context_tokens: None,
        spent: None,
      };

      if let Err(why) = run_ledger::end(ground, run_id, &closing).await {
        println!("job {id}: its run {run_id} was not closed: {why:?}");
      }
    }

    if let Ok((member, _)) = job(&ground.db, id).await {
      crate::job_end::delivered(ground, &member).await;
      publish(ground, "job.changed", member);
    }

    reaped += 1;
  }

  Ok(reaped)
}

// The slot requests ended jobs still hold given back with the reason each ended with: a release its end could not
// make, as where agency drained under it, is made here.
async fn ended_seats_given_back(ground: &Ground) -> Result<(), Refused> {
  let rows = all(
    &ground.db,
    r#"SELECT DISTINCT j."id", j."state", j."outcome"
       FROM "role_slot_requests" r JOIN "jobs" j ON r."owner" = $1 || j."id"
       WHERE r."state" IN ('waiting', 'reserved', 'active')
         AND j."state" NOT IN ('starting', 'running', 'reviewing')
       ORDER BY j."id""#,
    vec![dispatch::JOB_OWNER.into()],
  )
  .await?;
  let seats = seats::of(ground);

  for row in rows {
    let state: String = row.try_get("", "state")?;
    let outcome: Option<String> = row.try_get("", "outcome")?;

    seats.job_ended_aside(row.try_get("", "id")?, &ending(&state, outcome.as_deref())).await;
  }

  Ok(())
}

// A job's end that is no answer, written into its log under its run as a note: its outcome and why.
pub(super) async fn noted(ground: &Ground, id: i64, outcome: &str, why: Option<&str>) {
  let Ok((member, _)) = job(&ground.db, id).await else {
    return;
  };
  let mut log = RunLog::new(Target {
    agent: member["workerName"].as_str().unwrap_or_default().to_owned(),
    kind: AgentKind::Checkout,
    run: member["runName"].as_str().map_or_else(|| format!("job-{id}"), str::to_owned),
    chat_id: member["roomId"].as_i64(),
    job_id: Some(id),
  });
  let text = match why.map(str::trim).filter(|why| !why.is_empty()) {
    Some(why) => format!("The job ended {outcome}: {why}"),
    None => format!("The job ended {outcome}, and its send gave no reason."),
  };

  log.write(&ground.db, Line::note(text)).await;
}
