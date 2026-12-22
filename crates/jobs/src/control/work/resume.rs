use super::carry::Branch;
use super::carrying::{Carrying, cut, is_carrying, kept_owed_words, launch, send_followed};
use super::roads::roads_kept;
use super::row::{job, noted_line};
use super::send_end::{Ended, closed, job_send_ended};
use crate::control::gone_seats;
use crate::sessions::{self};
use agency_server::places::Ground;
use agency_server::program::Asked;
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::road;
use agency_server::road::Road;
use agent_session::{JobMark, SendEnd, SessionId, Sessions};
use policy::resident_run::RESIDENT_RUN;
use std::sync::Arc;
use store::{all, one};

/// Every job whose send had not gone out when the process before this one went away, launched again from what
/// its row keeps (docs/api.md, 「assignments and jobs」): one still `starting`, one `running` with the words of
/// a send that never came back from its session, and one `reviewing` whose review's send was still taking its
/// checkout back. A job this process carries, or whose send is kept in flight for the pickup, is left; so is a
/// `running` job whose checkout stands on another machine. Each is marked carried before this answers, so the
/// pass that ends a job left running, which runs next, leaves it. Answers how many were launched again.
pub async fn resume_launches<S: Sessions + 'static>(
  ground: &Arc<Ground>,
  sessions: Option<Arc<S>>,
) -> usize {
  let rows = match all(
    &ground.db,
    r#"SELECT "id", "state", "worker_name", "run_name", "run_id", "report", "review_session", "owed_words"
       FROM "jobs"
       WHERE "state" = 'starting'
          OR ("state" = 'running' AND "owed_words" IS NOT NULL)
          OR ("state" = 'reviewing' AND "review_step" IS NOT NULL AND "owed_words" IS NOT NULL)
       ORDER BY "id""#,
    vec![],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("agency: the jobs whose send had not gone out were not read: {why}");
      return 0;
    }
  };
  let mut resumed = 0;

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let state: String = row.try_get("", "state").unwrap_or_default();
    let worker: String = row.try_get("", "worker_name").unwrap_or_default();
    let run_name: Option<String> = row.try_get("", "run_name").ok().flatten();
    let run_id: Option<i64> = row.try_get("", "run_id").ok().flatten();
    let reported = row.try_get::<Option<String>>("", "report").ok().flatten().is_some();
    let continues = row.try_get::<Option<String>>("", "review_session").ok().flatten().is_some();

    if is_carrying(id) {
      continue;
    }

    if reattached(ground, id).await {
      continue;
    }

    if let Some(run_name) = run_name.as_deref().filter(|name| !name.is_empty())
      && agency_server::run_pickup::kept(&ground.db, run_name).await
    {
      continue;
    }

    if state == "running" && on_node(ground, &worker).await {
      println!("job {id}: not launched again: its worker {worker} stands on another machine");
      continue;
    }

    // A send that went out and never came back left its run in the ledger open: it is closed as cut, and the
    // job's next send opens its own.
    if state == "running" {
      cut(ground, run_id).await;
    }

    let carried = Carrying::of(id);

    noted_line(ground, id, RESUMED).await;
    println!("job {id}: launched again after agency restarted, {state}");

    let ground = ground.clone();
    let sessions = sessions.clone();

    tokio::spawn(go_again(ground, sessions, id, reported || continues, carried));

    resumed += 1;
  }

  resumed
}

// Where the pipeline stands apart and was started again under a job's send, agency carries the send on: it goes
// in the job's session under the job's run name, or ended there while nothing here heard it. The job is then
// carried again, waiting on that send under the key it went out under, and its end written as a send picked up
// is. Answers whether the job's send is so followed, or cannot yet be told apart from one that is.
pub(super) async fn reattached(ground: &Ground, id: i64) -> bool {
  if crate::agency::apart().is_none() {
    return false;
  }

  let Some(sessions) = sessions::of_ground(ground) else { return false };
  let Ok((member, prompt)) = job(&ground.db, id).await else { return false };
  let named = |field: &str| member[field].as_str().filter(|text| !text.is_empty()).map(str::to_owned);
  let (Some("running"), Some(session), Some(run_name)) =
    (member["state"].as_str(), named("sessionId"), named("runName"))
  else {
    return false;
  };
  let session = SessionId(session);
  match send_followed(ground, &sessions, id, &session, &run_name, member["runId"].as_i64()).await {
    Ok(true) => {}
    Ok(false) => return false,
    Err(why) => {
      eprintln!("job {id}: left as it stands, its session not read: {why}");
      return true;
    }
  }

  let carried = Carrying::of(id);
  let ground = sessions.ground();
  let mark = JobMark {
    job: id,
    item: member["itemId"].as_i64(),
  };
  let words = kept_owed_words(&ground.db, id).await.unwrap_or(prompt);

  println!("job {id}: its send in {} is waited on again", session.0);

  tokio::spawn(async move {
    let Some(over) = sessions.over() else { return };
    let attached = over.attach(&session, mark, words).await;
    let kept = crate::job_words::carried_before(&ground.db, id).await;
    let taken = roads_kept(&ground, id)
      .await
      .and_then(|(roads, _)| roads.last().map(|road| road.0.clone()));
    let end = match attached {
      Ok(end) if let_go(&end) => {
        if let Some(taken) = &taken {
          settle_let_go(&ground, id, taken, None, &end, kept, &run_name).await;
        } else {
          kept.left(&ground.db).await;
        }

        let ledger = member["runId"].as_i64().unwrap_or_default();

        closed(&ground, ledger, agency_server::run_sweep::CUT, None, None).await;
        launched_again(sessions.ground(), Some(sessions.clone()), id, carried).await;
        return;
      }
      Ok(end) => {
        if road::stopped_answering(&end, JOB_WORK_KEY).is_some() {
          kept.left(&ground.db).await;
        } else {
          kept.taken(&ground.db, id, &run_name).await;
        }

        end
      }
      Err(fault) => {
        kept.left(&ground.db).await;
        SendEnd::failed(run_name, fault.message, None)
      }
    };
    let _carried = carried;

    if let Some(taken) = &taken {
      crate::job_review::session_left(&ground.db, id, taken, &end).await;
    }

    job_send_ended(&ground, id, end).await;
  });

  true
}

// A job's send carried again from the words its row keeps, the job marked carried meanwhile: a job that never
// reported carries its first send; one that did, or that keeps a session to continue as a job whose program did
// not outlive the restart does, carries its send as one its review asks for, on the session it keeps.
// Boxed, since the launch it makes comes back here where agency lets its send go.
pub(super) fn go_again<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  continues: bool,
  carried: Carrying,
) -> Asked<'static> {
  Box::pin(async move {
    let _carried = carried;

    if continues {
      crate::job_review::resumed_send(ground, sessions, id).await;
    } else {
      launch(ground, sessions, id).await;
    }
  })
}

// What a send comes to where agency let it go at its restart and the pipeline, standing apart, lived on: no end of
// the job, which goes out again.
pub(super) const LET_GO: &str = "agency let the job's send go at its restart";

// Whether a send's end is agency's word that it let the send go. In agency's own process no send lives to hear it.
pub(super) fn let_go(end: &SendEnd) -> bool {
  crate::agency::apart().is_some() && end.ending.as_deref() == Some(agency_server::run_pickup::LET_GO)
}

pub(crate) fn was_let_go(ended: &Result<Option<Ended>, String>) -> bool {
  matches!(ended, Err(why) if why == LET_GO)
}

// What a branch's send comes to where the agent it waited on went away: no end of the branch, which asks its seat again.
pub(super) const SEAT_LEFT: &str = "the agent the branch waited on went away";

pub(crate) fn was_seat_left(ended: &Result<Option<Ended>, String>) -> bool {
  matches!(ended, Err(why) if why == SEAT_LEFT)
}

// Whether the agent a send waits on went away. A job's own send is then marked moved, so it is handed back to settle
// its stage on another seat; a branch's is left to the caller, which ends it with `SEAT_LEFT`.
pub(super) async fn seat_left(
  ground: &Ground,
  id: i64,
  branch: Option<&Branch>,
  agent: Option<&str>,
) -> Result<bool, String> {
  if !gone_seats::agent_gone(ground, id, branch, agent).await? {
    return Ok(false);
  }

  if branch.is_none() {
    let why = format!(
      "The agent {} the stage waited on is gone, so the stage moves to another seat",
      agent.unwrap_or_default()
    );

    agency_server::queue::stops::mark_job_moved(&ground.db, id, &why)
      .await
      .map_err(|why| why.detail)?;
  }

  Ok(true)
}

// What agency's own process keeps of a send it let go, kept here: the session its program worked in for the job's
// next send, with the words that open it, and the job's kept words left for that send where no program took them.
pub(super) async fn settle_let_go(
  ground: &Ground,
  id: i64,
  taken: &Road,
  effort: Option<String>,
  end: &SendEnd,
  kept: crate::job_words::Carried,
  run_name: &str,
) {
  let Some(session) = end.continues.clone() else {
    kept.left(&ground.db).await;
    return;
  };
  let worked = agency_server::job_listener::Resumed {
    provider: taken.provider.clone(),
    account: taken.account.clone(),
    model: taken.model.clone(),
    session,
    effort,
    prefix: None,
  };

  crate::job_review::keep_resumption(&ground.db, id, &worked, &RESIDENT_RUN.resumed_words).await;
  kept.taken(&ground.db, id, run_name).await;
}

// The job launched again from what its row keeps, as a server that starts launches it.
pub(super) async fn launched_again<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  carried: Carrying,
) {
  let continues = keeps_a_session(&ground.db, id).await;

  noted_line(&ground, id, RESUMED).await;
  println!("job {id}: launched again after agency restarted");
  tokio::spawn(go_again(ground, sessions, id, continues, carried));
}

// Whether a job that goes out again goes on as a send its review asks for: it has reported, or keeps a session to
// continue.
pub(super) async fn keeps_a_session(db: &sea_orm::DatabaseConnection, id: i64) -> bool {
  one(db, r#"SELECT "report", "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .is_some_and(|row| {
      ["report", "review_session"]
        .iter()
        .any(|column| row.try_get::<Option<String>>("", column).ok().flatten().is_some())
    })
}

/// What a job launched again after agency's restart says in its log.
pub const RESUMED: &str =
  "agency restarted before this job's send went out, so the job is launched again from what its row keeps.";

// Whether a job's checkout stands on another machine, whose runs are no record this machine keeps.
async fn on_node(ground: &Ground, worker: &str) -> bool {
  agency_server::queue::workers::worker_row(&ground.db, worker)
    .await
    .ok()
    .flatten()
    .and_then(|checkout| checkout.node)
    .is_some_and(|node| !node.trim().is_empty())
}
