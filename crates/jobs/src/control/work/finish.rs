use super::assignments::release;
use super::carrying::{keep_owed_words, kept_owed_words, moving};
use super::hold::{ended_outside, hold_job};
use super::reap::{ending, noted};
use super::row::{job, noted_line, publish};
use super::send_end::Ended;
use crate::seats;
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;
use agent_session::Sessions;
use policy::job_handoff::JOB_HANDOFF;
use server_base::now_ms;
use std::sync::Arc;
use store::{one, run};

// A job's end written whole, however its send came to it: a job a stop marked ends stopped with the stop's
// reason, and nothing is written where the job was ended from outside, while it waited for a road or after.
pub(super) async fn finish<S: Sessions + 'static>(
  ground: &Ground,
  sessions: Option<Arc<S>>,
  id: i64,
  ended: Result<Option<Ended>, String>,
) -> Option<crate::job_review::Handover> {
  let turn = moving(id).lock_owned().await;
  let stop = agency_server::queue::stops::job_stop_reason(&ground.db, id).await.ok().flatten();
  // A stop over the send outranks a move of its stage's seat: the job ends, and nothing is handed back.
  let moved = match stop {
    Some(_) => None,
    None => agency_server::queue::stops::job_move_reason(&ground.db, id).await.ok().flatten(),
  };
  let whole = agency_server::queue::stops::send_was_whole(&ground.db, id).await.unwrap_or(false);

  let _ = agency_server::queue::stops::clear_job_stop(&ground.db, id).await;
  let _ = agency_server::queue::stops::clear_job_move(&ground.db, id).await;
  let _ = agency_server::queue::stops::clear_send_whole(&ground.db, id).await;
  // A move's hold goes on to the stage's handing back; an end of any other kind lets it go here.
  let turn = moved.is_some().then_some(turn);
  // The alike-call run the job's sends shared is let go with the job.
  let _ =
    server_base::settings::forget(&ground.db, &agency_server::job_run::claude::send::job_clock_key(id))
      .await;

  // What it kept of its checks is let go with it, and a mark put on it is cleared.
  let item = one(&ground.db, r#"SELECT "item_id" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<i64>("", "item_id").ok())
    .unwrap_or_default();

  crate::job_checks::ended(&ground.db, ground.vars(), id, item).await;
  // The send's browser mark goes with it; the next send writes its own.
  let _ = agency_server::queue::job_browser::forget(&ground.db, id).await;

  if ended_outside(ground, id).await {
    return None;
  }

  if let (Some(why), Some(turn)) = (moved, turn) {
    return moved_on(ground, id, ended, &why, whole, turn).await;
  }

  let (state, outcome, report, spent) = match (stop, ended) {
    (Some(why), ended) => {
      let ended = ended.ok().flatten();

      // The answer the send had finished when the stop landed is the job's handoff (docs/sessions.md, 「The
      // handoff a job's session leaves」); a send with none leaves its run log instead.
      handoff_noted(ground, id, &ended).await;

      let spent = ended.and_then(|(_, _, _, spent)| spent);

      println!("job {id}: stop consumed: {}", why.trim());

      ("stopped".to_owned(), Some("stopped".to_owned()), Some(why), spent)
    }
    (None, Ok(Some(end))) => end,
    (None, Ok(None)) => return None,
    (None, Err(why)) => ("stopped".to_owned(), Some("failed".to_owned()), Some(why), None),
  };

  // What was said into the job's send while it ran stands in its report, read off its run's own log.
  let report = match crate::words::with_words(&ground.db, id, report.clone()).await {
    Ok(report) => report,
    Err(why) => {
      eprintln!("job {id}: the words said into its send were not added to its report: {}", why.detail);

      report
    }
  };

  // An answered send ends no job: its report goes to the job's review (docs/job-review.md), and where the stage
  // it reports ran on, the next stage's send is handed back here for the caller that stands the places to carry it
  // (docs/job-review.md, 「A stage that is not examined runs on」).
  if state == "ended" && outcome.is_none() {
    // Boxed: inline, the report's handling makes a carried send overflow the stack of its thread.
    return Box::pin(crate::job_review::reported(
      ground,
      id,
      report.as_deref().unwrap_or_default(),
      spent,
      sessions.is_some(),
    ))
    .await;
  }

  written_end(ground, id, &state, outcome, report, spent).await;

  None
}

// A job whose stage was asked to move to another seat while its send was carried (docs/job-review.md, 「A stage
// moved to another seat」): the send is cut and what it did is dropped, and the job goes on at the same stage. The
// stage is handed back to be carried on its new seat, a new session opening on the words the cut send went out
// with, which carry the handoff last noted ahead of them, in the same checkout.
async fn moved_on(
  ground: &Ground,
  id: i64,
  ended: Result<Option<Ended>, String>,
  why: &str,
  whole: bool,
  turn: tokio::sync::OwnedMutexGuard<()>,
) -> Option<crate::job_review::Handover> {
  let ended = ended.ok().flatten();

  spent_added(&ground.db, id, ended.and_then(|(_, _, _, spent)| spent)).await;
  hold_job(ground, id, None, false).await;

  let (member, prompt) = job(&ground.db, id).await.ok()?;

  // The cancellation raised over the send's run to ask it to end is taken back, or the next send's name would
  // be refused.
  if let Some(name) = member["runName"].as_str().filter(|name| !name.is_empty()) {
    let _ = agency_server::queue::cancels::take_back(&ground.db, name).await;
  }

  drop(turn);

  // The words the cut send went out with stand as the new seat's words, with no handoff noted afresh from what the
  // cut send answered or its log: what it did is dropped.
  let carried = kept_owed_words(&ground.db, id).await.unwrap_or(prompt);
  let words = carried;
  // A send that went out on words of its own, which carry the job's prompt, goes on in a new session opened on those
  // words; a send that continued a session of its stage goes on in a new one on the job's record of that stage.
  let fresh = whole;

  keep_owed_words(&ground.db, id, Some(&words)).await;
  noted_line(ground, id, why).await;
  println!("job {id}: {why}");
  publish(ground, "job.changed", member);

  Some(crate::job_review::Handover {
    words,
    session: None,
    fresh,
    branches: false,
  })
}

// What a send spent added to its job's row, where the job goes on after it.
pub(crate) async fn spent_added(db: &sea_orm::DatabaseConnection, id: i64, spent: Option<Spent>) {
  let Some(spent) = spent else { return };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "token_count" = COALESCE("token_count", 0) + $1,
         "input_tokens" = CASE WHEN $2::bigint IS NULL THEN "input_tokens" ELSE COALESCE("input_tokens", 0) + $2 END,
         "output_tokens" = CASE WHEN $3::bigint IS NULL THEN "output_tokens" ELSE COALESCE("output_tokens", 0) + $3 END,
         "cache_read_tokens" = CASE WHEN $4::bigint IS NULL THEN "cache_read_tokens"
           ELSE COALESCE("cache_read_tokens", 0) + $4 END,
         "cache_write_tokens" = CASE WHEN $5::bigint IS NULL THEN "cache_write_tokens"
           ELSE COALESCE("cache_write_tokens", 0) + $5 END
       WHERE "id" = $6"#,
    vec![
      spent.total().into(),
      spent.input_tokens.into(),
      spent.output_tokens.into(),
      spent.cache_read_tokens.into(),
      spent.cache_write_tokens.into(),
      id.into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: what its send spent was not added: {why}");
  }
}

// The handoff of a send cut by a stop, its finished answer or else the job's run log, noted on the job's item.
async fn handoff_noted(ground: &Ground, id: i64, ended: &Option<Ended>) -> crate::job_handoff::Handoff {
  let answer = ended.as_ref().and_then(|(state, outcome, report, _)| {
    (state == "ended" && outcome.is_none()).then_some(report.as_deref()).flatten()
  });
  let handoff = crate::job_handoff::of_answer(ground, id, answer, &JOB_HANDOFF.why.no_answer).await;

  job_handoff_noted(ground, id, &handoff).await;

  handoff
}

// A handoff noted on the item of the job it was written for.
pub(super) async fn job_handoff_noted(ground: &Ground, id: i64, handoff: &crate::job_handoff::Handoff) {
  if let Ok((member, _)) = job(&ground.db, id).await
    && let Some(item) = member["itemId"].as_i64()
  {
    crate::job_handoff::noted(ground, id, item, handoff).await;
  }
}

/// A job's end written: its state, outcome and report, what its last send spent added to the rest, the check due
/// let go with it, its slot given back, its assignment released, and its end delivered to its item's orderer
/// (docs/api.md, 「assignments and jobs」).
pub(crate) async fn written_end(
  ground: &Ground,
  id: i64,
  state: &str,
  outcome: Option<String>,
  report: Option<String>,
  spent: Option<Spent>,
) {
  let now = now_ms();

  println!("job {id}: ended {state}, outcome {}", outcome.as_deref().unwrap_or("answered"));

  // What the job's sends kept between them goes with the job: a word that its work is done no send's end took, the
  // heads its words named, the close it was handed, and the mark of the words its reports told.
  let _ = crate::job_review::forget_said(&ground.db, id).await;
  let _ = server_base::settings::forget(&ground.db, &crate::job_review::work_heads_key(id)).await;
  let _ = server_base::settings::forget(&ground.db, &crate::job_review::handed_close_key(id)).await;
  let _ = server_base::settings::forget(&ground.db, &crate::words::told_key(id)).await;
  let _ = server_base::settings::forget(&ground.db, &crate::work_checks::kept_key(id)).await;
  let _ = server_base::settings::forget(&ground.db, &crate::merge_waits::said_key(id)).await;
  let _ = server_base::settings::forget(&ground.db, &crate::merge_waits::back_key(id)).await;

  if let Ok((member, _)) = job(&ground.db, id).await
    && let Some(item) = member["itemId"].as_i64()
  {
    crate::merge_waits::withdraw(&ground.db, ground.vars(), item).await;
  }

  if let Some(outcome) = &outcome {
    noted(ground, id, outcome, report.as_deref()).await;
  }

  if let Err(why) = run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "state" = $1, "outcome" = $2, "report" = $3, "ended_at" = $5,
           "review_check" = NULL, {SPENT_ADDED}
         WHERE "id" = $6"#
    ),
    vec![
      state.to_owned().into(),
      outcome.clone().into(),
      report.clone().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      now.into(),
      id.into(),
      spent.and_then(|spent| spent.input_tokens).into(),
      spent.and_then(|spent| spent.output_tokens).into(),
      spent.and_then(|spent| spent.cache_read_tokens).into(),
      spent.and_then(|spent| spent.cache_write_tokens).into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its end was not written: {why}");
  }

  add_job_cost(&ground.db, id, spent, None).await;
  seats::of(ground).job_ended(id, &ending(state, outcome.as_deref())).await;

  if let Ok((member, _)) = job(&ground.db, id).await {
    let assignment_id = member["assignmentId"].as_i64().unwrap_or_default();

    if let Err(why) = release(&ground.db, assignment_id).await {
      eprintln!("job {id}: its assignment {assignment_id} was not released: {}", why.error);
    }

    // What the job left in its support checkout is parked and cleared for the next job (docs/worker-slots.md,
    // 「A support checkout after its job」); a launch there waits for it on the checkout's lock.
    if state != "reviewing"
      && let Some(worker) = member["workerName"].as_str()
      && let Err(why) = agency_server::places::checkouts::clear_after_job(ground, worker).await
    {
      eprintln!("job {id}: its checkout {worker} was not cleared: {why}");
    }

    crate::job_end::delivered(ground, &member).await;
    publish(ground, if state == "ended" { "job.ended" } else { "job.changed" }, member);
  }
}

/// What a job's send spent added to what its earlier sends spent: `$4` the total, `$7` to `$10` the input,
/// output, cache-read and cache-write tokens, each figure left as it stood where the send reported none.
pub const SPENT_ADDED: &str = r#""token_count" = COALESCE("token_count", 0) + $4,
  "input_tokens" = CASE WHEN $7::bigint IS NULL THEN "input_tokens" ELSE COALESCE("input_tokens", 0) + $7 END,
  "output_tokens" = CASE WHEN $8::bigint IS NULL THEN "output_tokens" ELSE COALESCE("output_tokens", 0) + $8 END,
  "cache_read_tokens" = CASE WHEN $9::bigint IS NULL THEN "cache_read_tokens"
    ELSE COALESCE("cache_read_tokens", 0) + $9 END,
  "cache_write_tokens" = CASE WHEN $10::bigint IS NULL THEN "cache_write_tokens"
    ELSE COALESCE("cache_write_tokens", 0) + $10 END"#;

/// What a job's sends cost added to its row, in millionths of a dollar, and the supply source its last send took
/// (docs/run-records.md, 「The run ledger」); nothing where the send reported no cost and took no source.
pub async fn add_job_cost(
  db: &sea_orm::DatabaseConnection,
  id: i64,
  spent: Option<Spent>,
  source: Option<&str>,
) {
  let cost = spent.map(|spent| spent.cost_micros).filter(|cost| *cost > 0);

  if cost.is_none() && source.is_none() {
    return;
  }

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET
         "cost_micros" = CASE WHEN $2::bigint IS NULL THEN "cost_micros" ELSE COALESCE("cost_micros", 0) + $2 END,
         "supply_source" = COALESCE($3, "supply_source")
       WHERE "id" = $1"#,
    vec![id.into(), cost.into(), source.map(str::to_owned).into()],
  )
  .await
  {
    eprintln!("job {id}: its cost was not written: {}", why.detail);
  }
}
