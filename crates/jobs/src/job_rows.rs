//! What the rest of agency reads of a job's row, each read written once. The jobs table is the job pipeline's own;
//! a module outside the pipeline asks it here rather than writing its own SQL over the table, so the reads the
//! pipeline owes the rest of agency stand in one place.

use crate::merge_waits::SAID_PREFIX;
use sea_orm::{DatabaseConnection, QueryResult};
use store::{Fault, all, one};

use agency_server::job_facts::LIVE;

/// A job that ended in a loop, kept as why it ended.
pub async fn ended_by_loop(db: &DatabaseConnection, job: i64) -> Result<u64, store::Fault> {
  store::run(db, r#"UPDATE "jobs" SET "end_cause" = 'loop' WHERE "id" = $1"#, vec![job.into()]).await
}

/// Whether a job's run rests now, as the resting watch read it.
pub async fn mark_resting(db: &DatabaseConnection, job: i64, resting: bool) -> Result<u64, store::Fault> {
  store::run(
    db,
    r#"UPDATE "jobs" SET "resting" = $2 WHERE "id" = $1"#,
    vec![job.into(), resting.into()],
  )
  .await
}

/// Whether a job's close merged its commit, as the machine watch read it.
pub async fn close_merged(db: &DatabaseConnection, job: i64, merged: bool) -> Result<u64, store::Fault> {
  store::run(
    db,
    r#"UPDATE "jobs" SET "close_merged" = $2 WHERE "id" = $1"#,
    vec![job.into(), merged.into()],
  )
  .await
}

/// Every job at work or under review in a checkout, newest first: `id`, `worker_name`.
pub async fn live_in_checkout(db: &DatabaseConnection, checkout: &str) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(r#"SELECT "id", "worker_name" FROM "jobs" WHERE "worker_name" = $1 AND "state" IN {LIVE} ORDER BY "id" DESC"#),
    vec![checkout.into()],
  )
  .await
}

// The later job of the row's item: from then on the item's lease is that job's, whatever its state.
const SUPERSEDED: &str = r#"EXISTS (SELECT 1 FROM "jobs" AS "later"
       WHERE "later"."item_id" = "jobs"."item_id" AND "later"."item_id" > 0 AND "later"."id" > "jobs"."id")"#;

/// Whether a later job of the item was written after `job`.
pub async fn superseded(db: &DatabaseConnection, job: i64, item: i64) -> Result<bool, Fault> {
  let row = one(
    db,
    r#"SELECT 1 AS "one" FROM "jobs" WHERE "item_id" = $2 AND "item_id" > 0 AND "id" > $1 LIMIT 1"#,
    vec![job.into(), item.into()],
  )
  .await?;

  Ok(row.is_some())
}

/// An ended job's kept lease let go where a later job of its item exists, in the one statement that reads it;
/// whether it was.
pub async fn let_lease_go_if_superseded(db: &DatabaseConnection, job: i64) -> Result<bool, Fault> {
  let written = store::run(
    db,
    &format!(r#"UPDATE "jobs" SET "lease_kept" = false WHERE "id" = $1 AND {SUPERSEDED}"#),
    vec![job.into()],
  )
  .await?;

  Ok(written > 0)
}

/// The items jobs hold: every one a job is at work on or under review for, and every one an ended job kept its lease
/// of: `item_id`.
pub async fn items_held(db: &DatabaseConnection) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(
      r#"SELECT DISTINCT "item_id" FROM "jobs" WHERE "item_id" > 0
         AND ("state" IN {LIVE} OR ("state" = 'ended' AND "lease_kept"))"#
    ),
    vec![],
  )
  .await
}

/// Whether a job is at work on an item or under review for it, or ended on it since `since`.
pub async fn holds_item(db: &DatabaseConnection, item: i64, since: i64) -> Result<bool, Fault> {
  let row = one(
    db,
    &format!(
      r#"SELECT 1 AS "held" FROM "jobs" WHERE "item_id" = $1
         AND ("state" IN {LIVE} OR "ended_at" >= $2) LIMIT 1"#
    ),
    vec![item.into(), since.into()],
  )
  .await?;

  Ok(row.is_some())
}

/// Every job at work or under review, with its item and the agent the item names: `item_id`, `item_agent`.
pub async fn live_items(db: &DatabaseConnection) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(r#"SELECT "item_id", "item_agent" FROM "jobs" WHERE "state" IN {LIVE}"#),
    vec![],
  )
  .await
}

/// Every running job marked resting and naming its agent, oldest first: `id`, `item_id`,
/// `item_agent`, `run_name`.
pub async fn resting_jobs(db: &DatabaseConnection) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    r#"SELECT "id", "item_id", "item_agent", "run_name" FROM "jobs"
         WHERE "resting" AND "state" = 'running'
           AND "item_agent" IS NOT NULL AND "item_agent" <> ''
         ORDER BY "id""#,
    vec![],
  )
  .await
}

/// When the latest job went out.
pub async fn last_started(db: &DatabaseConnection) -> Result<Option<i64>, Fault> {
  let row = one(db, r#"SELECT max("started_at") AS "at" FROM "jobs""#, vec![]).await?;

  Ok(row.and_then(|row| row.try_get::<Option<i64>>("", "at").ok().flatten()))
}

/// Whether a job went out for an agent since `since`.
pub async fn went_out_for(db: &DatabaseConnection, agent: &str, since: i64) -> Result<bool, Fault> {
  let row = one(
    db,
    r#"SELECT 1 AS "one" FROM "jobs" WHERE "item_agent" = $1 AND "started_at" >= $2 LIMIT 1"#,
    vec![agent.into(), since.into()],
  )
  .await?;

  Ok(row.is_some())
}

/// Every job at work or under review but an item's own, oldest first: `id`, `item_agent`, `state`, `worker_name`,
/// `resting`, `run_name`.
pub async fn live_beside(db: &DatabaseConnection, item: i64) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(
      r#"SELECT "id", "item_agent", "state", "worker_name", "resting", "run_name" FROM "jobs"
       WHERE "state" IN {LIVE} AND "item_id" <> $1
       ORDER BY "id""#
    ),
    vec![item.into()],
  )
  .await
}

/// Whether an agent carries a job at work or under review now.
pub async fn agent_at_work(
  db: &DatabaseConnection,
  agent: &str,
  except: Option<i64>,
) -> Result<bool, Fault> {
  let row = one(
    db,
    &format!(
      r#"SELECT count(*) AS "n" FROM "jobs"
         WHERE "item_agent" = $1 AND "state" IN {LIVE} AND "id" <> $2"#
    ),
    vec![agent.into(), except.unwrap_or_default().into()],
  )
  .await?;

  Ok(row.is_some_and(|row| row.try_get::<i64>("", "n").unwrap_or_default() > 0))
}

/// Whether every job of an item has ended, one of them since `since`.
pub async fn item_jobs_ended(db: &DatabaseConnection, item: i64, since: i64) -> Result<bool, Fault> {
  let row = one(
    db,
    r#"SELECT
         count(*) FILTER (WHERE "state" NOT IN ('ended', 'stopped')) AS "open",
         count(*) FILTER (WHERE "state" IN ('ended', 'stopped') AND "ended_at" >= $2) AS "closed"
       FROM "jobs" WHERE "item_id" = $1"#,
    vec![item.into(), since.into()],
  )
  .await?;

  Ok(row.is_some_and(|row| {
    row.try_get::<i64>("", "open").unwrap_or(1) == 0
      && row.try_get::<i64>("", "closed").unwrap_or_default() > 0
  }))
}

/// The item of the job that keeps `agent` now, by the active slot request it holds, `except` left out.
pub async fn item_keeping(db: &DatabaseConnection, agent: &str, except: i64) -> Result<Option<i64>, Fault> {
  let row = one(
    db,
    r#"SELECT "jobs"."item_id" FROM "role_slot_requests"
         JOIN "jobs" ON "role_slot_requests"."owner" = $3 || "jobs"."id"
       WHERE "role_slot_requests"."state" = 'active' AND "role_slot_requests"."seat" = $1 AND "jobs"."id" <> $2
       ORDER BY "role_slot_requests"."sequence" LIMIT 1"#,
    vec![agent.into(), except.into(), agency_server::order_run::dispatch::JOB_OWNER.into()],
  )
  .await?;

  Ok(row.and_then(|row| row.try_get::<i64>("", "item_id").ok()))
}

/// The jobs of an agent, other than `except`, or every agent's where none is named: those ended since `since` where it is named, else those
/// at work or under review: `worker_name`, `item_agent`.
pub async fn of_agent(
  db: &DatabaseConnection,
  since: Option<i64>,
  agent: Option<&str>,
  except: Option<i64>,
) -> Result<Vec<QueryResult>, Fault> {
  let lived = match since {
    Some(_) => r#""ended_at" >= $1"#.to_owned(),
    None => format!(r#""state" IN {LIVE}"#),
  };

  all(
    db,
    &format!(
      r#"SELECT "worker_name", "item_agent" FROM "jobs"
         WHERE {lived} AND (COALESCE($2, '') = '' OR "item_agent" = $2) AND "id" <> $3"#
    ),
    vec![
      since.unwrap_or_default().into(),
      agent.unwrap_or_default().to_owned().into(),
      except.unwrap_or_default().into(),
    ],
  )
  .await
}

/// The jobs at work or under review on any of `items`, a JSON array of their ids, oldest first, with what the review
/// stands on: `id`, `item_id`, `state`, the review's stages, stage, waits, hold, question, check, step and since,
/// `run_name`, `item_agent`, and `orderer`, the supervisor who ordered it, else its holder.
pub async fn live_of_items(db: &DatabaseConnection, items: &str) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(
      r#"SELECT "id", "item_id", "state", "review_stages", "review_stage", "review_waits", "held_for", "held_kind",
              "held_of", "wait_since", "run_name", "item_agent", "review_parked", "review_question",
              "review_check", "review_step", "review_since", "stage_seats"::jsonb ->> 'place' AS "place",
              COALESCE(NULLIF("ordered_by", ''), "holder_name") AS "orderer",
              (SELECT "value" FROM "settings" WHERE "key" = '{SAID_PREFIX}' || "jobs"."id") AS "merge_said"
       FROM "jobs"
       WHERE "state" IN {LIVE}
         AND "item_id" IN (SELECT jsonb_array_elements($1::jsonb)::bigint)
       ORDER BY "id""#
    ),
    vec![items.into()],
  )
  .await
}

/// How the latest ended job of each of `items`, a JSON array of their ids, ended: `item_id`, `state`.
pub async fn last_ended_of_items(db: &DatabaseConnection, items: &str) -> Result<Vec<QueryResult>, Fault> {
  all(
    db,
    &format!(
      r#"SELECT DISTINCT ON ("item_id") "item_id", "state"
       FROM "jobs"
       WHERE "state" NOT IN {LIVE}
         AND "item_id" IN (SELECT jsonb_array_elements($1::jsonb)::bigint)
       ORDER BY "item_id", "ended_at" DESC NULLS LAST, "id" DESC"#
    ),
    vec![items.into()],
  )
  .await
}
