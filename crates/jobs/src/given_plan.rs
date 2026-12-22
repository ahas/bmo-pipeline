//! The finished investigation of another item taken as a new item's plan: the item's `plan-from` label, the stage
//! its job starts at and the plan that job is handed.

use agency_server::queue::orderer::JobService;
use agency_server::repositories::{ACCOUNT_LABEL, named_by};
use policy::fill_marks;
use policy::job_review::{JOB_REVIEW, Pipeline};
use sea_orm::DatabaseConnection;
use serde_json::Value;
use store::one;

/// The label naming the item whose finished investigation is this item's plan.
pub const PLAN_LABEL: &str = "plan-from";

/// The item `item` takes its plan from. None where its label is no item number, or where a commit of the item has
/// already been closed: what came back from that wants its cause found anew.
pub fn pointed(item: &Value) -> Option<i64> {
  if !crate::watches::closes::of(item).is_empty() {
    return None;
  }

  let said = named_by(&item["labels"], PLAN_LABEL)?.trim();

  said.strip_prefix('#').unwrap_or(said).parse().ok().filter(|&id| id > 0)
}

/// The stage a given plan starts at: the implementation that follows the investigation directly; none for a
/// pipeline of another shape.
pub fn implementation_stage(pipeline: &Pipeline) -> Option<i64> {
  let count = crate::pipeline_graph::steps(pipeline, &[]).len();
  let key = |stage| crate::pipeline_graph::node_at(pipeline, stage, count).map(|node| node.key.as_str());

  (key(1) == Some("investigation") && key(2) == Some("implementation")).then_some(2)
}

/// Why a plan the label asks for was not made.
#[derive(Debug)]
pub enum Unplanned {
  /// There is no such plan, for the reason said.
  NoPlan(String),
  /// The job service could not be read.
  Unread(String),
  /// The store could not be read.
  Failed(String),
}

/// The plan `item`, run on `pipeline`, takes from item `from`: the report the latest of its jobs that left one
/// kept, under the words that bound it to this item.
pub async fn plan(
  db: &DatabaseConnection,
  service: Option<&JobService>,
  item: &Value,
  from: i64,
  pipeline: &Pipeline,
) -> Result<String, Unplanned> {
  let none = |why: String| Err(Unplanned::NoPlan(format!("{PLAN_LABEL} names item #{from}, {why}")));

  if implementation_stage(pipeline).is_none() {
    return none(
      "and the pipeline this item runs has no implementation right after its investigation".into(),
    );
  }

  let Some(service) = service else {
    return none("and no job service is named to read it from".into());
  };
  let Some(source) = service.item(from).await.map_err(|why| Unplanned::Unread(why.to_string()))? else {
    return none("which does not exist".into());
  };
  let account = |item: &Value| {
    named_by(&item["labels"], ACCOUNT_LABEL).and_then(|account| account.trim().parse::<i64>().ok())
  };

  if account(&source) != account(item) {
    return none("which is another account's".into());
  }

  let fault = |why: sea_orm::DbErr| Unplanned::Failed(why.to_string());
  let finished = one(
    db,
    r#"SELECT "id", "review_finding" FROM "jobs"
       WHERE "item_id" = $1 AND "review_finding" <> '' ORDER BY "id" DESC LIMIT 1"#,
    vec![from.into()],
  )
  .await
  .map_err(|why| Unplanned::Failed(why.detail))?;

  if let Some(row) = finished {
    let job: i64 = row.try_get("", "id").map_err(fault)?;
    let report: String = row.try_get("", "review_finding").map_err(fault)?;
    let said = crate::job_review::surrounding(item).join("\n\n");

    return Ok(fill_marks(
      &JOB_REVIEW.planned_finding,
      &[
        ("item", &from.to_string()),
        ("job", &job.to_string()),
        ("said", &said),
        ("report", &report),
      ],
    ));
  }

  let live = one(
    db,
    r#"SELECT "id" FROM "jobs" WHERE "item_id" = $1 AND "state" IN ('starting', 'running', 'reviewing')"#,
    vec![from.into()],
  )
  .await
  .map_err(|why| Unplanned::Failed(why.detail))?;

  match live {
    Some(_) => none("whose investigation is still under way; file again once it has finished".into()),
    None => none("which has no finished investigation".into()),
  }
}
