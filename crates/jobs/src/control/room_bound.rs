//! What a supervisor of one room may work through the job routes: the items of its room alone (agency's
//! `docs/supervisors.md`, 「A supervisor of one room」). Any other caller passes unread.

use axum::http::StatusCode;
use serde_json::Value;
use store::one;

use agency_server::control::Refused;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::supervisors::{self, Supervisor};

async fn bound(ground: &Ground, name: &str) -> Result<Option<Supervisor>, Refused> {
  Ok(
    supervisors::named(&ground.db, name)
      .await?
      .filter(|supervisor| supervisor.bound_room.is_some()),
  )
}

fn elsewhere(supervisor: &Supervisor, what: &str) -> Refused {
  Refused::new(
    StatusCode::FORBIDDEN,
    format!("{} works the items of its own room alone, and {what}", supervisor.name),
  )
  .with_code("forbidden")
}

// The item as the job service holds it: one it holds none of, or cannot be asked, is no item of the room.
async fn read(ground: &Ground, supervisor: &Supervisor, item_id: i64) -> Result<Value, Refused> {
  let unread = |why: String| {
    Refused::new(StatusCode::BAD_GATEWAY, format!("item #{item_id} could not be read: {why}"))
      .with_code("upstream-failed")
  };
  let service =
    JobService::of(ground.vars()).ok_or_else(|| unread("no job service is named".to_owned()))?;

  service
    .item(item_id)
    .await
    .map_err(unread)?
    .ok_or_else(|| elsewhere(supervisor, &format!("item #{item_id} is none of them")))
}

async fn judge(ground: &Ground, supervisor: &Supervisor, item_id: i64) -> Result<Value, Refused> {
  let item = read(ground, supervisor, item_id).await?;

  if supervisors::may_work(supervisor, &item) {
    Ok(item)
  } else {
    Err(elsewhere(supervisor, &format!("item #{item_id} is none of them")))
  }
}

/// Refuses `name` an item that is none of its room.
pub(crate) async fn item(ground: &Ground, name: &str, item_id: i64) -> Result<(), Refused> {
  if let Some(supervisor) = bound(ground, name).await? {
    judge(ground, &supervisor, item_id).await?;
  }

  Ok(())
}

/// As `item`, and the item whose plan the launch would take is one of the room too.
pub(crate) async fn launch(ground: &Ground, name: &str, item_id: i64) -> Result<(), Refused> {
  let Some(supervisor) = bound(ground, name).await? else { return Ok(()) };
  let held = judge(ground, &supervisor, item_id).await?;

  if let Some(from) = crate::given_plan::pointed(&held) {
    judge(ground, &supervisor, from).await?;
  }

  Ok(())
}

/// As `item`, for the item of a job; a job the store holds none of is left to its route to refuse.
pub(crate) async fn job(ground: &Ground, name: &str, job_id: i64) -> Result<(), Refused> {
  if bound(ground, name).await?.is_none() {
    return Ok(());
  }

  let row = one(&ground.db, r#"SELECT "item_id" FROM "jobs" WHERE "id" = $1"#, vec![job_id.into()]).await?;

  match row {
    Some(row) => item(ground, name, row.try_get("", "item_id")?).await,
    None => Ok(()),
  }
}

/// Refuses a filing from anywhere but the room of `name`, or one taking its plan from an item of another.
pub(crate) async fn filing(
  ground: &Ground,
  name: &str,
  room: Option<i64>,
  labels: &Value,
) -> Result<(), Refused> {
  let Some(supervisor) = bound(ground, name).await? else { return Ok(()) };

  if room != supervisor.bound_room {
    return Err(elsewhere(&supervisor, "this filing is asked outside it"));
  }

  if let Some(from) = crate::given_plan::pointed(&serde_json::json!({ "labels": labels })) {
    judge(ground, &supervisor, from).await?;
  }

  Ok(())
}
