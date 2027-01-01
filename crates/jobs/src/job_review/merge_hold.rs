//! The merge held while what the item's `merge-after` label names has not come about (agency's docs/job-review.md,
//! 「The close's send」).

use super::WAIT_CLOSE;
use super::moves::stands_waiting;
use super::questions::given_up;
use super::standing::Standing;
use crate::control::work::noted_line;
use crate::merge_waits::{self, Judged};
use agency_server::control::Refused;
use agency_server::places::Ground;
use agency_server::queue::merge_order::LABEL;
use agency_server::queue::orderer::JobService;
use sea_orm::DatabaseConnection;
use serde_json::Value;
use server_base::settings;

// The item and its judged label; none where it carries none.
async fn read(
  db: &DatabaseConnection,
  service: &JobService,
  id: i64,
) -> Result<Option<(Value, Judged)>, String> {
  let Some(item) = service.item(id).await? else { return Ok(None) };
  let Some(label) = item["labels"][LABEL].as_str() else { return Ok(None) };
  let judged = merge_waits::judge(db, service, id, label).await?;

  Ok(Some((item, judged)))
}

/// Whether the job's merge is held. A held job stands waiting on its close with its checkout given up, so the pass
/// over the waiting reviews asks again; a read that fails holds the merge too.
pub(super) async fn holds(ground: &Ground, id: i64, standing: &mut Standing) -> Result<bool, Refused> {
  let (db, vars) = (&ground.db, ground.vars());
  // With no supervisors' token nothing is permitted, so there is nothing to hold.
  let Some(service) = JobService::of_supervisor(vars) else { return Ok(false) };
  let key = merge_waits::said_key(id);
  let kept = settings::get(db, &key).await.map_err(|why| Refused::failed(why.detail))?;
  let read = match read(db, &service, standing.item).await {
    Ok(read) => read,
    Err(why) => {
      eprintln!("job {id}: the close waits: what its merge waits for was not read: {why}");
      wait_on_close(db, id, standing).await?;

      return Ok(true);
    }
  };
  let labelled = read.is_some();
  let Some((item, judged)) = read.filter(|(_, judged)| judged.holds()) else {
    settings::forget(db, &merge_waits::back_key(id))
      .await
      .map_err(|why| Refused::failed(why.detail))?;

    if kept.is_some() || labelled {
      settings::forget(db, &key).await.map_err(|why| Refused::failed(why.detail))?;
      merge_waits::withdraw(db, vars, standing.item).await;
    }

    return Ok(false);
  };

  wait_on_close(db, id, standing).await?;

  if !standing.parked && given_up(db, id, standing.assignment).await {
    standing.parked = true;
    println!("job {id}: gave its checkout {} up while its merge waits", standing.worker);
  }

  let said = judged.waits_said();

  if kept.as_ref() != Some(&said) {
    settings::set(db, &key, &said).await.map_err(|why| Refused::failed(why.detail))?;
    noted_line(ground, id, &format!("Its merge waits for {said}")).await;
  }

  tell_left(ground, id, &service, &item, &said).await?;

  if let Err(why) = merge_waits::tell(db, vars, &service, &item, &judged.label, &judged.reasons()).await {
    eprintln!("job {id}: its merge wait was not told: {why}");
  }

  Ok(true)
}

// The word that only the merge is left, owed once to a job sent back out of its wait and passed again; kept for
// the next pass over the waiting reviews where it could not be owed.
async fn tell_left(
  ground: &Ground,
  id: i64,
  service: &JobService,
  item: &Value,
  waits: &str,
) -> Result<(), Refused> {
  let (db, key) = (&ground.db, merge_waits::back_key(id));

  if settings::get(db, &key).await.map_err(|why| Refused::failed(why.detail))?.is_none() {
    return Ok(());
  }

  match merge_waits::tell_left(db, ground.vars(), service, item, waits).await {
    Ok(()) => settings::forget(db, &key).await.map_err(|why| Refused::failed(why.detail))?,
    Err(why) => eprintln!("job {id}: that only its merge is left was not told: {why}"),
  }

  Ok(())
}

// The row put to wait on its close, once: the moment the wait began stands while it lasts.
async fn wait_on_close(db: &DatabaseConnection, id: i64, standing: &mut Standing) -> Result<(), Refused> {
  if standing.waits.as_deref() != Some(WAIT_CLOSE) {
    stands_waiting(db, id, WAIT_CLOSE).await?;
    standing.waits = Some(WAIT_CLOSE.to_owned());
    standing.check = None;
  }

  Ok(())
}
