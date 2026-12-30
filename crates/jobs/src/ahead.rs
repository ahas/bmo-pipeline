//! The jobs other jobs wait for told to the testbed, which gives their runs a test slot first: the checkouts of
//! every job at work whose item another waits for and whose change is not merged (docs/api.md, 「assignments and
//! jobs」).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use policy::stage_time::STAGE_TIME;

use crate::merge_waits;
use crate::queue::stage_waits;
use crate::test_line;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;

// The last failure said, so one that stays is said once.
static FAILED: Mutex<Option<String>> = Mutex::new(None);

/// The whole set told anew, an empty one too, so a job no longer waited for loses its place.
pub async fn pass(ground: &Ground) -> Result<(), String> {
  let Some(service) = JobService::of(ground.vars()) else { return Ok(()) };
  let checkouts = checkouts(ground, &service).await?;
  let Some(mut asked) = test_line::testbed(ground.vars(), &ground.roots.home) else {
    return Ok(());
  };

  asked.arg("ahead");

  for checkout in &checkouts {
    asked.arg("--checkout").arg(checkout);
  }

  let output = asked.stdin(std::process::Stdio::null()).kill_on_drop(true).output();
  let failed = match tokio::time::timeout(Duration::from_secs(STAGE_TIME.testbed_seconds), output).await {
    Ok(Ok(output)) if output.status.success() => None,
    Ok(Ok(output)) => Some(String::from_utf8_lossy(&output.stderr).trim().to_owned()),
    Ok(Err(why)) => Some(why.to_string()),
    Err(_) => Some("it did not answer in time".to_owned()),
  };

  if let Ok(mut before) = FAILED.lock()
    && *before != failed
  {
    if let Some(why) = &failed {
      eprintln!("jobs waited for: the testbed was not told: {why}");
    }

    *before = failed;
  }

  Ok(())
}

// The checkouts of the jobs at work that another item waits for.
async fn checkouts(ground: &Ground, service: &JobService) -> Result<Vec<PathBuf>, String> {
  let db = &ground.db;
  let jobs: BTreeMap<i64, (i64, i64)> = store::all(
    db,
    &format!(
      r#"SELECT "id", "item_id", "assignment_id" FROM "jobs" WHERE "state" IN {}"#,
      agency_server::job_facts::LIVE
    ),
    vec![],
  )
  .await
  .map_err(|why| why.detail)?
  .iter()
  .filter_map(|row| {
    Some((
      row.try_get::<i64>("", "item_id").ok()?,
      (row.try_get("", "id").ok()?, row.try_get("", "assignment_id").ok()?),
    ))
  })
  .collect();

  if jobs.is_empty() {
    return Ok(Vec::new());
  }

  let stages = stage_waits::every(db).await?;
  let mut items = service.every_page("/items", &[("state", "open")]).await?;

  for item in jobs.keys() {
    items.extend(service.item(*item).await?);
  }

  let mut awaited: BTreeSet<i64> =
    items.iter().flat_map(|item| merge_waits::awaited(item, &stages)).collect();

  awaited.extend(crate::same_files::launches(db).await?.into_values().flatten().map(|file| file.item));

  let mut checkouts = Vec::new();

  for (item, (job, assignment)) in jobs.iter().filter(|(item, _)| awaited.contains(item)) {
    let found = service.item(*item).await?;

    if merge_waits::state_of(*item, found.as_ref()) != merge_waits::State::Pending {
      continue;
    }

    let held = crate::job_review::held_checkouts(db, *job, *assignment).await;

    checkouts.extend(held.into_iter().map(|(_, path)| path));
  }

  Ok(checkouts)
}
