use super::Looking;
use super::answers::job_changed;
use super::ask::standing_asks;
use super::matching::stage_held;
use crate::queue::stage_waits::{self, StageWait};
use std::collections::BTreeSet;

/// Every stage wait left standing by a look given the code of what holds it, and each job whose reason or question
/// differs from what `began` held told as changed. `unasked` names the stages whose ask the look could not put.
pub(super) async fn noted(
  looking: &Looking<'_>,
  began: &[StageWait],
  unasked: &BTreeSet<(i64, String)>,
) -> Result<(), String> {
  let &Looking {
    db,
    front,
    standing,
    now,
    ..
  } = looking;
  let asks = standing_asks(db).await.map_err(|why| why.detail)?;
  let promised = crate::control::work::promised_seats(front.ground()).await?;
  let mut changed = BTreeSet::new();

  for mut wait in stage_waits::every(db).await? {
    let before = began
      .iter()
      .find(|one| one.job == wait.job && one.key == wait.key)
      .unwrap_or(&wait)
      .clone();
    let held = (wait.question.is_none() && wait.why.is_none()).then(|| {
      let unasked = unasked.contains(&(wait.job, wait.key.clone()));

      stage_held(standing, &wait, &asks, &promised, unasked, now)
    });

    if wait.held.as_deref() != held {
      if !stage_waits::note_held(db, wait.job, &wait.key, held).await? {
        continue;
      }

      wait.held = held.map(str::to_owned);
    }

    if (before.reason(), before.question) != (wait.reason(), wait.question) {
      changed.insert(wait.job);
    }
  }

  for job in changed {
    job_changed(front, job).await;
  }

  Ok(())
}
