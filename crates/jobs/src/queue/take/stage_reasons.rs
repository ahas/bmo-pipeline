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
  // Read before the asks, since an ask is put before its stage names it.
  let waits = stage_waits::every(db).await?;
  let asks = standing_asks(db).await.map_err(|why| why.detail)?;
  let promised = crate::control::work::promised_seats(front.ground()).await?;
  let mut changed = BTreeSet::new();

  for mut wait in waits {
    let before = began
      .iter()
      .find(|one| one.job == wait.job && one.key == wait.key)
      .unwrap_or(&wait)
      .clone();
    // A question whose ask is open no longer holds nothing: the stage is read as any other.
    let closed = wait
      .question
      .filter(|question| !asks.iter().any(|ask| ask.state == "open" && ask.question == *question));

    wait.question = wait.question.filter(|_| closed.is_none());

    let held = (wait.question.is_none() && wait.why.is_none()).then(|| {
      let unasked = unasked.contains(&(wait.job, wait.key.clone()));

      stage_held(standing, &wait, &asks, &promised, unasked, now)
    });

    if closed.is_some() || wait.held.as_deref() != held {
      match stage_waits::note_held(db, wait.job, &wait.key, held, closed).await {
        Ok(true) => wait.held = held.map(str::to_owned),
        Ok(false) => continue,
        Err(why) => {
          eprintln!("queue: why the {} stage of job {} waits was not noted: {why}", wait.key, wait.job);

          continue;
        }
      }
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
