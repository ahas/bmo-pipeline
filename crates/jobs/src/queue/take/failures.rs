use super::ask::{Ask, by_question, shown};
use super::{FAILED_PREFIX, PENDING};
use crate::watches::queue_idle::{Open, Standing};
use agency_server::queue::settings;
use sea_orm::DatabaseConnection;
use std::collections::{BTreeMap, BTreeSet};
use store::one;

/// Which road of the take failed an item — and so, which working of that same road lets the failure go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Step {
  /// The ask would not be put, or would not be told again.
  Ask,
  /// The question of an ask that no longer holds would not be taken back.
  Withdraw,
  /// An answer `start` kept for its block to pass would not go out.
  Kept,
  /// The wait a `wait` answer left on the item would not be read, or would not come off.
  Wait,
  /// An answer that came on an event would not be carried out.
  Answer,
}

/// One item the take could not work: the road that failed, what is said of it, and the moment it was kept, from
/// which an ask's being told again is read.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct Failure {
  step: Step,
  said: String,
  at: i64,
}

impl Failure {
  /// The record of a failure of `step` said as `said`, kept from this moment.
  pub(super) fn of(step: Step, said: impl Into<String>) -> Self {
    Self {
      step,
      said: said.into(),
      at: agency_server::now_ms(),
    }
  }

  /// The record as it is kept: the shape `read` takes back, so a row never stands without the road it names.
  fn written(&self) -> Result<String, String> {
    serde_json::to_string(self).map_err(|why| why.to_string())
  }

  /// The record as the store keeps it; none where the row holds no such record, which is no failure anything can
  /// say a next step would mend, and so goes.
  fn read(held: &str) -> Option<Self> {
    serde_json::from_str(held).ok()
  }

  /// Whether what stood in the way has been worked: this road brought off for this item, or the item gone from the
  /// queue, where the take has nothing left to work on it. `ask` is the item's last ask of whatever state, `item`
  /// the item as this look read it — none where it stood in no open list — and `cleared` whether this look took
  /// its wait off. A look that never came to the item, because no seat stood free to ask with or because the item
  /// waits behind others in the order, mends nothing.
  fn mended(&self, ask: Option<&Ask>, item: Option<&Open>, cleared: bool) -> bool {
    let Some(item) = item else { return true };

    let standing = |wanted: &str| ask.is_some_and(|ask| ask.state == wanted);

    match self.step {
      // The ask is up and was told since the look that could not put it, or the item was set to wait: an item at
      // wait has no ask left to put, so its failure and the owner's notice go with the wait rather than standing
      // in place of why it waits.
      Step::Ask => {
        item.waiting_why.is_some()
          || ask.is_some_and(|ask| (ask.state == "open" || ask.state == PENDING) && ask.told_at >= self.at)
      }
      // Nothing stands to be taken back any more, or the kept answer is no longer kept.
      Step::Withdraw => !standing("open") && !standing(PENDING),
      Step::Kept => !standing(PENDING),
      // The wait it could not read or take off is off the item, whether this look took it or another hand did.
      Step::Wait => item.waiting_why.is_none() || cleared,
      // The answer is no longer lying untouched in an open ask.
      Step::Answer => !standing("open"),
    }
  }
}

/// Which items the take could not work, by their numbers, and what is said of each: the minute pass reads this for
/// the standing, so a failure stands on the item's row until the road that failed is worked.
pub async fn failures(db: &DatabaseConnection) -> Result<BTreeMap<i64, String>, String> {
  let mut held = BTreeMap::new();

  for (number, kept) in kept_failures_of(db).await? {
    held.insert(number, kept.said);
  }

  Ok(held)
}

/// Every failed item as its record stands kept: each row that reads as one, keyed by the item it was written for.
async fn kept_failures_of(db: &DatabaseConnection) -> Result<BTreeMap<i64, Failure>, String> {
  let rows = failure_rows(db).await?;

  Ok(rows.into_iter().filter_map(|(number, kept)| Some((number, kept?))).collect())
}

// Every failure row kept, by its item, with the failure it reads as where it reads as one.
async fn failure_rows(db: &DatabaseConnection) -> Result<Vec<(i64, Option<Failure>)>, String> {
  let mut rows = Vec::new();

  for number in settings::numbered(db, FAILED_PREFIX).await.map_err(|why| why.detail)? {
    let key = format!("{FAILED_PREFIX}{number}");
    let Some(record) = settings::get(db, &key).await.map_err(|why| why.detail)? else {
      continue;
    };

    rows.push((number, Failure::read(&record)));
  }

  Ok(rows)
}

/// The failures of this look kept: each new one written, and each standing from an earlier look let go only by the
/// road that failed having been worked for that item since, or by the item gone from the queue. A look that never
/// came to the item — no seat stood free to ask with, the item waiting behind others in the order — leaves the
/// failure standing, so the owner is told once and not again every time a seat comes and goes (docs/agent-control.md,
/// 「A take that cannot work an item says so」).
pub(super) async fn kept_failures(
  db: &DatabaseConnection,
  failed: &BTreeMap<i64, Failure>,
  standing: &Standing,
  cleared: &BTreeSet<i64>,
) -> Result<(), String> {
  let items: BTreeMap<i64, &Open> = standing.open.iter().map(|item| (item.id, item)).collect();

  for (number, kept) in failure_rows(db).await? {
    let mend = match kept {
      // A row naming no road of the take is no failure anything can say has been worked, and goes.
      None => true,
      // A failure this look met again is rewritten below, from this look's moment.
      Some(_) if failed.contains_key(&number) => false,
      Some(kept) => kept.mended(
        last_ask(db, number).await?.as_ref(),
        items.get(&number).copied(),
        cleared.contains(&number),
      ),
    };

    if mend {
      settings::forget(db, &format!("{FAILED_PREFIX}{number}"))
        .await
        .map_err(|why| why.detail)?;
    }
  }

  for (number, failure) in failed {
    settings::set(db, &format!("{FAILED_PREFIX}{number}"), &failure.written()?)
      .await
      .map_err(|why| why.detail)?;
  }

  Ok(())
}

/// Whether `item`'s last ask stands, of whatever state: what a failed road is read against to say whether it has
/// since been worked.
async fn last_ask(db: &DatabaseConnection, item: i64) -> Result<Option<Ask>, String> {
  one(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "item_id" = $1 ORDER BY "id" DESC LIMIT 1"#,
    vec![item.into()],
  )
  .await
  .map_err(|why| why.detail)?
  .as_ref()
  .map(shown)
  .transpose()
  .map_err(|why| why.detail)
}

/// The answer that could not be carried out kept as its item's failure, so the item says so on its row and the
/// next look takes it up again. An answer comes on an event, outside any look's own set of items, so it is added
/// to what stands rather than written over it (docs/agent-control.md, 「A take that cannot work an item says so」).
pub async fn answer_failed(db: &DatabaseConnection, question: i64, why: &str) -> Result<(), String> {
  let Some(ask) = by_question(db, question).await.map_err(|fault| fault.detail)? else {
    return Ok(());
  };

  let kept = Failure::of(Step::Answer, format!("its answer would not be carried out: {why}"));

  settings::set(db, &format!("{FAILED_PREFIX}{}", ask.item), &kept.written()?)
    .await
    .map_err(|fault| fault.detail)
}
