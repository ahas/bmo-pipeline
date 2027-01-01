//! A stage waiting for its supervisor to give it a seat: a job whose stage names no agent does not ask the line
//! for one by its role or model alone, and stands with this record written until the supervisor names the agent
//! (docs/job-review.md, 「Stages」). One record stands a stage, kept as a settings row under its job and stage key.

use std::collections::BTreeMap;

use sea_orm::{ConnectionTrait, DatabaseConnection};

use crate::queue::take::{CODE_ANSWER, CODE_COULD_START, CODE_SAME_FILES, CODE_WAIT};
use crate::same_files::SharedFile;
use server_base::settings;

/// The settings key prefix each stage wait is kept under, `<job>:<key>` after it: the job's number and the stage
/// node's key, or the branch node's key for a fork.
pub const PREFIX: &str = "stage_seat_wait:";

/// One stage waiting for the supervisor to give it a seat.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct StageWait {
  pub job: i64,
  pub item: i64,
  /// The stage node's key, or the branch node's key for a fork.
  pub key: String,
  pub role: String,
  /// The model the stage names, none where it names none or the model no seat of its role runs.
  pub model: Option<String>,
  pub place: String,
  pub account: Option<i64>,
  /// The node the job's checkout stands on.
  pub node: Option<String>,
  /// The moment the wait was written, in epoch milliseconds.
  pub since: i64,
  /// The question the take put to the supervisor for this wait, none where it has not asked yet.
  pub question: Option<i64>,
  /// The moment the supervisor answered `wait`, none where it has not been answered so.
  pub waited_at: Option<i64>,
  /// The reason the supervisor gave with `wait`, the first line of its answer.
  #[serde(default)]
  pub why: Option<String>,
  /// What the answer named, as `take::kept` writes it; none where it named nothing.
  #[serde(default)]
  pub waiting_for: Option<String>,
  /// The seat whose ask the `wait` answered, which a part naming that seat is judged against.
  #[serde(default)]
  pub asked: Option<String>,
  /// The moment an answer to the ask was refused, which the stage is not asked about again until
  /// `ask_again_seconds` after.
  #[serde(default)]
  pub refused_at: Option<i64>,
  /// The agent another job holds, where the stage names it and still waits in its line.
  #[serde(default)]
  pub busy: Option<String>,
  /// The code the take's last look found this stage held by, none while its question or its `wait` answer says it
  /// itself and before any look read it.
  #[serde(default)]
  pub held: Option<String>,
  /// The files an earlier job changes, which this stage waits for; none where it waits for no such thing, and an
  /// empty list once they are free and its checkouts are still to be brought forward.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub files: Option<Vec<SharedFile>>,
  /// The moment the orderer was told of the long wait for those files, none where not yet.
  #[serde(default)]
  pub told_at: Option<i64>,
}

impl StageWait {
  /// The code that tells why the stage still waits: its open ask, else its `wait` answer, else what the take last
  /// found; none for a job waiting in a busy agent's line that no look has read (docs/api.md, 「assignments and
  /// jobs」).
  pub fn reason(&self) -> Option<&str> {
    if self.files.is_some() {
      return Some(CODE_SAME_FILES);
    }

    if self.question.is_some() {
      return Some(CODE_ANSWER);
    }

    if self.why.is_some() {
      return Some(CODE_WAIT);
    }

    match &self.held {
      Some(code) => Some(code),
      None => self.busy.is_none().then_some(CODE_COULD_START),
    }
  }
}

fn record_key(job: i64, key: &str) -> String {
  format!("{PREFIX}{job}:{key}")
}

/// The record written under its job and stage key, whatever stood there before.
pub async fn write(db: &impl ConnectionTrait, wait: &StageWait) -> Result<(), String> {
  let text = serde_json::to_string(wait).map_err(|why| why.to_string())?;

  settings::set(db, &record_key(wait.job, &wait.key), &text)
    .await
    .map_err(|why| why.detail)
}

/// The record written under its job and stage key as a restart writes it: where a record of the same job and key
/// stands, its moment, question and answer carry over and only what the new record is made of is replaced.
pub async fn write_again(db: &impl ConnectionTrait, wait: &StageWait) -> Result<(), String> {
  let mut next = wait.clone();

  if let Some(before) = read(db, wait.job, &wait.key).await? {
    next.since = before.since;
    next.question = before.question;
    next.waited_at = before.waited_at;
    next.why = before.why;
    next.waiting_for = before.waiting_for;
    next.asked = before.asked;
    next.refused_at = before.refused_at;
    next.held = before.held;
    next.told_at = before.told_at;
  }

  write(db, &next).await
}

/// The held code of the job's stage record changed to `held`, and its question `closed` taken off where it still
/// names it.
pub async fn note_held(
  db: &DatabaseConnection,
  job: i64,
  key: &str,
  held: Option<&str>,
  closed: Option<i64>,
) -> Result<bool, String> {
  change(db, job, key, |wait| {
    wait.held = held.map(str::to_owned);
    wait.question = wait.question.filter(|question| Some(*question) != closed);
  })
  .await
}

/// The job's stage record changed, only where it still reads as it was read here: one forgotten or rewritten
/// meanwhile is left as it stands.
pub async fn change(
  db: &DatabaseConnection,
  job: i64,
  key: &str,
  changed: impl FnOnce(&mut StageWait),
) -> Result<bool, String> {
  let name = record_key(job, key);
  let Some(text) = settings::get(db, &name).await.map_err(|why| why.detail)? else {
    return Ok(false);
  };
  let Ok(mut wait) = serde_json::from_str::<StageWait>(&text) else { return Ok(false) };

  changed(&mut wait);

  let next = serde_json::to_string(&wait).map_err(|why| why.to_string())?;
  let written = store::run(
    db,
    r#"UPDATE "settings" SET "value" = $1 WHERE "key" = $2 AND "value" = $3"#,
    vec![next.into(), name.into(), text.into()],
  )
  .await
  .map_err(|why| why.to_string())?;

  Ok(written > 0)
}

/// The record of the job's stage gone, where there was one.
pub async fn forget(db: &impl ConnectionTrait, job: i64, key: &str) -> Result<(), String> {
  settings::forget(db, &record_key(job, key)).await.map_err(|why| why.detail)
}

/// The job's records of a stage waiting for a busy agent gone, its waits for a seat to be named left standing.
pub async fn forget_busy(db: &impl ConnectionTrait, job: i64) -> Result<(), String> {
  for wait in every(db).await? {
    if wait.job == job && wait.busy.is_some() {
      forget(db, job, &wait.key).await?;
    }
  }

  Ok(())
}

/// The record written under its job and stage key, where one stands.
pub async fn read(db: &impl ConnectionTrait, job: i64, key: &str) -> Result<Option<StageWait>, String> {
  let Some(text) = settings::get(db, &record_key(job, key)).await.map_err(|why| why.detail)? else {
    return Ok(None);
  };

  Ok(serde_json::from_str(&text).ok())
}

/// Every stage wait standing, oldest first: by the moment it was written, then by job and stage key.
pub async fn every(db: &impl ConnectionTrait) -> Result<Vec<StageWait>, String> {
  let mut waits = vec![];

  for name in settings::named(db, PREFIX).await.map_err(|why| why.detail)? {
    let record = format!("{PREFIX}{name}");
    let Some(text) = settings::get(db, &record).await.map_err(|why| why.detail)? else {
      continue;
    };
    let Ok(wait) = serde_json::from_str::<StageWait>(&text) else {
      continue;
    };

    waits.push(wait);
  }

  waits.sort_by(|a, b| (a.since, a.job, &a.key).cmp(&(b.since, b.job, &b.key)));

  Ok(waits)
}

/// The oldest stage wait of each job, by the job's number.
pub async fn oldest_of_jobs(db: &impl ConnectionTrait) -> Result<BTreeMap<i64, StageWait>, String> {
  let mut oldest = BTreeMap::new();

  for wait in every(db).await? {
    oldest.entry(wait.job).or_insert(wait);
  }

  Ok(oldest)
}
