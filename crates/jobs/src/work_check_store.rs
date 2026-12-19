//! The checks run when a coder says the work is done, as the store keeps them (docs/api.md, 「Work checks」): one
//! row to a check, which the policy seeds once and the owner then changes or removes.

use sea_orm::DatabaseConnection;
use store::{Fault, all, one, run};

use agency_server::now_ms;
use bmo_agency_client::{WorkCheck, WorkCheckChange, WorkCheckCreate};

fn read(row: &sea_orm::QueryResult) -> Result<WorkCheck, Fault> {
  let text: String = row.try_get("", "repositories")?;
  let repositories = serde_json::from_str(&text)
    .map_err(|why| Fault::new(format!("a work check's repositories are stored unreadable: {why}")))?;

  Ok(WorkCheck {
    name: row.try_get("", "name")?,
    label: row.try_get("", "label")?,
    command: row.try_get("", "command")?,
    words: row.try_get("", "words")?,
    repositories,
    once: row.try_get("", "once")?,
    enabled: row.try_get("", "enabled")?,
    timeout_seconds: row.try_get("", "timeout_seconds")?,
    updated_at: row.try_get("", "updated_at")?,
  })
}

fn listed(repositories: &[String]) -> Result<String, Fault> {
  serde_json::to_string(repositories)
    .map_err(|why| Fault::new(format!("a work check's repositories could not be written: {why}")))
}

/// Every check that stands, by name.
pub async fn every(db: &DatabaseConnection) -> Result<Vec<WorkCheck>, Fault> {
  all(db, r#"SELECT * FROM "work_checks" ORDER BY "name""#, vec![])
    .await?
    .iter()
    .map(read)
    .collect()
}

/// The check `name`, where one stands.
pub async fn named(db: &DatabaseConnection, name: &str) -> Result<Option<WorkCheck>, Fault> {
  one(db, r#"SELECT * FROM "work_checks" WHERE "name" = $1"#, vec![name.into()])
    .await?
    .as_ref()
    .map(read)
    .transpose()
}

/// Writes a new check; false where its name stands already.
pub async fn create(db: &DatabaseConnection, check: &WorkCheckCreate) -> Result<bool, Fault> {
  let written = run(
    db,
    r#"INSERT INTO "work_checks"
         ("name", "label", "command", "words", "repositories", "once", "enabled", "timeout_seconds", "updated_at")
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT ("name") DO NOTHING"#,
    vec![
      check.name.clone().into(),
      check.label.clone().into(),
      check.command.clone().into(),
      check.words.clone().into(),
      listed(&check.repositories)?.into(),
      check.once.into(),
      check.enabled.into(),
      check.timeout_seconds.into(),
      now_ms().into(),
    ],
  )
  .await?;

  Ok(written > 0)
}

/// Writes `change` over the check `name`; false where none stands.
pub async fn change(db: &DatabaseConnection, name: &str, change: &WorkCheckChange) -> Result<bool, Fault> {
  let written = run(
    db,
    r#"UPDATE "work_checks" SET "label" = $2, "command" = $3, "words" = $4, "repositories" = $5, "once" = $6,
         "enabled" = $7, "timeout_seconds" = $8, "updated_at" = $9
       WHERE "name" = $1"#,
    vec![
      name.into(),
      change.label.clone().into(),
      change.command.clone().into(),
      change.words.clone().into(),
      listed(&change.repositories)?.into(),
      change.once.into(),
      change.enabled.into(),
      change.timeout_seconds.into(),
      now_ms().into(),
    ],
  )
  .await?;

  Ok(written > 0)
}

/// Removes the check `name`, its seeded mark staying so an update never gives it back; false where none stands.
pub async fn remove(db: &DatabaseConnection, name: &str) -> Result<bool, Fault> {
  Ok(run(db, r#"DELETE FROM "work_checks" WHERE "name" = $1"#, vec![name.into()]).await? > 0)
}
