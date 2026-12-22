//! The pipelines as the store keeps them (docs/api.md, 「Pipelines」): each name with its latest version, and every
//! version written, never changed once written. A saved definition is checked, written as the next version and
//! stood in `pipeline_graph`, which a job reads its graph from; the policy's own pipeline is installed at take-up
//! unless somebody has written one under its name.

use std::collections::BTreeMap;

use policy::job_review::{Edge, JOB_REVIEW, Node, Pipeline};
use sea_orm::{DatabaseConnection, TransactionTrait};
use serde_json::{Value, json};
use store::{all, one, run};

use agency_server::{agent_roles, role_agents};

use crate::pipeline_graph;

/// The settings row that names the pipeline a job runs where its item names none; the policy's own pipeline's name
/// where there is none.
pub const DEFAULT_SETTING: &str = "job-pipeline-default";

// The longest label an owner is named by.
const OWNER_MOST: usize = 120;

/// The label as an owner's, where it can be one: an opaque text, not empty, with no slash or control character.
pub fn owner_label(label: &str) -> Option<&str> {
  let fits = !label.is_empty()
    && label.chars().count() <= OWNER_MOST
    && !label.contains('/')
    && !label.chars().any(char::is_control);

  fits.then_some(label)
}

/// The name an owner's pipeline is stored under, which no shared pipeline's name can be.
pub fn owned_name(owner: &str, name: &str) -> String {
  format!("{owner}/{name}")
}

/// The owner of the pipeline stored under `stored`; none for a shared one.
pub fn owner_of(stored: &str) -> Option<&str> {
  stored.split_once('/').map(|(owner, _)| owner)
}

/// The name of the pipeline stored under `stored` as it is shown, with no owner's label.
pub fn bare(stored: &str) -> &str {
  stored.split_once('/').map_or(stored, |(_, name)| name)
}

fn owner_setting(owner: &str) -> String {
  format!("{DEFAULT_SETTING}:{owner}")
}

// `pipeline` under its bare name, as a refusal names it.
fn shown(pipeline: &Pipeline) -> Pipeline {
  Pipeline {
    name: bare(&pipeline.name).to_owned(),
    ..pipeline.clone()
  }
}

/// What a version the installation wrote is marked `written_by`.
pub const INSTALLED_BY: &str = "install";

/// Why a pipeline could not be saved or read: its definition cannot be run, or the store could not be reached.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
  /// The definition is refused, in a sentence naming the node or edge and why.
  Invalid(String),
  Store(String),
}

impl std::fmt::Display for Failure {
  fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self {
      Self::Invalid(why) | Self::Store(why) => out.write_str(why),
    }
  }
}

impl From<store::Fault> for Failure {
  fn from(fault: store::Fault) -> Self {
    Self::Store(fault.detail)
  }
}

impl From<sea_orm::DbErr> for Failure {
  fn from(error: sea_orm::DbErr) -> Self {
    Self::Store(format!("the store's database: {error}"))
  }
}

/// The name of the pipeline a job runs where its item names none.
pub async fn default_name(db: &DatabaseConnection) -> Result<String, Failure> {
  let held = agency_server::queue::settings::get(db, DEFAULT_SETTING)
    .await
    .map_err(|why| Failure::Store(why.detail))?;

  Ok(
    held
      .filter(|name| !name.trim().is_empty())
      .unwrap_or_else(|| JOB_REVIEW.pipeline.name.clone()),
  )
}

/// Why `pipeline` cannot be saved: it cannot be run, or a node names a role or an agent the store does not hold.
pub async fn validate(db: &DatabaseConnection, pipeline: &Pipeline) -> Result<(), Failure> {
  pipeline_graph::verify(pipeline).map_err(Failure::Invalid)?;

  let name = &pipeline.name;
  let agents = role_agents::every(db).await.map_err(|why| Failure::Store(why.detail))?;

  for node in &pipeline.node {
    let key = &node.key;

    if !node.agent.is_empty() && !agent_roles::holds(db, &node.agent).await.map_err(Failure::from)? {
      return Err(Failure::Invalid(format!(
        "pipeline {name} has node {key} naming the role {}, which no role is called",
        node.agent
      )));
    }

    if let Some(seat) = &node.seat {
      let wanted = seat.trim().to_lowercase();
      let held = agents
        .iter()
        .any(|agent| agent.name == *seat || agent.shown().trim().to_lowercase() == wanted);

      if !held {
        return Err(Failure::Invalid(format!(
          "pipeline {name} has node {key} naming the agent {seat}, which no agent is called"
        )));
      }
    }
  }

  Ok(())
}

// A definition as the store keeps it: the nodes and the edges, with no name or version, which the rows hold.
fn definition(node: &[Node], edge: &[Edge]) -> Result<Value, Failure> {
  serde_json::to_value(json!({ "node": node, "edge": edge }))
    .map_err(|why| Failure::Store(format!("a pipeline's definition could not be written: {why}")))
}

// The pipeline a stored definition is, standing under `name` at `version`.
fn read(name: &str, version: i64, mut definition: Value) -> Result<Pipeline, Failure> {
  let said = bare(name);
  let Some(fields) = definition.as_object_mut() else {
    return Err(Failure::Store(format!("pipeline {said} version {version} is stored as no object")));
  };

  fields.insert("name".to_owned(), json!(name));
  fields.insert("version".to_owned(), json!(version));
  serde_json::from_value(definition)
    .map_err(|why| Failure::Invalid(format!("pipeline {said} version {version} cannot be read: {why}")))
}

fn parsed(text: &str, name: &str, version: i64) -> Result<Value, Failure> {
  serde_json::from_str(text).map_err(|why| {
    let said = bare(name);

    Failure::Store(format!("pipeline {said} version {version} is stored unreadable: {why}"))
  })
}

async fn lock<C: sea_orm::ConnectionTrait>(held: &C, name: &str) -> Result<(), Failure> {
  one(
    held,
    r#"SELECT pg_advisory_xact_lock(hashtext($1))"#,
    vec![format!("pipeline:{name}").into()],
  )
  .await?;
  Ok(())
}

// The version a new write under `name` takes: past every one written, removed ones too, so a name made again
// after it was removed never repeats a number.
async fn next<C: sea_orm::ConnectionTrait>(held: &C, name: &str) -> Result<i64, Failure> {
  let row = one(
    held,
    r#"SELECT COALESCE(MAX("version"), 0) + 1 AS "next" FROM "pipeline_versions" WHERE "name" = $1"#,
    vec![name.into()],
  )
  .await?;

  row
    .map(|row| row.try_get::<i64>("", "next"))
    .transpose()?
    .ok_or_else(|| Failure::Store("the next version could not be read".to_owned()))
}

async fn put<C: sea_orm::ConnectionTrait>(
  held: &C,
  pipeline: &Pipeline,
  stored: &Value,
  by: &str,
) -> Result<(), Failure> {
  let now = agency_server::now_ms();

  run(
    held,
    r#"INSERT INTO "pipeline_versions" ("name", "version", "definition", "written_by", "written_at")
       VALUES ($1, $2, $3::jsonb, $4, $5)"#,
    vec![
      pipeline.name.clone().into(),
      pipeline.version.into(),
      stored.to_string().into(),
      by.into(),
      now.into(),
    ],
  )
  .await?;
  run(
    held,
    r#"INSERT INTO "pipelines" ("name", "version", "removed_at") VALUES ($1, $2, NULL)
       ON CONFLICT ("name") DO UPDATE SET "version" = excluded."version", "removed_at" = NULL"#,
    vec![pipeline.name.clone().into(), pipeline.version.into()],
  )
  .await?;
  Ok(())
}

/// Saves `node` and `edge` as the next version of the pipeline `name`, written by `by`: checked, written in one
/// transaction, and stood where a job reads its graph from. The version it took.
pub async fn save(
  db: &DatabaseConnection,
  name: &str,
  node: Vec<Node>,
  edge: Vec<Edge>,
  by: &str,
) -> Result<i64, Failure> {
  let stored = definition(&node, &edge)?;
  let held = db.begin().await?;

  lock(&held, name).await?;

  let version = next(&held, name).await?;
  let pipeline = Pipeline {
    name: name.to_owned(),
    version,
    node,
    edge,
  };

  validate(db, &shown(&pipeline)).await?;
  put(&held, &pipeline, &stored, by).await?;
  held.commit().await?;
  pipeline_graph::install(pipeline).map_err(Failure::Invalid)?;
  Ok(version)
}

/// The latest version of the pipeline `name` that is not removed; none where there is none.
pub async fn current(db: &DatabaseConnection, name: &str) -> Result<Option<Pipeline>, Failure> {
  let Some(row) = one(
    db,
    r#"SELECT p."version", v."definition"::text AS "definition" FROM "pipelines" p
       JOIN "pipeline_versions" v ON v."name" = p."name" AND v."version" = p."version"
       WHERE p."name" = $1 AND p."removed_at" IS NULL"#,
    vec![name.into()],
  )
  .await?
  else {
    return Ok(None);
  };
  let version: i64 = row.try_get("", "version")?;
  let text: String = row.try_get("", "definition")?;

  read(name, version, parsed(&text, name, version)?).map(Some)
}

/// The pipeline a launch of `owner`'s runs, stood where a job reads its graph from: the one `label` names, the
/// owner's own before a shared one; else the one the owner chose; else the shared default. None where it is
/// removed or was never written. The policy's own pipeline is written first where nobody has written one under its
/// name, as take-up does.
pub async fn chosen(
  db: &DatabaseConnection,
  owner: Option<&str>,
  label: Option<&str>,
) -> Result<Option<Pipeline>, Failure> {
  let label = label.map(str::trim).filter(|label| !label.is_empty());
  let name = match (label, owner) {
    // A label names a pipeline and never an owner, so none reaches another owner's.
    (Some(label), _) if label.contains('/') => return Ok(None),
    (Some(label), Some(owner)) => {
      let own = owned_name(owner, label);

      if current(db, &own).await?.is_some() { own } else { label.to_owned() }
    }
    (Some(label), None) => label.to_owned(),
    (None, Some(owner)) => match owner_default(db, owner).await? {
      Some(name) => name,
      None => default_name(db).await?,
    },
    (None, None) => default_name(db).await?,
  };
  let mut found = current(db, &name).await?;

  if found.is_none() && name == JOB_REVIEW.pipeline.name {
    install_default(db).await?;
    found = current(db, &name).await?;
  }

  if let Some(pipeline) = &found {
    pipeline_graph::verify(&shown(pipeline)).map_err(Failure::Invalid)?;
    pipeline_graph::install(pipeline.clone()).map_err(Failure::Invalid)?;
  }

  Ok(found)
}

/// One version a pipeline was written as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Written {
  pub version: i64,
  pub written_by: String,
  /// Epoch milliseconds.
  pub written_at: i64,
}

/// A pipeline that is not removed: its name and its latest version's writing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
  pub name: String,
  pub latest: Written,
}

/// The shared pipelines that are not removed, by name.
pub async fn standing(db: &DatabaseConnection) -> Result<Vec<Standing>, Failure> {
  held_by(db, None).await
}

/// The pipelines of `owner` that are not removed, by name, each under its name with no owner's label.
pub async fn standing_of(db: &DatabaseConnection, owner: &str) -> Result<Vec<Standing>, Failure> {
  held_by(db, Some(owner)).await
}

// The standing pipelines of `owner`, the shared ones for none: a stored name holds a slash only after an owner.
async fn held_by(db: &DatabaseConnection, owner: Option<&str>) -> Result<Vec<Standing>, Failure> {
  let rows = all(
    db,
    r#"SELECT p."name", p."version", v."written_by", v."written_at" FROM "pipelines" p
       JOIN "pipeline_versions" v ON v."name" = p."name" AND v."version" = p."version"
       WHERE p."removed_at" IS NULL
         AND CASE WHEN $1 = '' THEN strpos(p."name", '/') = 0 ELSE starts_with(p."name", $1) END
       ORDER BY p."name""#,
    vec![owner.map(|owner| owned_name(owner, "")).unwrap_or_default().into()],
  )
  .await?;

  rows
    .iter()
    .map(|row| {
      Ok(Standing {
        name: bare(&row.try_get::<String>("", "name")?).to_owned(),
        latest: Written {
          version: row.try_get("", "version")?,
          written_by: row.try_get("", "written_by")?,
          written_at: row.try_get("", "written_at")?,
        },
      })
    })
    .collect()
}

/// Every name a pipeline of `owner`'s was ever written under, removed ones too, as stored.
pub async fn ever_of(db: &DatabaseConnection, owner: &str) -> Result<Vec<String>, Failure> {
  let rows = all(
    db,
    r#"SELECT "name" FROM "pipelines" WHERE starts_with("name", $1) ORDER BY "name""#,
    vec![owned_name(owner, "").into()],
  )
  .await?;

  rows.iter().map(|row| Ok(row.try_get("", "name")?)).collect()
}

/// Every version written under `name`, removed ones too, oldest first.
pub async fn written(db: &DatabaseConnection, name: &str) -> Result<Vec<Written>, Failure> {
  let rows = all(
    db,
    r#"SELECT "version", "written_by", "written_at" FROM "pipeline_versions" WHERE "name" = $1
       ORDER BY "version""#,
    vec![name.into()],
  )
  .await?;

  rows
    .iter()
    .map(|row| {
      Ok(Written {
        version: row.try_get("", "version")?,
        written_by: row.try_get("", "written_by")?,
        written_at: row.try_get("", "written_at")?,
      })
    })
    .collect()
}

/// The version `version` of the pipeline `name`, the latest where none is named; none where the pipeline is
/// removed, never written, or has no such version.
pub async fn version_of(
  db: &DatabaseConnection,
  name: &str,
  version: Option<i64>,
) -> Result<Option<Pipeline>, Failure> {
  let Some(latest) = current(db, name).await? else {
    return Ok(None);
  };

  match version {
    None => Ok(Some(latest)),
    Some(version) if version == latest.version => Ok(Some(latest)),
    Some(version) => {
      let Some(row) = one(
        db,
        r#"SELECT "definition"::text AS "definition" FROM "pipeline_versions"
           WHERE "name" = $1 AND "version" = $2"#,
        vec![name.into(), version.into()],
      )
      .await?
      else {
        return Ok(None);
      };
      let text: String = row.try_get("", "definition")?;

      read(name, version, parsed(&text, name, version)?).map(Some)
    }
  }
}

/// Whether a job that has not ended runs on the pipeline `name`, on any of its versions.
pub async fn in_use(db: &DatabaseConnection, name: &str) -> Result<bool, Failure> {
  let row = one(
    db,
    r#"SELECT EXISTS (
         SELECT 1 FROM "jobs"
         WHERE "state" IN ('starting', 'running', 'reviewing') AND "review_nodes" LIKE '{%'
           AND "review_nodes"::jsonb ->> 'pipeline' = $1
       ) AS "used""#,
    vec![name.into()],
  )
  .await?;

  Ok(row.map(|row| row.try_get::<bool>("", "used")).transpose()?.unwrap_or(false))
}

/// Marks the pipeline `name` removed, keeping its versions, and takes it off where a job reads the pipeline its name
/// stands for. Whether the pipeline stood to be removed.
pub async fn remove(db: &DatabaseConnection, name: &str) -> Result<bool, Failure> {
  let held = db.begin().await?;

  lock(&held, name).await?;

  let marked = run(
    &held,
    r#"UPDATE "pipelines" SET "removed_at" = $2 WHERE "name" = $1 AND "removed_at" IS NULL"#,
    vec![name.into(), agency_server::now_ms().into()],
  )
  .await?;

  // An owner that chose a shared pipeline is left with no choice once it is removed.
  run(
    &held,
    r#"DELETE FROM "settings" WHERE starts_with("key", $1) AND "value" = $2"#,
    vec![owner_setting("").into(), name.into()],
  )
  .await?;
  held.commit().await?;

  Ok(marked > 0)
}

/// Removes every pipeline of `owner`'s and the owner's choice of a default, in one transaction.
pub async fn remove_owned(db: &DatabaseConnection, owner: &str) -> Result<(), Failure> {
  let held = db.begin().await?;

  run(
    &held,
    r#"UPDATE "pipelines" SET "removed_at" = $2 WHERE starts_with("name", $1) AND "removed_at" IS NULL"#,
    vec![owned_name(owner, "").into(), agency_server::now_ms().into()],
  )
  .await?;
  agency_server::queue::settings::forget(&held, &owner_setting(owner))
    .await
    .map_err(|why| Failure::Store(why.detail))?;
  held.commit().await?;

  Ok(())
}

/// Names `name` as the pipeline a job runs where its item names none.
pub async fn set_default(db: &DatabaseConnection, name: &str) -> Result<(), Failure> {
  agency_server::queue::settings::set(db, DEFAULT_SETTING, name)
    .await
    .map_err(|why| Failure::Store(why.detail))
}

/// The stored name of the pipeline `owner` chose for the jobs whose items name none; none where no choice is made.
pub async fn owner_default(db: &DatabaseConnection, owner: &str) -> Result<Option<String>, Failure> {
  agency_server::queue::settings::get(db, &owner_setting(owner))
    .await
    .map_err(|why| Failure::Store(why.detail))
}

/// Names the pipeline stored under `name` as `owner`'s default, or takes the choice back for none.
pub async fn set_owner_default(
  db: &DatabaseConnection,
  owner: &str,
  name: Option<&str>,
) -> Result<(), Failure> {
  let key = owner_setting(owner);
  let written = match name {
    Some(name) => agency_server::queue::settings::set(db, &key, name).await,
    None => agency_server::queue::settings::forget(db, &key).await,
  };

  written.map_err(|why| Failure::Store(why.detail))
}

/// Stands every version the store holds where a job reads its graph from, the pipelines not removed as the ones
/// their names stand for. A version that cannot be run is left out and named in the answer.
pub async fn load_all(db: &DatabaseConnection) -> Result<Vec<String>, Failure> {
  let removed: Vec<String> =
    all(db, r#"SELECT "name" FROM "pipelines" WHERE "removed_at" IS NOT NULL"#, vec![])
      .await?
      .iter()
      .map(|row| row.try_get::<String>("", "name"))
      .collect::<Result<_, _>>()?;
  let rows = all(
    db,
    r#"SELECT "name", "version", "definition"::text AS "definition" FROM "pipeline_versions"
       ORDER BY "name", "version""#,
    vec![],
  )
  .await?;
  let mut left_out = Vec::new();

  for row in &rows {
    let name: String = row.try_get("", "name")?;
    let version: i64 = row.try_get("", "version")?;
    let text: String = row.try_get("", "definition")?;
    let stood = read(&name, version, parsed(&text, &name, version)?)
      .and_then(|pipeline| pipeline_graph::install(pipeline).map_err(Failure::Invalid));

    if let Err(why) = stood {
      left_out.push(why.to_string());
    }
  }

  removed.iter().for_each(|name| pipeline_graph::retire(name));
  Ok(left_out)
}

/// Writes the policy's own pipeline as the store's where nobody has written one under its name: the first version
/// where there is none, a new version where every version written was the installation's and the policy's
/// definition is not the latest of them. A pipeline somebody saved a version of, or removed, is left as it is.
pub async fn install_default(db: &DatabaseConnection) -> Result<(), Failure> {
  install_pipeline(db, &JOB_REVIEW.pipeline).await
}

/// `install_default` for any pipeline of the policy's kind: `own` is the definition the installation holds.
pub async fn install_pipeline(db: &DatabaseConnection, own: &Pipeline) -> Result<(), Failure> {
  let stored = definition(&own.node, &own.edge)?;
  let held = db.begin().await?;

  lock(&held, &own.name).await?;

  let removed = one(
    &held,
    r#"SELECT "removed_at" IS NOT NULL AS "removed" FROM "pipelines" WHERE "name" = $1"#,
    vec![own.name.clone().into()],
  )
  .await?;

  if removed.map(|row| row.try_get::<bool>("", "removed")).transpose()?.unwrap_or(false) {
    return Ok(());
  }

  let versions = all(
    &held,
    r#"SELECT "version", "definition"::text AS "definition", "written_by" FROM "pipeline_versions"
       WHERE "name" = $1 ORDER BY "version""#,
    vec![own.name.clone().into()],
  )
  .await?;
  let mut kept: BTreeMap<i64, (Value, String)> = BTreeMap::new();

  for row in &versions {
    let version: i64 = row.try_get("", "version")?;
    let text: String = row.try_get("", "definition")?;

    kept.insert(version, (parsed(&text, &own.name, version)?, row.try_get("", "written_by")?));
  }

  if kept.values().any(|(_, by)| by != INSTALLED_BY) {
    return Ok(());
  }

  let version = match kept.last_key_value() {
    Some((_, (latest, _))) if *latest == stored => return Ok(()),
    Some((version, _)) => version + 1,
    None => 1,
  };
  let pipeline = Pipeline {
    name: own.name.clone(),
    version,
    node: own.node.clone(),
    edge: own.edge.clone(),
  };

  pipeline_graph::verify(&pipeline).map_err(Failure::Invalid)?;
  put(&held, &pipeline, &stored, INSTALLED_BY).await?;
  held.commit().await?;
  Ok(())
}
