//! What finished items left in the workbenches swept away (docs/worker-bench.md, 「An item's scratch」): every
//! item's scratch folder and its own databases on the store's cluster, once no job of the item is open, with
//! every empty workbench no agent's row names. Which items still stand open is read from agency's own jobs and
//! from the job service's items; where the job service cannot be read, no item's scratch is touched. A database
//! that stays is said once for each reason it stays.

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use policy::job_prompt::JOB_PROMPT;
use sea_orm::{ConnectionTrait, DatabaseConnection};
use store::all;

use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;
use server_base::Refusal;

// The job service's item states an item still stands in before it is finished. A finished item whose close
// waits for its batch deployment is not kept: the service's record leaves that phase standing long after the
// commit went live, so keeping by it would keep nearly every finished item's scratch.
const UNFINISHED: &str = "draft,open,leased,held";

/// What the settings row of a database that stays begins with, followed by its name; the row holds the line said.
pub const DATABASE_KEPT: &str = "database-cleanup-failed:";

/// Every item whose scratch may still be needed: each one agency holds a job open for, a lease kept among them,
/// and each one the job service holds unfinished. None where the deployment
/// names no job service or the service cannot be read, since a set read in part would sweep what is still
/// needed.
pub async fn open_items(ground: &Ground) -> Result<Option<BTreeSet<i64>>, Refusal> {
  let Some(service) = JobService::of(ground.vars()) else {
    return Ok(None);
  };
  let mut open: BTreeSet<i64> = crate::job_rows::items_held(&ground.db)
    .await?
    .iter()
    .filter_map(|row| row.try_get::<i64>("", "item_id").ok())
    .collect();

  match service.every_page("/items", &[("state", UNFINISHED)]).await {
    Ok(items) => open.extend(items.iter().filter_map(|item| item["id"].as_i64())),
    Err(why) => {
      eprintln!("agency: item scratch: the open items could not be read, so no item's scratch goes: {why}");

      return Ok(None);
    }
  }

  Ok(Some(open))
}

fn names(dir: &Path) -> Vec<String> {
  std::fs::read_dir(dir)
    .map(|entries| {
      entries
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect()
    })
    .unwrap_or_default()
}

// The item a scratch folder or a database name stands for: a whole number and nothing else.
fn item_of(name: &str) -> Option<i64> {
  (!name.is_empty() && name.bytes().all(|byte| byte.is_ascii_digit()))
    .then(|| name.parse().ok())
    .flatten()
}

/// What one look did: what it removed, and each line it said of a database that stays for a reason not said
/// before.
#[derive(Debug, Default)]
pub struct Pass {
  pub removed: Vec<String>,
  pub said: Vec<String>,
}

/// The sweep's memory: the open items the last look acted on, so a look with nothing changed does nothing,
/// and a process starting acts once.
#[derive(Default)]
pub struct Sweep {
  acted_for: Mutex<Option<BTreeSet<i64>>>,
}

impl Sweep {
  /// One look: every empty workbench no agent's row names removed, and where the open items are read and
  /// changed since the last look, every item's scratch folder and database whose item has no open job.
  /// What went and what was newly said is answered; what went is said on the process's output, what stays on its
  /// errors.
  pub async fn sweep(&self, ground: &Ground, databases: &impl ItemDatabases) -> Result<Pass, Refusal> {
    let benches = ground.roots.data.join("workbench");
    let mut pass = Pass {
      removed: empty_benches(ground, &benches).await?,
      said: vec![],
    };

    if let Some(open) = open_items(ground).await? {
      let changed = {
        let mut acted = self.acted_for.lock().unwrap_or_else(PoisonError::into_inner);
        let changed = acted.as_ref() != Some(&open);

        *acted = Some(open.clone());
        changed
      };

      if changed {
        pass.removed.extend(closed_scratches(&benches, &open));
        closed_databases(ground, databases, &open, &mut pass).await?;
      }
    }

    if !pass.removed.is_empty() {
      println!("agency: item scratch: removed what no open job needs: {}", pass.removed.join(", "));
    }

    Ok(pass)
  }
}

// Every workbench no checkout's row names that holds nothing; one that still holds anything stays, since what is
// inside is not agency's to judge.
async fn empty_benches(ground: &Ground, benches: &Path) -> Result<Vec<String>, Refusal> {
  let checkouts: BTreeSet<String> =
    agency_server::queue::workers::taken_names(&ground.db).await?.into_iter().collect();
  let mut removed = vec![];

  for bench in names(benches).into_iter().filter(|bench| !checkouts.contains(bench)) {
    let dir = benches.join(&bench);

    if dir.is_dir() && names(&dir).is_empty() && std::fs::remove_dir(&dir).is_ok() {
      removed.push(format!("{bench}/"));
    }
  }

  Ok(removed)
}

// Every item's scratch folder of every workbench whose item has no open job.
fn closed_scratches(benches: &Path, open: &BTreeSet<i64>) -> Vec<String> {
  let scratch = &JOB_PROMPT.workbench.scratch;
  let mut removed = vec![];

  for bench in names(benches) {
    let items = benches.join(&bench).join(scratch);

    for item in names(&items) {
      if !item_of(&item).is_some_and(|number| !open.contains(&number)) || !items.join(&item).is_dir() {
        continue;
      }

      match std::fs::remove_dir_all(items.join(&item)) {
        Ok(()) => removed.push(format!("{bench}/{scratch}/{item}")),
        Err(why) => eprintln!("agency: item scratch: {bench}/{scratch}/{item} could not be removed: {why}"),
      }
    }
  }

  removed
}

/// One item's database as the cluster holds it: its owner, the role the sweep acts as, and whether that role
/// has the owner's privileges, without which the cluster lets it drop nothing.
pub struct ItemDatabase {
  pub name: String,
  pub owner: String,
  pub role: String,
  pub droppable: bool,
}

/// Where the items' own databases stand: listed by the name they begin with, and dropped one by one.
pub trait ItemDatabases: Sync {
  /// Every database whose name begins with the prefix.
  fn list<'a>(
    &'a self,
    prefix: &'a str,
  ) -> impl Future<Output = Result<Vec<ItemDatabase>, Refusal>> + Send + 'a;

  /// One database dropped.
  fn drop<'a>(&'a self, name: &'a str) -> impl Future<Output = Result<(), String>> + Send + 'a;
}

/// The store's own cluster, reached on the store's connection: an item's database stands beside it.
pub struct StoreCluster<'a>(pub &'a DatabaseConnection);

impl ItemDatabases for StoreCluster<'_> {
  async fn list<'a>(&'a self, prefix: &'a str) -> Result<Vec<ItemDatabase>, Refusal> {
    let pattern = format!("{}%", prefix.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_"));
    let rows = all(
      self.0,
      r#"SELECT "datname"::text AS "name", pg_get_userbyid("datdba")::text AS "owner",
           current_user::text AS "role", pg_has_role("datdba", 'USAGE') AS "droppable"
         FROM "pg_database" WHERE "datname" LIKE $1 ESCAPE '\'"#,
      vec![pattern.into()],
    )
    .await?;

    rows
      .iter()
      .map(|row| {
        Ok(ItemDatabase {
          name: row.try_get("", "name")?,
          owner: row.try_get("", "owner")?,
          role: row.try_get("", "role")?,
          droppable: row.try_get("", "droppable")?,
        })
      })
      .collect()
  }

  async fn drop<'a>(&'a self, name: &'a str) -> Result<(), String> {
    self
      .0
      .execute_unprepared(&format!(r#"DROP DATABASE IF EXISTS "{}""#, name.replace('"', "\"\"")))
      .await
      .map(|_| ())
      .map_err(|why| why.to_string())
  }
}

// Every item's own database whose item has no open job: dropped where the sweep's role may, else said why it
// stays. What is remembered of a database that no longer stays, gone or its item open again, is let go.
async fn closed_databases(
  ground: &Ground,
  databases: &impl ItemDatabases,
  open: &BTreeSet<i64>,
  pass: &mut Pass,
) -> Result<(), Refusal> {
  let prefix = &JOB_PROMPT.workbench.item_database;
  let mut kept = BTreeSet::new();

  for database in databases.list(prefix).await? {
    let item = database
      .name
      .strip_prefix(prefix.as_str())
      .and_then(|rest| rest.split_once('_'))
      .map(|(item, _)| item);

    if !item.and_then(item_of).is_some_and(|number| !open.contains(&number)) {
      continue;
    }

    let ItemDatabase {
      name,
      owner,
      role,
      droppable,
    } = database;
    let why = if droppable {
      match databases.drop(&name).await {
        Ok(()) => {
          pass.removed.push(name);
          continue;
        }
        Err(why) => format!("the database {name} could not be dropped: {why}"),
      }
    } else {
      format!(
        "the database {name} stays: its owner is {owner}, whose privileges the sweep's role {role} lacks, so {owner} or a superuser drops it"
      )
    };

    say_once(ground, &name, why.replace('\n', " "), pass).await?;
    kept.insert(name);
  }

  for name in settings::named(&ground.db, DATABASE_KEPT).await? {
    if !kept.contains(&name) {
      settings::forget(&ground.db, &format!("{DATABASE_KEPT}{name}")).await?;
    }
  }

  Ok(())
}

// Why a database stays, said where it is not what was last said of it.
async fn say_once(ground: &Ground, name: &str, why: String, pass: &mut Pass) -> Result<(), Refusal> {
  let key = format!("{DATABASE_KEPT}{name}");

  if settings::get(&ground.db, &key).await?.as_ref() != Some(&why) {
    eprintln!("agency: item scratch: {why}");
    settings::set(&ground.db, &key, &why).await?;
    pass.said.push(why);
  }

  Ok(())
}
