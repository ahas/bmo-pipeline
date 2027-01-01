//! The same-file order: a job's first implementation waits for an earlier job changing the same files to be merged
//! (docs/api.md, 「assignments and jobs」). An item's files are the ones its investigation named beside the ones its
//! branch changes. One judgement at a time, so two jobs never pass it past one another.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use bmo_agency_client::PlannedChange;
use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use policy::stage_time::STAGE_TIME;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, MutexGuard};

use crate::generated_files;
use crate::given_plan;
use crate::job_notices;
use crate::merge_waits;
use crate::queue::stage_waits::{self, StageWait};
use crate::start_room;
use crate::watches::closes;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use server_base::deployed::local_checkouts;
use server_base::now_ms;
use server_base::settings;

/// The settings key an item's named files are kept under, the item's number after it.
pub const CHANGES_PREFIX: &str = "item_changes:";
/// The settings row of the items whose launch waits, each with what it waits for.
const LAUNCHES_KEY: &str = "same_files_launches";
const PASSED_KEY: &str = "same_files_passed";
/// The `kind` label of the note saying an investigation named no file.
pub const NO_CHANGES_NOTE: &str = "no-changes-named";

static ORDER: Mutex<()> = Mutex::const_new(());

type Files = BTreeSet<(String, String)>;

/// The files an item's investigation named, when, and when its implementation began.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemChanges {
  pub files: Vec<PlannedChange>,
  pub said_at: i64,
  pub begun_at: Option<i64>,
}

/// One file a job waits for, and the item that changes it first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub struct SharedFile {
  pub item: i64,
  pub repository: String,
  pub path: String,
}

/// What a job waiting for these files is told, one sentence an item waited for.
pub fn words(shared: &[SharedFile]) -> String {
  let mut by_item: BTreeMap<i64, Vec<String>> = BTreeMap::new();

  for file in shared {
    by_item.entry(file.item).or_default().push(format!("{}:{}", file.repository, file.path));
  }

  by_item
    .iter()
    .map(|(item, files)| {
      fill_marks(
        &QUEUE_IDLE.same_files_held,
        &[("item", &item.to_string()), ("files", &files.join(", "))],
      )
    })
    .collect::<Vec<_>>()
    .join("; ")
}

pub async fn changes(db: &DatabaseConnection, item: i64) -> Result<Option<ItemChanges>, String> {
  let key = format!("{CHANGES_PREFIX}{item}");

  settings::get(db, &key)
    .await
    .map_err(|why| why.detail)?
    .map(|text| serde_json::from_str(&text).map_err(|why| format!("{key} could not be read: {why}")))
    .transpose()
}

async fn keep(db: &DatabaseConnection, item: i64, kept: &ItemChanges) -> Result<(), String> {
  let text = serde_json::to_string(kept).map_err(|why| why.to_string())?;

  settings::set(db, &format!("{CHANGES_PREFIX}{item}"), &text)
    .await
    .map_err(|why| why.detail)
}

/// The files the item's investigation named, kept; an empty list keeps the ones named before. Answers what is kept
/// now, and whether the item had no record until now.
pub async fn declared(
  db: &DatabaseConnection,
  item: i64,
  files: Vec<PlannedChange>,
) -> Result<(Vec<PlannedChange>, bool), String> {
  let _held = ORDER.lock().await;
  let before = changes(db, item).await?;
  let first = before.is_none();
  let mut kept = before.unwrap_or_default();

  if !files.is_empty() {
    kept.files = files;
  }

  kept.said_at = now_ms();
  keep(db, item, &kept).await?;

  Ok((kept.files, first))
}

async fn mark_begun(db: &DatabaseConnection, item: i64) -> Result<(), String> {
  let mut kept = changes(db, item).await?.unwrap_or_default();

  if kept.begun_at.is_none() {
    kept.begun_at = Some(now_ms());
    keep(db, item, &kept).await?;
  }

  Ok(())
}

/// What each item whose launch waits is waiting for.
pub async fn launches(db: &DatabaseConnection) -> Result<BTreeMap<i64, Vec<SharedFile>>, String> {
  Ok(
    settings::get(db, LAUNCHES_KEY)
      .await
      .map_err(|why| why.detail)?
      .and_then(|text| serde_json::from_str(&text).ok())
      .unwrap_or_default(),
  )
}

async fn keep_launches(
  db: &DatabaseConnection,
  launches: &BTreeMap<i64, Vec<SharedFile>>,
) -> Result<(), String> {
  let text = serde_json::to_string(launches).map_err(|why| why.to_string())?;

  settings::set(db, LAUNCHES_KEY, &text).await.map_err(|why| why.detail)
}

// The patterns of the paths the order passes over: the settings row's, else the policy's.
async fn passed(db: &DatabaseConnection) -> Result<Vec<glob::Pattern>, String> {
  let patterns: Vec<String> = match settings::get(db, PASSED_KEY).await.map_err(|why| why.detail)? {
    Some(text) => {
      serde_json::from_str(&text).map_err(|why| format!("{PASSED_KEY} could not be read: {why}"))?
    }
    None => QUEUE_IDLE.same_files_passed.clone(),
  };

  patterns
    .iter()
    .map(|pattern| glob::Pattern::new(pattern).map_err(|why| format!("{PASSED_KEY}: {pattern}: {why}")))
    .collect()
}

// Where an item stands among the others waiting, as `Open::ordered` orders a queue.
fn ordered(id: i64, item: &Value) -> (i64, i64, i64) {
  (
    item["priority"].as_i64().unwrap_or_default(),
    item["position"].as_i64().unwrap_or_default(),
    id,
  )
}

// One reading of the items at work, for as many judgements as are made together.
struct Look<'a> {
  ground: &'a Ground,
  service: JobService,
  live: BTreeSet<i64>,
  closing: BTreeSet<i64>,
  stages: Vec<StageWait>,
  passed: Vec<glob::Pattern>,
  items: BTreeMap<i64, Option<Value>>,
  branches: BTreeMap<i64, Files>,
  held: BTreeMap<i64, bool>,
  checkouts: BTreeMap<String, PathBuf>,
  generated: BTreeMap<(i64, String, String), bool>,
}

impl<'a> Look<'a> {
  async fn open(ground: &'a Ground, service: JobService) -> Result<Self, String> {
    let db = &ground.db;
    let live = crate::job_rows::live_items(db)
      .await
      .map_err(|why| why.detail)?
      .iter()
      .filter_map(|row| row.try_get::<i64>("", "item_id").ok())
      .collect();
    let closing = closes::items(&service, &[closes::OPEN, closes::TESTING])
      .await?
      .iter()
      .filter(|item| closes::of(item).iter().any(|close| close.open() || close.testing()))
      .filter_map(|item| item["id"].as_i64())
      .collect();

    Ok(Self {
      ground,
      live,
      closing,
      stages: stage_waits::every(db).await?,
      passed: passed(db).await?,
      items: BTreeMap::new(),
      branches: BTreeMap::new(),
      held: BTreeMap::new(),
      checkouts: local_checkouts(db).await,
      generated: BTreeMap::new(),
      service,
    })
  }

  async fn item(&mut self, id: i64) -> Result<Option<Value>, String> {
    if let Some(item) = self.items.get(&id) {
      return Ok(item.clone());
    }

    let item = self.service.item(id).await?;

    self.items.insert(id, item.clone());

    Ok(item)
  }

  // The files the item's branch changes, by repository. The items at work are read with it, since a branch stacked
  // on another's work is told apart only beside it.
  async fn branch(&mut self, id: i64) -> Result<Files, String> {
    if let Some(files) = self.branches.get(&id) {
      return Ok(files.clone());
    }

    let mut asked: BTreeSet<i64> = self.live.union(&self.closing).copied().collect();

    asked.insert(id);

    let mut read = agency_server::places::workspace::item_files(self.ground, &asked)
      .await
      .map_err(|why| why.detail)?;

    for item in asked {
      let files = read
        .remove(&item)
        .unwrap_or_default()
        .into_iter()
        .flat_map(|(repository, paths)| paths.into_iter().map(move |path| (repository.clone(), path)))
        .collect();

      self.branches.insert(item, files);
    }

    Ok(self.branches.get(&id).cloned().unwrap_or_default())
  }

  // The files compared for the item: the named ones, its given plan's where it named none, and its branch's.
  async fn files(&mut self, id: i64, item: &Value) -> Result<Files, String> {
    let db = &self.ground.db;
    let mut named = changes(db, id).await?.map(|kept| kept.files).unwrap_or_default();

    if named.is_empty()
      && let Some(from) = given_plan::pointed(item)
    {
      named = changes(db, from).await?.map(|kept| kept.files).unwrap_or_default();
    }

    let mut files = self.branch(id).await?;

    files.extend(named.into_iter().map(|change| (change.repository, change.path)));

    let options = glob::MatchOptions {
      require_literal_separator: true,
      ..Default::default()
    };
    files.retain(|(_, path)| {
      !self.passed.iter().any(|pattern| pattern.matches_path_with(Path::new(path), options))
    });

    Ok(files)
  }

  // Whether the item's implementation began: as marked, and for an item with no record as its branch tells.
  async fn begun(&mut self, id: i64) -> Result<bool, String> {
    match changes(&self.ground.db, id).await? {
      Some(kept) => Ok(kept.begun_at.is_some()),
      None => Ok(!self.branch(id).await?.is_empty()),
    }
  }

  // Whether the job at work on the item waits for files itself; a launch still waiting is no job at work.
  fn waits(&self, id: i64) -> bool {
    self.live.contains(&id)
      && self
        .stages
        .iter()
        .any(|wait| wait.item == id && wait.files.as_ref().is_some_and(|files| !files.is_empty()))
  }

  async fn held(&mut self, id: i64, item: &Value) -> Result<bool, String> {
    if let Some(held) = self.held.get(&id) {
      return Ok(*held);
    }

    let held = merge_waits::held(&self.ground.db, &self.service, &self.stages, (id, item.clone())).await?;

    self.held.insert(id, held);

    Ok(held)
  }

  // Whether a tool writes the file the item `item` changes; one of a repository with no checkout here is not.
  async fn generated(&mut self, item: i64, repository: &str, path: &str) -> bool {
    let key = (item, repository.to_owned(), path.to_owned());

    if let Some(generated) = self.generated.get(&key) {
      return *generated;
    }

    let name = closes::canonical_repository(&self.checkouts, repository);
    let generated = match self.checkouts.get(&name) {
      Some(checkout) => generated_files::generated(checkout, item, path).await,
      None => false,
    };

    self.generated.insert(key, generated);

    generated
  }

  // What the item `of` waits for before it begins: the files it shares with the jobs that began, and with the ones
  // waiting beside it that stand before it.
  async fn blockers(&mut self, of: i64, item: &Value) -> Result<Vec<SharedFile>, String> {
    if start_room::start_now(&item["labels"]) || self.begun(of).await? {
      return Ok(Vec::new());
    }

    let mine = self.files(of, item).await?;

    if mine.is_empty() {
      return Ok(Vec::new());
    }

    let mut others: BTreeSet<i64> = self.live.union(&self.closing).copied().collect();

    others.remove(&of);

    let mut shared = Vec::new();

    for other in others {
      let Some(found) = self.item(other).await? else { continue };

      if merge_waits::state_of(other, Some(&found)) != merge_waits::State::Pending
        || self.held(other, &found).await?
      {
        continue;
      }

      if self.waits(other) {
        if ordered(other, &found) > ordered(of, item) {
          continue;
        }
      } else if !self.begun(other).await? {
        continue;
      }

      let mut common = Vec::new();

      for (repository, path) in self.files(other, &found).await?.intersection(&mine) {
        if !self.generated(other, repository, path).await {
          common.push(SharedFile {
            item: other,
            repository: repository.clone(),
            path: path.clone(),
          });
        }
      }

      if !common.is_empty()
        && merge_waits::cycle(&self.service, &self.stages, of, (other, found)).await?.is_none()
      {
        shared.extend(common);
      }
    }

    Ok(shared)
  }
}

// What the item waits for now. A value that cannot be read holds nothing.
async fn judged(ground: &Ground, service: JobService, id: i64, item: Option<&Value>) -> Vec<SharedFile> {
  let read = async {
    let mut look = Look::open(ground, service).await?;
    let item = match item {
      Some(item) => Some(item.clone()),
      None => look.item(id).await?,
    };

    match item {
      Some(item) => look.blockers(id, &item).await,
      None => Ok(Vec::new()),
    }
  };

  read.await.unwrap_or_else(|why: String| {
    eprintln!("same files: item #{id} was not judged, so it waits for nothing: {why}");

    Vec::new()
  })
}

/// Whether the job of `record` waits before its first implementation: the record is written with what it waits
/// for, or the item is marked as begun.
pub async fn stage_gate(ground: &Ground, mut record: StageWait) -> Result<bool, String> {
  let Some(service) = JobService::of(ground.vars()) else { return Ok(false) };
  let _held = ORDER.lock().await;
  let shared = judged(ground, service, record.item, None).await;

  if shared.is_empty() {
    mark_begun(&ground.db, record.item).await?;

    return Ok(false);
  }

  record.files = Some(shared);
  stage_waits::write(&ground.db, &record).await?;

  Ok(true)
}

/// A launch that starts at the implementation let through; it holds the order until its job is written.
pub struct Cleared {
  item: i64,
  _held: MutexGuard<'static, ()>,
}

impl Cleared {
  /// The job is written: the item's implementation began.
  pub async fn begun(self, db: &DatabaseConnection) -> Result<(), String> {
    mark_begun(db, self.item).await
  }
}

/// The gate of a launch of `item` that starts at the implementation: the files it waits for where it does.
pub async fn launch_gate(
  ground: &Ground,
  item: &Value,
) -> Result<Result<Cleared, Vec<SharedFile>>, String> {
  let held = ORDER.lock().await;
  let id = item["id"].as_i64().unwrap_or_default();
  let shared = match JobService::of(ground.vars()) {
    Some(service) => judged(ground, service, id, Some(item)).await,
    None => Vec::new(),
  };
  let mut waiting = launches(&ground.db).await?;
  let changed = match shared.is_empty() {
    true => waiting.remove(&id).is_some(),
    false => waiting.insert(id, shared.clone()).as_ref() != Some(&shared),
  };

  if changed {
    keep_launches(&ground.db, &waiting).await?;
  }

  Ok(match shared.is_empty() {
    true => Ok(Cleared {
      item: id,
      _held: held,
    }),
    false => Err(shared),
  })
}

/// Every waiting job and launch judged anew, in the order they stand in, one reading for all of them. A wait that
/// cannot be judged anew stands as it was until a later pass.
pub async fn pass(ground: &Ground) -> Result<(), String> {
  let _held = ORDER.lock().await;
  let db = &ground.db;

  expire(db).await?;

  let Some(service) = JobService::of(ground.vars()) else { return Ok(()) };
  let waiting: Vec<StageWait> = stage_waits::every(db)
    .await?
    .into_iter()
    .filter(|wait| wait.files.as_ref().is_some_and(|files| !files.is_empty()))
    .collect();
  let open = service.every_page("/items", &[("state", "open")]).await?;
  let mut look = Look::open(ground, service).await?;
  let mut queued = Vec::new();

  for wait in waiting {
    match look.item(wait.item).await {
      Ok(item) => {
        let place = item.as_ref().map(|item| ordered(wait.item, item)).unwrap_or_default();

        queued.push((place, wait, item));
      }
      Err(why) => eprintln!("same files: item #{} waits on, as it was not read: {why}", wait.item),
    }
  }

  queued.sort_by_key(|(place, ..)| *place);

  let now_at = now_ms();
  let mut long = Vec::new();

  for (_, wait, item) in queued {
    let shared = match &item {
      Some(item) => match look.blockers(wait.item, item).await {
        Ok(shared) => shared,
        Err(why) => {
          eprintln!("same files: item #{} waits on, as it was not judged: {why}", wait.item);

          continue;
        }
      },
      None => Vec::new(),
    };
    let waited = now_at - wait.since;

    if !shared.is_empty()
      && wait.told_at.is_none()
      && waited >= QUEUE_IDLE.room_wait_seconds.saturating_mul(1000)
    {
      long.push((wait.job, wait.key.clone(), waited / 60_000, words(&shared)));
    }

    if wait.files.as_ref() == Some(&shared) {
      continue;
    }

    if shared.is_empty() {
      mark_begun(db, wait.item).await?;
    }

    stage_waits::change(db, wait.job, &wait.key, |current| current.files = Some(shared.clone())).await?;

    for current in look
      .stages
      .iter_mut()
      .filter(|current| current.job == wait.job && current.key == wait.key)
    {
      current.files = Some(shared.clone());
    }
  }

  let before = launches(db).await?;
  let mut now = BTreeMap::new();

  for item in open.iter().filter(|item| given_plan::pointed(item).is_some()) {
    let Some(id) = item["id"].as_i64() else { continue };
    let shared = match look.blockers(id, item).await {
      Ok(shared) => shared,
      Err(why) => {
        eprintln!("same files: the launch of item #{id} stands as it did, as it was not judged: {why}");

        before.get(&id).cloned().unwrap_or_default()
      }
    };

    if !shared.is_empty() {
      now.insert(id, shared);
    }
  }

  if before != now {
    keep_launches(db, &now).await?;
  }

  tell_long(ground, long).await;

  Ok(())
}

// Each stage waiting long, its job, key, minutes and words, told to its orderer and marked as told; one that could
// not be told is told by a later pass.
async fn tell_long(ground: &Ground, long: Vec<(i64, String, i64, String)>) {
  let db = &ground.db;

  for (job, key, minutes, words) in long {
    let told = async {
      if job_notices::same_files_waiting(db, ground.vars(), job, minutes, &words).await? {
        stage_waits::change(db, job, &key, |wait| wait.told_at = Some(now_ms())).await?;
      }

      Ok::<_, String>(())
    };

    if let Err(why) = told.await {
      eprintln!("same files: the long wait of job {job} was not told: {why}");
    }
  }
}

// The records older than the days they are kept gone, those of items a job is at work on left.
async fn expire(db: &DatabaseConnection) -> Result<(), String> {
  let kept = settings::numbered(db, CHANGES_PREFIX).await.map_err(|why| why.detail)?;

  if kept.is_empty() {
    return Ok(());
  }

  let live: BTreeSet<i64> = crate::job_rows::live_items(db)
    .await
    .map_err(|why| why.detail)?
    .iter()
    .filter_map(|row| row.try_get::<i64>("", "item_id").ok())
    .collect();
  let days = i64::try_from(STAGE_TIME.ended_keep_days).unwrap_or(i64::MAX);
  let oldest = now_ms().saturating_sub(days.saturating_mul(86_400_000));

  for item in kept.into_iter().filter(|item| !live.contains(item)) {
    let Some(record) = changes(db, item).await? else { continue };

    if record.said_at.max(record.begun_at.unwrap_or_default()) < oldest {
      settings::forget(db, &format!("{CHANGES_PREFIX}{item}"))
        .await
        .map_err(|why| why.detail)?;
    }
  }

  Ok(())
}
