//! The deploy queue flushed every hour (docs/agent-control.md, 「The deploy queue is flushed every hour」): the clock
//! read every minute, and once the flush minutes have passed since the last flush, every repository of this
//! machine with a commit waiting for its batch deployment put live at its main's commit, related work still open or
//! not. The deployments' outcomes are the deployment watch's to tell; the commits that are not going live, a
//! repository nothing deploys and a commit waiting too long, are told by the flush itself (`deploy_stalls`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::item_states::repository_of;
use crate::watches::closes;
use crate::watches::deploy_stalls;
use crate::watches::deploy_stalls::{Stall, Wait};
use agency_server::deployed::deploy_root;
use agency_server::deployed::live;
use agency_server::deployed::read_json;
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;

/// The settings row the moment of the last flush stands in, in epoch milliseconds.
pub const LAST_KEY: &str = "deploy_flush_last";

/// The testbed's binary, whose `deploy` verb puts a commit live.
const TESTBED: &str = "bmo-testbed";
/// The progress record under a deploy root (the testbed's docs/deploy.md, 「The places」).
const PROGRESS: &str = "deploy-progress.json";
/// The branch a close pushes its commits onto.
const MAIN: &str = "refs/heads/main";

/// How a flush reaches a repository's deployment, as a test stands in for it.
pub trait Deployments: Sync {
  /// The commit the main branch of the repository in `checkout` stands on at its remote.
  fn main_commit(&self, checkout: &Path) -> impl Future<Output = Result<String, String>> + Send;
  /// A deployment of `commit` started in `checkout` for the reason `why`; what the verb said where it started.
  fn start(
    &self,
    checkout: &Path,
    commit: &str,
    why: &str,
  ) -> impl Future<Output = Result<String, String>> + Send;
}

/// The remote's main branch fetched into `checkout`; a fetch that fails leaves the checkout as it stood.
pub(crate) async fn fetch_main(checkout: &Path) {
  let _ = tokio::process::Command::new("git")
    .args(["fetch", "--quiet", "origin", MAIN])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await;
}

/// The deployments as git and the testbed's `deploy` verb answer them on this machine.
pub struct Testbed;

impl Deployments for Testbed {
  async fn main_commit(&self, checkout: &Path) -> Result<String, String> {
    let output = tokio::process::Command::new("git")
      .args(["ls-remote", "origin", MAIN])
      .current_dir(checkout)
      .stdin(std::process::Stdio::null())
      .output()
      .await
      .map_err(|why| format!("git ls-remote did not run: {why}"))?;
    let said = String::from_utf8_lossy(&output.stdout);

    said
      .split_whitespace()
      .next()
      .filter(|_| output.status.success())
      .map(str::to_owned)
      .ok_or_else(|| {
        format!("the remote names no {MAIN}: {}", String::from_utf8_lossy(&output.stderr).trim())
      })
  }

  async fn start(&self, checkout: &Path, commit: &str, why: &str) -> Result<String, String> {
    // The verb refuses a caller inside a harness or a deployment's unit, so neither mark is handed on.
    let output = tokio::process::Command::new(TESTBED)
      .args(["deploy", "--commit", commit, "--message", why])
      .current_dir(checkout)
      .env_remove("CLAUDE_PID")
      .env_remove("BMO_DEPLOY_UNIT")
      .stdin(std::process::Stdio::null())
      .output()
      .await
      .map_err(|why| format!("{TESTBED} deploy did not run: {why}"))?;
    let said = |bytes: &[u8]| String::from_utf8_lossy(bytes).trim().to_owned();

    match output.status.success() {
      true => Ok(said(&output.stdout)),
      false => Err(format!("{TESTBED} deploy ended {}: {}", output.status, said(&output.stderr))),
    }
  }
}

/// The reason a flushed deployment of a repository is made with, `items` the items whose commits wait for it.
pub fn why(items: &[i64]) -> String {
  let listed = items
    .iter()
    .map(|item| fill_marks(&JOB_NOTICES.deploy_flush_item, &[("item", &item.to_string())]))
    .collect::<Vec<_>>()
    .join(", ");

  fill_marks(&JOB_NOTICES.deploy_flush_why, &[("items", &listed)])
}

// What one read of the items under a close leaves: the commits still waiting for each repository, and the entries
// of the item's record whose commit stands deployed no more.
pub struct Read {
  /// The commits waiting for each repository, each item and commit once, lowest item first.
  pub waiting: BTreeMap<String, Vec<Wait>>,
  /// Per item, the repositories whose entry stands live and is taken back.
  pub lived: Vec<(i64, Vec<Option<String>>)>,
}

// The commits waiting for each repository among `items`. An entry whose commit stands live as `checkouts` read
// them is not a wait: it is taken back, and the item stops waiting on it. An item that has ended waits for
// nothing: its live entries are taken back and its other entries are left, so no deployment is made for them. An
// item whose change spans repositories waits on them in the order its record gives, so a repository is only offered
// where every repository before it in that item's own change is live: one change goes live in its order, not all
// at once.
async fn waiting(items: Vec<Value>, checkouts: &BTreeMap<String, PathBuf>, home: &Path) -> Read {
  let mut waiting: BTreeMap<String, Vec<Wait>> = BTreeMap::new();
  let mut lived: Vec<(i64, Vec<Option<String>>)> = Vec::new();

  for item in items {
    let Some(id) = item["id"].as_i64() else { continue };

    let ended = matches!(item["state"].as_str(), Some("done" | "dropped" | "merged"));
    let mut waited = false;
    let mut lived_of = Vec::new();

    for close in closes::of(&item) {
      let Some(commit) = close.waiting() else { continue };
      let Some(repository) = repository_of(&close, &item) else { continue };
      // The checkout is looked up and the waits are bundled under the name the machine holds the repository
      // by; the entry is taken back under the name the record itself kept, so the move reaches that entry.
      let named = closes::canonical_repository(checkouts, &repository);

      if let Some(checkout) = checkouts.get(&named)
        && live(checkout, commit, home).await == Some(true)
      {
        lived_of.push(close.repository.clone());
        continue;
      }

      // Behind a repository of the same change that is not live yet: this one waits for the pass that reads the
      // one before it live, which takes its entry back and offers this one.
      if waited || ended {
        continue;
      }

      waited = true;
      let waits = waiting.entry(named).or_default();

      if !waits.iter().any(|wait| wait.item["id"] == item["id"] && wait.commit == commit) {
        waits.push(Wait {
          item: item.clone(),
          commit: commit.to_owned(),
        });
      }
    }

    if !lived_of.is_empty() {
      lived.push((id, lived_of));
    }
  }

  for waits in waiting.values_mut() {
    waits.sort_by(|one, other| (one.id(), &one.commit).cmp(&(other.id(), &other.commit)));
  }

  Read { waiting, lived }
}

// The progress record of the last run of the repository in `checkout` where that run was of `commit` and ended
// without going live: main has not moved past what broke it, so a deployment of it would fail again.
fn failed_at(checkout: &Path, home: &Path, commit: &str) -> Option<Value> {
  let record = deploy_root(checkout, home).and_then(|root| read_json(&root.join(PROGRESS)))?;
  let outcome = record["ending"]["outcome"].as_str();
  let of_it = record["commit"].as_str().is_some_and(|run| !run.is_empty() && commit.starts_with(run));

  (of_it && outcome.is_some_and(|outcome| outcome != "live") && record["refused"] != true).then_some(record)
}

// Why the failed run `record` holds main back, in the words a stalled commit's notice gives.
fn failed_why(record: &Value, commit: &str) -> String {
  let text = |value: &Value| value.as_str().map(str::to_owned).unwrap_or_default();

  fill_marks(
    &JOB_NOTICES.deploy_why_failed_at,
    &[
      ("commit", commit.get(..12).unwrap_or(commit)),
      ("unit", &text(&record["unit"])),
      ("outcome", &text(&record["ending"]["outcome"])),
      ("reason", record["ending"]["why"].as_str().unwrap_or(&JOB_NOTICES.deploy_no_reason)),
    ],
  )
}

/// One read of the clock at `now`: where no flush was kept, `now` kept as the last and nothing started; where the
/// flush minutes have passed since the last, the items under a close read, `now` kept as the last, and a deployment
/// of main's commit started through `deployments` for every repository with a commit waiting, unless main's commit
/// is the one its last run failed at; then the waiting commits that are not going live told (`deploy_stalls`).
/// Nothing where the deployment names no job service. `checkouts` names the checkout each repository is read and
/// deployed in; a repository with none here is left to its supervisor, told as one nothing deploys.
pub async fn flush(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  now: i64,
  minutes: i64,
  deployments: &impl Deployments,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else {
    return Ok(());
  };
  let last = settings::get(db, LAST_KEY)
    .await
    .map_err(|why| why.detail)?
    .and_then(|last| last.trim().parse::<i64>().ok());

  match last {
    None => return settings::set(db, LAST_KEY, &now.to_string()).await.map_err(|why| why.detail),
    Some(last) if now - last < minutes * 60_000 => return Ok(()),
    Some(_) => {}
  }

  let read = waiting(closes::every_waiting(&service).await?, checkouts, home).await;
  let (waiting, lived) = (read.waiting, read.lived);
  let mut stalls: BTreeMap<String, Stall> = BTreeMap::new();

  settings::set(db, LAST_KEY, &now.to_string()).await.map_err(|why| why.detail)?;

  take_back(vars, &lived).await;

  for (repository, waits) in &waiting {
    let stall = flushed_one(repository, waits, checkouts, home, deployments).await;

    stalls.insert(repository.clone(), stall);
  }

  if let Err(why) = deploy_stalls::told(db, vars, &service, &waiting, &stalls, now).await {
    eprintln!("deploy flush: the waiting commits were not read against the last flush: {why}");
  }

  Ok(())
}

// One repository's waiting commits flushed: a deployment of main's commit started in its checkout, unless main's
// commit is the one its last run failed at; and why its commits are not going live, as this flush reads it.
async fn flushed_one(
  repository: &str,
  waits: &[Wait],
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  deployments: &impl Deployments,
) -> Stall {
  let stall = |why: String, undeployable: bool| Stall { why, undeployable };
  let Some(checkout) = checkouts.get(repository) else {
    eprintln!("deploy flush: {repository} has no checkout on this machine, so it is not flushed");
    return stall(JOB_NOTICES.deploy_why_no_checkout.clone(), true);
  };
  let commit = match deployments.main_commit(checkout).await {
    Ok(commit) => commit,
    Err(why) => {
      eprintln!("deploy flush: {repository}'s main was not read: {why}");
      return stall(fill_marks(&JOB_NOTICES.deploy_why_main_unread, &[("said", &why)]), false);
    }
  };

  if let Some(record) = failed_at(checkout, home, &commit) {
    eprintln!(
      "deploy flush: {repository}'s main is the commit its last run failed at, so it waits for a mend"
    );
    return stall(failed_why(&record, &commit), false);
  }

  // The waits stand lowest item first, so an item's waits stand together.
  let mut items: Vec<i64> = waits.iter().map(Wait::id).collect();

  items.dedup();

  match deployments.start(checkout, &commit, &why(&items)).await {
    // The verb says whether it started a deployment or names one of the commit already standing.
    Ok(said) => {
      println!("deploy flush: {repository} at {commit} asked: {said}");
      stall(JOB_NOTICES.deploy_why_asked.clone(), false)
    }
    Err(said) => {
      eprintln!("deploy flush: {repository} at {commit} was not started: {said}");

      // The testbed deploys nothing a declaration does not place, so a checkout whose declaration names no deploy
      // root and a refusal together say that no deployment of this machine puts the repository live.
      match deploy_root(checkout, home) {
        None => stall(fill_marks(&JOB_NOTICES.deploy_why_no_root, &[("said", &said)]), true),
        Some(_) => stall(fill_marks(&JOB_NOTICES.deploy_why_refused, &[("said", &said)]), false),
      }
    }
  }
}

// Every entry whose commit stands deployed is taken back, so an item's record says only what still waits.
async fn take_back(vars: &BTreeMap<String, String>, lived: &[(i64, Vec<Option<String>>)]) {
  let Some(supervisor) = JobService::of_supervisor(vars) else {
    return;
  };

  for (item, repositories) in lived {
    if let Err(why) = closes::taken_back(&supervisor, *item, repositories).await {
      eprintln!("deploy flush: item #{item}'s live closes were not taken back: {why}");
    }
  }
}

/// The change carried on, read every few seconds beside the deployment watch (docs/agent-control.md, 「A change
/// that goes live in several repositories keeps its order」): every entry whose commit stands deployed is taken
/// back, and the next repository of that same change is started at once. A change reaching several repositories
/// in order therefore goes live one behind the other without waiting a flush period for each, and a repository
/// behind one whose deployment failed is never reached, since the failed entry stands in the record until a mend
/// takes it and nothing is offered past an entry that is not live. The hourly flush begins what this pass missed.
pub async fn follow(
  vars: &BTreeMap<String, String>,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  deployments: &impl Deployments,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else {
    return Ok(());
  };

  let read = waiting(closes::every_waiting(&service).await?, checkouts, home).await;

  if read.lived.is_empty() {
    return Ok(());
  }

  let carried: BTreeSet<i64> = read.lived.iter().map(|(item, _)| *item).collect();

  take_back(vars, &read.lived).await;

  for (repository, waits) in &read.waiting {
    let behind: Vec<Wait> = waits.iter().filter(|wait| carried.contains(&wait.id())).cloned().collect();

    if behind.is_empty() {
      continue;
    }

    println!("deploy follow: {repository} follows a repository of the same change that went live");
    flushed_one(repository, &behind, checkouts, home, deployments).await;
  }

  Ok(())
}

/// One read of the follow-on at the present moment; a test's ground reads nothing.
pub async fn followed(ground: &agency_server::places::Ground) {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return;
  }

  let checkouts = agency_server::deployed::local_checkouts(&ground.db).await;

  if let Err(why) = follow(ground.vars(), &checkouts, &ground.roots.home, &Testbed).await {
    eprintln!("deploy follow: {why}");
  }
}

/// One read of this machine's repositories at the present moment; a test's ground reads nothing.
pub async fn pass(ground: &agency_server::places::Ground) {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return;
  }

  let checkouts = agency_server::deployed::local_checkouts(&ground.db).await;
  let minutes = agency_server::notice_settings::deploy_flush_minutes(ground).await;

  if let Err(why) = flush(
    &ground.db,
    ground.vars(),
    &checkouts,
    &ground.roots.home,
    agency_server::now_ms(),
    minutes,
    &Testbed,
  )
  .await
  {
    eprintln!("deploy flush: the read did not end: {why}");
  }
}
