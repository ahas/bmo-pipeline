//! The deploy queue flushed every hour (docs/agent-control.md, 「The deploy queue is flushed every hour」): the clock
//! read every minute, and once the flush minutes have passed since the last flush, every repository of this
//! machine that may be deployed (`goal_waits`) put live at its main's commit. The deployments' outcomes are the
//! deployment watch's to tell; the commits that are not going live, a repository nothing deploys and a commit
//! waiting too long, are told by the flush itself (`deploy_stalls`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::deploy_orders::{self, firsts_of};
use crate::item_states::repository_of;
use crate::merge_waits;
use crate::watches::closes;
use crate::watches::deploy_stalls;
use crate::watches::deploy_stalls::{Stall, Wait};
use crate::watches::goal_waits;
use crate::watches::goal_waits::Chain;
use agency_server::deployed::deploy_root;
use agency_server::deployed::held_by;
use agency_server::deployed::read_json;
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;

/// The settings row the moment of the last flush stands in, in epoch milliseconds.
pub const LAST_KEY: &str = "deploy_flush_last";

/// The testbed's binary, whose `deploy` verb puts a commit live.
const TESTBED: &str = "bmo-testbed";
/// The progress record under a deploy root (the testbed's docs/deploy.md, 「The places」).
const PROGRESS: &str = "deploy-progress.json";
/// The record of what a deploy root runs.
const DEPLOYED: &str = "deployed.json";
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

/// The commit the remote's main stands at, as `checkout` reads it; none where the remote has no main, an error where
/// it cannot be asked.
pub(crate) async fn remote_main(checkout: &Path) -> Result<Option<String>, String> {
  let output = tokio::process::Command::new("git")
    .args(["ls-remote", "origin", MAIN])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git ls-remote did not run: {why}"))?;

  if !output.status.success() {
    return Err(format!("git ls-remote failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }

  Ok(String::from_utf8_lossy(&output.stdout).split_whitespace().next().map(str::to_owned))
}

/// The deployments as git and the testbed's `deploy` verb answer them on this machine.
pub struct Testbed;

impl Deployments for Testbed {
  async fn main_commit(&self, checkout: &Path) -> Result<String, String> {
    remote_main(checkout).await?.ok_or_else(|| format!("the remote names no {MAIN}"))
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

// What one read of the items under a close leaves: the commits still waiting for each repository, every commit
// of each item not live with what its deploy order says of them, and the entries of the item's record whose commit
// stands deployed.
pub(crate) struct Read {
  /// The commits waiting for each repository, each item and commit once, lowest item first.
  pub waiting: BTreeMap<String, Vec<Wait>>,
  /// The commits not live of each item not ended, and of each ended one whose order can bar something.
  pub chains: Vec<Chain>,
  /// Per item, the repositories whose entry stands live and is taken back.
  pub lived: Vec<(i64, Vec<Option<String>>)>,
  /// Each item not ended with a repository its order puts after one read live now.
  pub carried: BTreeSet<(i64, String)>,
}

// The commits waiting for each repository among `items`. An entry whose commit stands live as `checkouts` read
// them is not a wait: it is taken back, and the item stops waiting on it. An item that has ended waits for
// nothing: its live entries are taken back and its other entries are left, so no deployment is made for them; its
// deploy order still bars what it bars.
pub(crate) async fn waiting(
  items: Vec<Value>,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  deployed: &BTreeMap<String, String>,
) -> Read {
  let mut waiting: BTreeMap<String, Vec<Wait>> = BTreeMap::new();
  let mut lived: Vec<(i64, Vec<Option<String>>)> = Vec::new();
  let mut carried = BTreeSet::new();
  let mut chains = Vec::new();

  for item in items {
    let Some(id) = item["id"].as_i64() else { continue };

    let ended = matches!(item["state"].as_str(), Some("done" | "dropped" | "merged"));
    let mut commits = Vec::new();
    let mut lived_of = Vec::new();
    let mut lived_names = Vec::new();

    for close in closes::of(&item) {
      let Some(commit) = close.waiting() else { continue };
      let Some(repository) = repository_of(&close, &item) else { continue };
      // The checkout is looked up and the waits are bundled under the name the machine holds the repository
      // by; the entry is taken back under the name the record itself kept, so the move reaches that entry.
      let named = closes::canonical_repository(checkouts, &repository);

      if let Some(checkout) = checkouts.get(&named)
        && let Some(running) = deployed.get(&named)
        && (running == commit || held_by(checkout, commit, running).await == Some(true))
      {
        lived_of.push(close.repository.clone());
        lived_names.push(named);
        continue;
      }

      commits.push((named.clone(), commit.to_owned()));

      if ended {
        continue;
      }

      let waits = waiting.entry(named).or_default();

      if !waits.iter().any(|wait| wait.item["id"] == item["id"] && wait.commit == commit) {
        waits.push(Wait {
          item: item.clone(),
          commit: commit.to_owned(),
        });
      }
    }

    if !ended && let Some(label) = item["labels"][deploy_orders::LABEL].as_str() {
      for part in deploy_orders::parts(label, checkouts) {
        if let deploy_orders::Part::Order(order) = part
          && lived_names.contains(&order.first)
        {
          carried.insert((id, order.then));
        }
      }
    }

    if !lived_of.is_empty() {
      lived.push((id, lived_of));
    }

    let standing = deploy_orders::standing(&item, &commits, &lived_names, checkouts, home);
    let bars = !standing.orders.is_empty() || !standing.unreadable.is_empty();

    if !commits.is_empty() && (!ended || bars) {
      chains.push(Chain {
        item,
        commits,
        orders: standing.orders,
        unreadable: standing.unreadable,
        ended,
      });
    }
  }

  for waits in waiting.values_mut() {
    waits.sort_by(|one, other| (one.id(), &one.commit).cmp(&(other.id(), &other.commit)));
  }

  Read {
    waiting,
    chains,
    lived,
    carried,
  }
}

// The progress record of the last run of the repository in `checkout` where that run was of `commit` and ended
// without going live: main has not moved past what broke it, so a deployment of it would fail again.
fn failed_at(checkout: &Path, home: &Path, commit: &str) -> Option<Value> {
  let record = run_of(&deploy_root(checkout, home)?, commit)?;
  let outcome = record["ending"]["outcome"].as_str();

  outcome.is_some_and(|outcome| outcome != "live").then_some(record)
}

// The progress record under `root` where its last run is of `commit` and was not refused.
fn run_of(root: &Path, commit: &str) -> Option<Value> {
  let record = read_json(&root.join(PROGRESS))?;
  let of_it = record["commit"].as_str().is_some_and(|run| !run.is_empty() && commit.starts_with(run));

  (of_it && record["refused"] != true).then_some(record)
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
/// flush minutes have passed since the last, the items under a close read and judged (`goal_waits`), `now` kept as
/// the last, and a deployment of main's commit started through `deployments` for every repository that may be
/// deployed, in the judgement's order, unless main's commit is the one its last run failed at or an order puts it
/// after a repository still to go live; then the commits of
/// those repositories that are not going live told (`deploy_stalls`). A judgement that cannot be read starts
/// nothing and keeps no `now`, so the next read makes it again. Nothing where the deployment names no job service. `checkouts` names the checkout each repository is read and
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

  let deployed = deployed_commits(checkouts, home);
  let Read {
    mut waiting,
    chains,
    lived,
    ..
  } = waiting(closes::every_waiting(&service).await?, checkouts, home, &deployed).await;
  let mut stalls: BTreeMap<String, Stall> = BTreeMap::new();

  take_back(vars, &lived).await;

  let judged = goal_waits::judge(db, &service, &chains).await?;

  settings::set(db, LAST_KEY, &now.to_string()).await.map_err(|why| why.detail)?;
  if let Err(why) = deploy_orders::tell(db, vars, &service, &chains, deploy_orders::Reading::Flush).await {
    eprintln!("deploy flush: the deploy orders that cannot be kept were not told: {why}");
  }

  // A commit waiting for its goal is not timed: the stall clock starts once its repository may be deployed.
  waiting.retain(|repository, _| judged.ready.contains(repository));

  for repository in &judged.ready {
    let Some(waits) = waiting.get(repository) else { continue };
    // One ordered after another is started only once that one is live, and until then stalls as it does.
    let held_back = firsts_of(&chains, repository).find_map(|first| stalls.get(first)).cloned();
    let stall = match held_back {
      Some(stall) => stall,
      None => flushed_one(repository, waits, checkouts, home, deployments).await,
    };

    stalls.insert(repository.clone(), stall);
  }

  // An item's repository behind its own order is not timed: the one before it is, and is told.
  for (repository, waits) in &mut waiting {
    waits.retain(|wait| {
      !chains.iter().any(|chain| {
        chain.number() == wait.id() && chain.orders.iter().any(|order| order.then == *repository)
      })
    });
  }

  waiting.retain(|_, waits| !waits.is_empty());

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

// Every entry whose commit stands deployed is taken back, so an item's record says only what still waits, its
// repository named in the item's `live-repositories` first. Whether every one was taken back.
async fn take_back(vars: &BTreeMap<String, String>, lived: &[(i64, Vec<Option<String>>)]) -> bool {
  let Some(supervisor) = JobService::of_supervisor(vars) else {
    return false;
  };
  let mut all = true;

  for (item, repositories) in lived {
    // Marked before the record that says so is taken back; an item not marked keeps its record.
    let marked = match supervisor.item(*item).await {
      Ok(Some(found)) => match deploy_orders::mark_live(&supervisor, &found, repositories).await {
        Ok(()) => merge_waits::mark_where_merged(&supervisor, &found).await,
        Err(why) => Err(why),
      },
      Ok(None) => Ok(()),
      Err(why) => Err(why),
    };

    if let Err(why) = marked {
      eprintln!("deploy flush: item #{item} was not marked as merged: {why}");
      all = false;
      continue;
    }

    if let Err(why) = closes::taken_back(&supervisor, *item, repositories).await {
      eprintln!("deploy flush: item #{item}'s live closes were not taken back: {why}");
      all = false;
    }
  }

  all
}

// The commit each repository's deployment record says runs, by the name the machine holds the repository by. The
// record is written before the run has switched and checked, so a commit its run has not yet ended live is left out.
pub(crate) fn deployed_commits(
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
) -> BTreeMap<String, String> {
  checkouts
    .iter()
    .filter_map(|(name, checkout)| {
      let root = deploy_root(checkout, home)?;
      let commit = read_json(&root.join(DEPLOYED))?["commit"].as_str()?.to_owned();
      let unfinished = run_of(&root, &commit).is_some_and(|run| run["ending"]["outcome"] != "live");

      (!unfinished).then(|| (name.clone(), commit))
    })
    .collect()
}

/// What the short read has carried on: per repository, the deployed commit its last whole pass handled. Where a
/// repository's deployed commit is the one handled, no item that ended can have gone live since, so the pass reads
/// only the items not ended.
#[derive(Default)]
pub struct Follow {
  handled: Mutex<BTreeMap<String, String>>,
}

/// The change carried on, read every few seconds beside the deployment watch: every entry whose commit
/// stands deployed is taken back, and each repository an item's order puts after one of them is started at once where
/// it may be deployed (`goal_waits`), the judgement read before the take-back so that one that fails is made again. A
/// change reaching several repositories in order therefore goes live one behind the other without waiting a flush
/// period for each, and a repository behind one whose deployment failed is never reached, since the failed
/// entry stands in the record until a mend takes it and the order holds while it does.
/// The hourly flush begins what this pass missed. The items that ended are read only where a deployment
/// moved to a commit its checkout holds since `state` last handled it, the first pass after a start
/// counting every deployment as moved; `state` is kept as handled only once every live entry was taken
/// back.
pub async fn follow(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  deployments: &impl Deployments,
  state: &Follow,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else {
    return Ok(());
  };

  let deployed = deployed_commits(checkouts, home);
  let mut moved = BTreeMap::new();

  for (name, commit) in &deployed {
    let handled = state.handled.lock().unwrap_or_else(PoisonError::into_inner).get(name) == Some(commit);

    if !handled
      && let Some(checkout) = checkouts.get(name)
      && held_by(checkout, commit, commit).await == Some(true)
    {
      moved.insert(name.clone(), commit.clone());
    }
  }

  let unended_only = moved.is_empty();
  let items = match unended_only {
    true => closes::waiting_items(&service).await?,
    false => closes::every_waiting(&service).await?,
  };
  let mut read = waiting(items, checkouts, home, &deployed).await;

  if !read.lived.is_empty() {
    // An ended item's order bars here as well.
    if unended_only {
      let ended = closes::ended_ordered(&service).await?;

      read.chains.extend(waiting(ended, checkouts, home, &deployed).await.chains);
    }

    let judged = goal_waits::judge(db, &service, &read.chains).await?;
    let taken = take_back(vars, &read.lived).await;

    if !taken {
      moved.clear();
    }

    for repository in &judged.ready {
      let Some(waits) = read.waiting.get(repository) else { continue };
      let behind: Vec<Wait> = waits
        .iter()
        .filter(|wait| read.carried.contains(&(wait.id(), repository.clone())))
        .cloned()
        .collect();

      // One ordered after another still to go live is started by the pass that reads that one live.
      if behind.is_empty() || firsts_of(&read.chains, repository).next().is_some() {
        continue;
      }

      println!("deploy follow: {repository} follows a repository of the same change that went live");
      flushed_one(repository, &behind, checkouts, home, deployments).await;
    }
  }

  state.handled.lock().unwrap_or_else(PoisonError::into_inner).extend(moved);

  Ok(())
}

/// One read of the follow-on at the present moment; a test's ground reads nothing.
pub async fn followed(ground: &agency_server::places::Ground, state: &Follow) {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return;
  }

  let checkouts = agency_server::deployed::local_checkouts(&ground.db).await;

  if let Err(why) = follow(&ground.db, ground.vars(), &checkouts, &ground.roots.home, &Testbed, state).await
  {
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
