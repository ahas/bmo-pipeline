//! Which repositories with a merged commit may be deployed now, and which commits wait for their goal
//! (docs/agent-control.md, 「The deploy queue is flushed every hour」): the one judgement of it, which every
//! deployment this pipeline starts and every reading of a waiting commit takes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use bmo_agency_client::GoalWait;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::deploy_orders::{self, Bar, Order, firsts_of};
use crate::item_states::repository_of;
use crate::job_end::{REASON_CLOSE_WAIT, WAIT_REASON_LABEL};
use crate::job_rows;
use crate::queue::stage_waits::{self, StageWait};
use crate::queue::take::{self, Named, Wait};
use crate::watches::closes::{self, Close};
use crate::watches::deploy_flush;
use agency_server::deployed::local_checkouts;
use agency_server::queue::orderer::JobService;
use agency_server::repositories::REPOSITORIES_LABEL;

/// The label naming the goal an item stands under, and its value for an item found to fit none.
const GOAL_LABEL: &str = "goal";
const NO_GOAL: &str = "none";
/// The state of a goal that holds no deployment back any more.
const GOAL_DONE: &str = "done";

/// The merged commits of one item that are not live, each with its repository, and what its deploy order says of
/// them. An ended item's is read for what it bars alone: it starts no deployment and waits for no goal.
pub struct Chain {
  pub item: Value,
  pub commits: Vec<(String, String)>,
  pub orders: Vec<Order>,
  pub unreadable: Vec<String>,
  pub ended: bool,
}

impl Chain {
  pub fn number(&self) -> i64 {
    number(&self.item)
  }
}

/// A commit that waits for its goal.
#[derive(Clone, Debug, PartialEq)]
pub struct Held {
  pub item: i64,
  pub commit: String,
  pub wait: GoalWait,
}

/// What may be deployed now.
#[derive(Debug, Default, PartialEq)]
pub struct Judged {
  /// The repositories that may be deployed, each after every repository an order puts before it.
  pub ready: Vec<String>,
  /// The commits of the repositories a goal holds back.
  pub held: Vec<Held>,
  /// The repositories a deploy order keeps from being deployed, and why.
  pub barred: BTreeMap<String, Bar>,
}

/// The judgement over every commit that waits for its deployment as the job service and this machine's
/// deployment records stand now.
pub async fn read(
  db: &DatabaseConnection,
  service: &JobService,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
) -> Result<Judged, String> {
  judge(db, service, &chains_of(service, checkouts, home).await?).await
}

pub(crate) async fn chains_of(
  service: &JobService,
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
) -> Result<Vec<Chain>, String> {
  // An ended item waits for nothing, and reading one costs a git run for each of its commits, so only those whose
  // deploy order can bar something are read.
  let mut items = closes::waiting_items(service).await?;

  items.extend(closes::ended_ordered(service).await?);

  let deployed = deploy_flush::deployed_commits(checkouts, home);

  Ok(deploy_flush::waiting(items, checkouts, home, &deployed).await.chains)
}

/// How one item's waiting commits stand.
#[derive(Debug, Default, PartialEq)]
pub struct ItemStanding {
  /// The repositories to deploy now for them, in order, those an order puts before them among them.
  pub ready: Vec<String>,
  /// The goals holding its other repositories back.
  pub held: Vec<GoalWait>,
  /// Those of its repositories a deploy order keeps back, and why.
  pub barred: Vec<(String, Bar)>,
  /// The orders kept for its repositories.
  pub orders: Vec<Order>,
  /// Whether several of its repositories wait with no order among them and nothing barred.
  pub unordered: bool,
}

/// The judgement as it stands on the commits of `item`.
pub async fn of_item(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  item: &Value,
) -> Result<ItemStanding, String> {
  let checkouts = local_checkouts(db).await;
  let home = PathBuf::from(vars.get("HOME").map(String::as_str).unwrap_or_default());
  let chains = chains_of(service, &checkouts, &home).await?;
  let judged = judge(db, service, &chains).await?;
  let held: Vec<GoalWait> = judged
    .held
    .iter()
    .filter(|held| held.item == number(item))
    .map(|held| held.wait.clone())
    .collect();
  let mut ready: Vec<String> = Vec::new();
  let mut barred: Vec<(String, Bar)> = Vec::new();
  let mut own: BTreeSet<String> = BTreeSet::new();

  for close in closes::of(item).iter().filter(|close| close.waiting().is_some()) {
    let Some(named) = repository_of(close, item) else { continue };
    let named = closes::canonical_repository(&checkouts, &named);

    own.insert(named.clone());

    if let Some(why) = judged.barred.get(&named) {
      barred.push((named, why.clone()));
    } else if !ready.contains(&named) && !held.iter().any(|wait| wait.repository == named) {
      ready.push(named);
    }
  }

  let mut at = 0;

  while let Some(then) = ready.get(at).cloned() {
    for first in firsts_of(&chains, &then) {
      if judged.ready.contains(first) && !ready.contains(first) {
        ready.push(first.clone());
      }
    }

    at += 1;
  }

  ready.sort_by_key(|named| judged.ready.iter().position(|ordered| ordered == named).unwrap_or(usize::MAX));

  // Another item's order counts only where it stands between two of this one's repositories.
  let mut orders: Vec<Order> = Vec::new();

  for chain in &chains {
    for order in &chain.orders {
      let kept =
        own.contains(&order.then) && (chain.number() == number(item) || own.contains(&order.first));

      if kept && !orders.contains(order) {
        orders.push(order.clone());
      }
    }
  }

  let unordered = own.len() > 1 && orders.is_empty() && barred.is_empty();

  Ok(ItemStanding {
    ready,
    held,
    barred,
    orders,
    unordered,
  })
}

/// The judgement over `chains`. What a deploy order bars is not deployed (`deploy_orders::barred`). A commit of an item
/// under a goal waits while another item of that goal still has work to do on its repository, or on a repository the
/// item's own order puts before it. One commit free to go takes its whole repository with it, and every repository an
/// order puts before that one. The goals are read only where a commit stands under one, and a read the job service
/// fails is an error.
pub async fn judge(
  db: &DatabaseConnection,
  service: &JobService,
  chains: &[Chain],
) -> Result<Judged, String> {
  let goals = goals_of(service, chains).await?;
  let under: Vec<Option<&str>> = chains
    .iter()
    .map(|chain| {
      let id = goal_named(&chain.item).filter(|_| !chain.ended)?;
      let goal = goals.get(id)?;

      goal.holds(chain.number()).then_some(id)
    })
    .collect();
  let mut blockers = own_blockers(db, service, &goals, chains, &under).await?;

  carry_forward(chains, &under, &mut blockers);

  let barred = deploy_orders::barred(chains);
  let ready = released(chains, &under, &blockers, &barred);
  let held = chains
    .iter()
    .zip(&under)
    .filter_map(|(chain, goal)| goal.map(|goal| (chain, goal)))
    .flat_map(|(chain, goal)| {
      let waiting = chain
        .commits
        .iter()
        .filter(|(repository, _)| !ready.contains(repository) && !barred.contains_key(repository));

      waiting.filter_map(|(repository, commit)| {
        let items = blockers.get(&(goal.to_owned(), repository.clone()))?;

        Some(Held {
          item: chain.number(),
          commit: commit.clone(),
          wait: GoalWait {
            goal: goal.to_owned(),
            title: goals[goal].title.clone(),
            repository: repository.clone(),
            items: items.iter().copied().collect(),
          },
        })
      })
    })
    .collect();

  Ok(Judged {
    ready: ordered(chains, ready),
    held,
    barred,
  })
}

/// A goal not done, as far as a deployment waits on it.
struct Goal {
  title: String,
  /// Every item of its list.
  items: BTreeSet<i64>,
  /// Those of them still in the queue or leased, as the job service holds them.
  unfinished: Vec<Value>,
}

impl Goal {
  fn holds(&self, item: i64) -> bool {
    self.items.contains(&item)
  }
}

/// The goals and, per goal and repository, the items waited for.
type Blockers = BTreeMap<(String, String), BTreeSet<i64>>;

fn number(item: &Value) -> i64 {
  item["id"].as_i64().unwrap_or_default()
}

pub(crate) fn goal_named(item: &Value) -> Option<&str> {
  item["labels"][GOAL_LABEL]
    .as_str()
    .map(str::trim)
    .filter(|goal| !goal.is_empty() && *goal != NO_GOAL)
}

// The path of one goal, its id kept one segment whatever it holds.
fn goal_path(id: &str) -> Result<String, String> {
  let mut url = reqwest::Url::parse("http://job/goals").map_err(|why| why.to_string())?;

  url
    .path_segments_mut()
    .map_err(|()| "the goals' path takes no segment".to_owned())?
    .push(id);

  Ok(url.path().to_owned())
}

// Each goal a chain's item names that still holds deployments back; a goal deleted or done is left out.
async fn goals_of(service: &JobService, chains: &[Chain]) -> Result<BTreeMap<String, Goal>, String> {
  let named: BTreeSet<&str> = chains
    .iter()
    .filter(|chain| !chain.ended)
    .filter_map(|chain| goal_named(&chain.item))
    .collect();
  let mut goals = BTreeMap::new();

  for id in named {
    let path = format!("{}?items=true", goal_path(id)?);
    let goal = service.call(reqwest::Method::GET, &path, None).await?;

    if goal.is_null() || goal["state"] == GOAL_DONE {
      continue;
    }

    let items: BTreeSet<i64> = goal["items"]
      .as_array()
      .ok_or_else(|| format!("the job service answered no items of goal {id}"))?
      .iter()
      .map(number)
      .collect();
    let label = format!("{GOAL_LABEL}={id}");
    let mut unfinished =
      service.every_page("/items", &[("label", &label), ("state", "open,leased")]).await?;

    unfinished.retain(|item| items.contains(&number(item)));
    goals.insert(
      id.to_owned(),
      Goal {
        title: goal["title"].as_str().unwrap_or_default().to_owned(),
        items,
        unfinished,
      },
    );
  }

  Ok(goals)
}

// Per goal and repository a chain waits in, the items of the goal with work left on that repository.
async fn own_blockers(
  db: &DatabaseConnection,
  service: &JobService,
  goals: &BTreeMap<String, Goal>,
  chains: &[Chain],
  under: &[Option<&str>],
) -> Result<Blockers, String> {
  let pairs: BTreeSet<(&str, &str)> = chains
    .iter()
    .zip(under)
    .filter_map(|(chain, goal)| goal.map(|goal| (chain, goal)))
    .flat_map(|(chain, goal)| chain.commits.iter().map(move |(repository, _)| (goal, repository.as_str())))
    .collect();
  let mut blockers = Blockers::new();

  if pairs.is_empty() {
    return Ok(blockers);
  }

  let stages = stage_waits::every(db).await.map_err(|why| why.to_string())?;
  let mut stuck: BTreeMap<i64, bool> = BTreeMap::new();

  for (goal, repository) in pairs {
    for member in &goals[goal].unfinished {
      if !changes(member, repository) || finished(db, member, repository).await? {
        continue;
      }

      let id = number(member);
      let waits_on_deploy = match stuck.get(&id) {
        Some(known) => *known,
        None => {
          let read = needs_a_deploy(db, service, &stages, member).await?;

          stuck.insert(id, read);
          read
        }
      };

      if !waits_on_deploy {
        blockers.entry((goal.to_owned(), repository.to_owned())).or_default().insert(id);
      }
    }
  }

  Ok(blockers)
}

// Whether the item changes the repository: it is assigned to it, names it among its repositories or closed there.
fn changes(item: &Value, repository: &str) -> bool {
  let assigned = item["assigneeName"].as_str();
  let listed = item["labels"][REPOSITORIES_LABEL].as_str().unwrap_or_default().split(',');
  let closed = closes::of(item).into_iter().filter_map(|close| close.repository);

  assigned
    .into_iter()
    .chain(listed)
    .map(str::to_owned)
    .chain(closed)
    .any(|named| closes::same_name(&named, repository))
}

// Whether the item has nothing left to merge in the repository. A record taken off after a job's end is told
// apart from one never written by the reason that end kept, which a relaunch may leave on an item with a job.
async fn finished(db: &DatabaseConnection, item: &Value, repository: &str) -> Result<bool, String> {
  let record = closes::of(item);
  let entry = record
    .iter()
    .find(|close| repository_of(close, item).is_some_and(|named| closes::same_name(&named, repository)));

  if let Some(close) = entry {
    return Ok(close.awaits());
  }

  if !record.is_empty() {
    return Ok(record.iter().all(Close::awaits));
  }

  if item["labels"][WAIT_REASON_LABEL] != REASON_CLOSE_WAIT {
    return Ok(false);
  }

  let held = job_rows::holds_item(db, number(item), i64::MAX).await.map_err(|why| why.to_string())?;

  Ok(!held)
}

// Whether the item can only go on once something is deployed: it waits, itself or through the ends it waits for,
// for an item to go live, or for the end of one that is held or has a commit waiting for its deployment.
async fn needs_a_deploy(
  db: &DatabaseConnection,
  service: &JobService,
  stages: &[StageWait],
  item: &Value,
) -> Result<bool, String> {
  let mut seen = BTreeSet::from([number(item)]);
  let mut todo = vec![item.clone()];

  while let Some(item) = todo.pop() {
    for wait in pending_waits(db, service, stages, &item).await? {
      let named = match wait {
        Wait::ItemDeploy(_) => return Ok(true),
        Wait::ItemEnd(named) => named,
        Wait::Seat(_) | Wait::At(_) => continue,
      };

      if !seen.insert(named) {
        continue;
      }

      let Some(next) = service.item(named).await? else { continue };

      if next["state"] == "held" || closes::of(&next).iter().any(Close::awaits) {
        return Ok(true);
      }

      todo.push(next);
    }
  }

  Ok(false)
}

// The items the item still waits for, as its `waiting-for` label and its stages' waits name them.
async fn pending_waits(
  db: &DatabaseConnection,
  service: &JobService,
  stages: &[StageWait],
  item: &Value,
) -> Result<Vec<Wait>, String> {
  let id = number(item);
  let label = item["labels"][take::WAITING_FOR_LABEL]
    .as_str()
    .map(|said| (said, item["changedAt"].as_i64().unwrap_or_default(), None));
  let staged = stages.iter().filter(|stage| stage.item == id).filter_map(|stage| {
    let said = stage.waiting_for.as_deref()?;

    Some((said, stage.waited_at.unwrap_or_default(), stage.asked.as_deref()))
  });
  let mut pending = Vec::new();

  for (said, since, asked) in label.into_iter().chain(staged) {
    let parts: Vec<take::Part> =
      take::parts_of(said).into_iter().filter(|part| part.named_item().is_some()).collect();
    let now = agency_server::now_ms();
    let come = take::parts_come(db, &Named::Service(service), id, &parts, since, now, asked).await;

    for (part, come) in parts.into_iter().zip(come) {
      match come {
        Some(true) => {}
        Some(false) => pending.extend(part.wait),
        None => return Err(format!("whether {} has come for item #{id} was not read", part.raw)),
      }
    }
  }

  Ok(pending)
}

// A repository a goal holds back holds back, under that goal, the repositories an item's order puts after it.
fn carry_forward(chains: &[Chain], under: &[Option<&str>], blockers: &mut Blockers) {
  let mut grew = true;

  while grew {
    grew = false;

    for (chain, goal) in chains.iter().zip(under) {
      let Some(goal) = goal else { continue };

      for order in &chain.orders {
        let Some(carried) = blockers.get(&((*goal).to_owned(), order.first.clone())).cloned() else {
          continue;
        };
        let held = blockers.entry(((*goal).to_owned(), order.then.clone())).or_default();
        let before = held.len();

        held.extend(carried);
        grew |= held.len() > before;
      }
    }
  }
}

// The repositories with a commit free to go, and every repository an order puts before one of them.
fn released(
  chains: &[Chain],
  under: &[Option<&str>],
  blockers: &Blockers,
  barred: &BTreeMap<String, Bar>,
) -> BTreeSet<String> {
  let mut ready: BTreeSet<String> = chains
    .iter()
    .zip(under)
    .filter(|(chain, _)| !chain.ended)
    .flat_map(|(chain, goal)| {
      chain.commits.iter().filter(move |(repository, _)| {
        !barred.contains_key(repository)
          && goal.is_none_or(|goal| !blockers.contains_key(&(goal.to_owned(), repository.clone())))
      })
    })
    .map(|(repository, _)| repository.clone())
    .collect();
  let mut grew = true;

  while grew {
    grew = false;

    for order in chains.iter().flat_map(|chain| &chain.orders) {
      if ready.contains(&order.then) {
        grew |= ready.insert(order.first.clone());
      }
    }
  }

  ready
}

// The repositories each after those an order puts before it, by name where no order says. None of them stands in a
// circle, which is barred.
fn ordered(chains: &[Chain], mut left: BTreeSet<String>) -> Vec<String> {
  let mut order = Vec::with_capacity(left.len());

  while let Some(next) = left
    .iter()
    .find(|repository| !firsts_of(chains, repository).any(|first| left.contains(first)))
    .cloned()
  {
    left.remove(&next);
    order.push(next);
  }

  order
}
