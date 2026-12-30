//! The order an item's repositories are deployed in, as its `deploy-order` label names it, and what that order keeps
//! from being deployed (agency's docs/agent-control.md, 「The deploy queue is flushed every hour」).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::item_states::repository_of;
use crate::job_notices;
use crate::job_rows;
use crate::watches::closes;
use crate::watches::goal_waits;
use crate::watches::goal_waits::Chain;
use crate::watches::queue_idle::notices_off;
use agency_server::deployed::{deploy_root, local_checkouts};
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, instruction};
use agency_server::queue::orderer::JobService;

/// The label naming the order, `<first>><then>` pairs joined by commas.
pub const LABEL: &str = "deploy-order";
/// The label naming the repositories of an item that went live, which only the pipeline writes.
pub const LIVE_LABEL: &str = "live-repositories";
/// The event of the notice of an order that cannot be kept.
pub const EVENT: &str = "job-deploy-order";

/// `first` is live before `then` is deployed, each by the name this machine holds it by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
  pub first: String,
  pub then: String,
}

/// One part of a `deploy-order` label.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
  Order(Order),
  /// Words that are no pair of two repositories of this machine.
  Unreadable(String),
}

/// The parts a label holds.
pub fn parts(label: &str, checkouts: &BTreeMap<String, PathBuf>) -> Vec<Part> {
  let named = |name: &str| {
    let name = closes::canonical_repository(checkouts, name.trim());

    checkouts.contains_key(&name).then_some(name)
  };
  let pair = |word: &str| {
    let (first, then) = word.split_once('>')?;
    let (first, then) = (named(first)?, named(then)?);

    (first != then).then_some(Order { first, then })
  };

  label
    .split(',')
    .map(str::trim)
    .filter(|word| !word.is_empty())
    .map(|word| pair(word).map_or_else(|| Part::Unreadable(word.to_owned()), Part::Order))
    .collect()
}

/// The orders of one item that still hold, and the parts of its label that name none.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Standing {
  pub orders: Vec<Order>,
  pub unreadable: Vec<String>,
}

/// The names a label of comma-joined repositories lists.
fn listed(item: &Value, label: &str) -> Vec<String> {
  item["labels"][label]
    .as_str()
    .unwrap_or_default()
    .split(',')
    .map(str::trim)
    .filter(|name| !name.is_empty())
    .map(str::to_owned)
    .collect()
}

/// How the order of `item` stands, `waiting` its commits not live and `lived` its repositories read live now. An order
/// holds while `then` waits and `first` is not live: it has an entry in the record, or it has none and the item has
/// not seen it go live. A `first` whose checkout declares no deploy root is live at its merge.
pub fn standing(
  item: &Value,
  waiting: &[(String, String)],
  lived: &[String],
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
) -> Standing {
  let Some(label) = item["labels"][LABEL].as_str() else { return Standing::default() };
  let recorded: Vec<String> =
    closes::of(item).iter().filter_map(|close| repository_of(close, item)).collect();
  let live = listed(item, LIVE_LABEL);
  let among = |names: &[String], asked: &str| names.iter().any(|name| closes::same_name(name, asked));
  let holds = |order: &Order| {
    let deploys = checkouts.get(&order.first).and_then(|checkout| deploy_root(checkout, home)).is_some();

    deploys
      && waiting.iter().any(|(repository, _)| *repository == order.then)
      && !among(lived, &order.first)
      && (among(&recorded, &order.first) || !among(&live, &order.first))
  };
  let mut standing = Standing::default();

  for part in parts(label, checkouts) {
    match part {
      Part::Order(order) if holds(&order) => standing.orders.push(order),
      Part::Order(_) => {}
      Part::Unreadable(words) => standing.unreadable.push(words),
    }
  }

  standing
}

/// `live-repositories` of `item` naming the repositories of its `lived` entries as well.
pub async fn mark_live(service: &JobService, item: &Value, lived: &[Option<String>]) -> Result<(), String> {
  let Some(id) = item["id"].as_i64() else { return Ok(()) };
  let mut live = listed(item, LIVE_LABEL);
  let before = live.len();

  for repository in lived {
    let Some(name) = repository.as_deref().or_else(|| item["assigneeName"].as_str()) else {
      continue;
    };

    if !live.iter().any(|held| closes::same_name(held, name)) {
      live.push(name.to_owned());
    }
  }

  if live.len() == before {
    return Ok(());
  }

  service.merge_labels(&[id], &[(LIVE_LABEL, Some(&live.join(",")))]).await
}

/// Why a repository is not deployed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bar {
  /// The orders of these items make a circle of these repositories.
  Ring {
    repositories: Vec<String>,
    items: Vec<i64>,
  },
  /// A part of the item's label names no order.
  Unreadable { part: String, item: i64 },
  /// The item orders `then` after `first`, which is not about to go live.
  Unmet {
    first: String,
    then: String,
    item: i64,
  },
}

impl Bar {
  /// The reason as the notices give it.
  pub fn said(&self) -> String {
    match self {
      Bar::Ring {
        repositories,
        items,
      } => {
        let items: Vec<String> = items
          .iter()
          .map(|item| fill_marks(&JOB_NOTICES.deploy_failed_item, &[("item", &item.to_string())]))
          .collect();

        fill_marks(
          &JOB_NOTICES.go_live_ring,
          &[("repositories", &repositories.join(", ")), ("items", &items.join(", "))],
        )
      }
      Bar::Unreadable { part, .. } => fill_marks(&JOB_NOTICES.go_live_unreadable, &[("part", part)]),
      Bar::Unmet { first, then, item } => fill_marks(
        &JOB_NOTICES.go_live_unmet,
        &[("first", first), ("then", then), ("item", &item.to_string())],
      ),
    }
  }

  // The items whose labels make the trouble.
  fn items(&self) -> &[i64] {
    match self {
      Bar::Ring { items, .. } => items,
      Bar::Unreadable { item, .. } | Bar::Unmet { item, .. } => std::slice::from_ref(item),
    }
  }
}

/// The repositories `repository` is deployed only after.
pub fn firsts_of<'a>(chains: &'a [Chain], repository: &'a str) -> impl Iterator<Item = &'a String> {
  chains
    .iter()
    .flat_map(|chain| &chain.orders)
    .filter(move |order| order.then == repository)
    .map(|order| &order.first)
}

// One trouble of the orders themselves, and the repositories it bars.
struct Cause {
  repositories: Vec<String>,
  bar: Bar,
}

// Every trouble of `chains`: each circle once, each unreadable part of each item and each order whose `first` is not
// about to go live.
fn causes(chains: &[Chain]) -> Vec<Cause> {
  let orders = || chains.iter().flat_map(|chain| chain.orders.iter().map(move |order| (chain, order)));
  let mut causes = Vec::new();
  let mut ringed: BTreeSet<&str> = BTreeSet::new();

  for (_, order) in orders() {
    let after = reached(chains, &order.then);

    if ringed.contains(order.then.as_str()) || !after.contains(order.then.as_str()) {
      continue;
    }

    let ring: BTreeSet<&str> = after
      .iter()
      .copied()
      .filter(|repository| reached(chains, repository).contains(order.then.as_str()))
      .collect();
    let items: BTreeSet<i64> = orders()
      .filter(|(_, order)| ring.contains(order.first.as_str()) && ring.contains(order.then.as_str()))
      .map(|(chain, _)| chain.number())
      .collect();
    let repositories: Vec<String> = ring.iter().map(|named| (*named).to_owned()).collect();

    ringed.extend(ring);
    causes.push(Cause {
      repositories: repositories.clone(),
      bar: Bar::Ring {
        repositories,
        items: items.into_iter().collect(),
      },
    });
  }

  for chain in chains {
    for part in &chain.unreadable {
      causes.push(Cause {
        repositories: chain.commits.iter().map(|(repository, _)| repository.clone()).collect(),
        bar: Bar::Unreadable {
          part: part.clone(),
          item: chain.number(),
        },
      });
    }
  }

  let waited: BTreeSet<&str> = chains
    .iter()
    .filter(|chain| !chain.ended)
    .flat_map(|chain| &chain.commits)
    .map(|(repository, _)| repository.as_str())
    .collect();

  for (chain, order) in orders() {
    let coming = chain.commits.iter().any(|(repository, _)| *repository == order.first)
      && (!chain.ended || waited.contains(order.first.as_str()));

    if !coming {
      causes.push(Cause {
        repositories: vec![order.then.clone()],
        bar: Bar::Unmet {
          first: order.first.clone(),
          then: order.then.clone(),
          item: chain.number(),
        },
      });
    }
  }

  causes
}

/// Each repository the orders of `chains` keep from being deployed. A circle bars every repository in it, an
/// unreadable label every waiting repository of its item, and a `first` that is not about to go live its `then`;
/// what is ordered after a barred repository is barred for the same reason.
pub fn barred(chains: &[Chain]) -> BTreeMap<String, Bar> {
  let mut barred = BTreeMap::new();

  for cause in causes(chains) {
    for repository in cause.repositories {
      barred.entry(repository).or_insert_with(|| cause.bar.clone());
    }
  }

  let mut grew = true;

  while grew {
    grew = false;

    for order in chains.iter().flat_map(|chain| &chain.orders) {
      if let Some(why) = barred.get(&order.first).cloned()
        && !barred.contains_key(&order.then)
      {
        barred.insert(order.then.clone(), why);
        grew = true;
      }
    }
  }

  barred
}

/// What reads the orders to tell their troubles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
  /// The hourly flush, which tells every trouble.
  Flush,
  /// An item's change, which tells no `first` that is not about to go live: a merge under way looks like one.
  Change,
}

fn notice_key(item: i64) -> String {
  format!("{EVENT}:{item}")
}

// Whether the merge of `first` for the item is still under way.
async fn merging(db: &DatabaseConnection, item: &Value, first: &str) -> Result<bool, String> {
  let entered = closes::of(item).iter().any(|close| {
    (close.open() || close.testing())
      && repository_of(close, item).is_some_and(|named| closes::same_name(&named, first))
  });

  if entered {
    return Ok(true);
  }

  let id = item["id"].as_i64().unwrap_or_default();

  job_rows::holds_item(db, id, i64::MAX).await.map_err(|why| why.detail)
}

// The troubles of one item that stand to be told.
async fn standing_troubles<'a>(
  db: &DatabaseConnection,
  item: &Value,
  troubles: &'a [Bar],
) -> Result<Vec<&'a Bar>, String> {
  let mut standing = Vec::new();

  for bar in troubles {
    if let Bar::Unmet { first, .. } = bar
      && merging(db, item, first).await?
    {
      continue;
    }

    standing.push(bar);
  }

  Ok(standing)
}

/// The orderer of each item told why its deploy order cannot be kept, once for the same label and reasons, and the
/// notice of every item with no such reason any more let go.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  chains: &[Chain],
  reading: Reading,
) -> Result<(), String> {
  let mut owed = outbox::owed(db, &format!("{EVENT}:")).await?;
  let mut troubles: BTreeMap<i64, Vec<Bar>> = BTreeMap::new();

  for cause in causes(chains) {
    for item in cause.bar.items() {
      troubles.entry(*item).or_default().push(cause.bar.clone());
    }
  }

  for (id, troubles) in troubles {
    let told = owed.remove(&id.to_string());
    let Some(chain) = chains.iter().find(|chain| chain.number() == id) else { continue };
    let label = chain.item["labels"][LABEL].as_str().unwrap_or_default();
    let marked = |bars: &[&Bar]| {
      let why = bars.iter().map(|bar| bar.said()).collect::<Vec<_>>().join("; ");

      (format!("{label}: {why}"), why)
    };
    let mut standing = match notices_off(&chain.item) {
      true => Vec::new(),
      false => standing_troubles(db, &chain.item, &troubles).await?,
    };

    if !standing.is_empty() && told.as_ref().is_some_and(|told| told.mark == marked(&standing).0) {
      continue;
    }

    if reading == Reading::Change {
      standing.retain(|bar| !matches!(bar, Bar::Unmet { .. }));
    }

    if standing.is_empty() {
      if told.is_some() {
        job_notices::let_go(db, vars, id, &notice_key(id), "deploy order").await;
      }

      continue;
    }

    let (mark, why) = marked(&standing);

    if told.is_some_and(|told| told.mark == mark) {
      continue;
    }

    let orderer = service.orderer_of(&chain.item).await?;
    let order = fill_marks(
      &JOB_NOTICES.go_live_wait_order,
      &[("item", &id.to_string()), ("named", label), ("why", &why)],
    );
    let summary = format!("The deploy order of Job#{id} cannot be kept");
    let body = instruction(EVENT, id, &orderer, summary, order);

    outbox::owe(db, vars, Notice::instruction(body, Keep::Standing).marked(mark)).await?;
    println!("job of item #{id}: its deploy order owed to its orderer: {why}");
  }

  for item in owed.keys().filter_map(|item| item.parse().ok()) {
    job_notices::let_go(db, vars, item, &notice_key(item), "deploy order").await;
  }

  Ok(())
}

/// An item's change read for the deploy orders, so a trouble is told as it arises and a notice let go once its
/// trouble is gone. Only an item naming an order, or told of one, is read for.
pub async fn item_changed(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  data: &Value,
) -> Result<(), String> {
  let Some(id) = data["id"].as_i64() else { return Ok(()) };

  if !data["labels"][LABEL].is_string() && !outbox::owed(db, &notice_key(id)).await?.contains_key("") {
    return Ok(());
  }

  let checkouts = local_checkouts(db).await;
  let home = PathBuf::from(vars.get("HOME").map(String::as_str).unwrap_or_default());
  let chains = goal_waits::chains_of(service, &checkouts, &home).await?;

  tell(db, vars, service, &chains, Reading::Change).await
}

// The repositories the orders lead to from `from`, itself among them only where a circle leads back.
fn reached<'a>(chains: &'a [Chain], from: &str) -> BTreeSet<&'a str> {
  let mut reached = BTreeSet::new();
  let mut todo = vec![from];

  while let Some(first) = todo.pop() {
    for order in chains.iter().flat_map(|chain| &chain.orders).filter(|order| order.first == first) {
      if reached.insert(order.then.as_str()) {
        todo.push(&order.then);
      }
    }
  }

  reached
}
