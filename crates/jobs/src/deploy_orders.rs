//! The order an item's repositories are deployed in, as its `deploy-order` label names it, and what that order keeps
//! from being deployed (agency's docs/agent-control.md, 「The deploy queue is flushed every hour」).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::item_states::repository_of;
use crate::watches::closes;
use crate::watches::goal_waits::Chain;
use agency_server::deployed::deploy_root;
use agency_server::queue::orderer::JobService;

/// The label naming the order, `<first>><then>` pairs joined by commas.
pub const LABEL: &str = "deploy-order";
/// The label naming the repositories of an item that went live, which only the pipeline writes.
pub const LIVE_LABEL: &str = "live-repositories";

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

/// The repositories `repository` is deployed only after.
pub fn firsts_of<'a>(chains: &'a [Chain], repository: &'a str) -> impl Iterator<Item = &'a String> {
  chains
    .iter()
    .flat_map(|chain| &chain.orders)
    .filter(move |order| order.then == repository)
    .map(|order| &order.first)
}

/// Each repository the orders of `chains` keep from being deployed. A circle bars every repository in it, an
/// unreadable label every waiting repository of its item, and a `first` that is not about to go live its `then`;
/// what is ordered after a barred repository is barred for the same reason.
pub fn barred(chains: &[Chain]) -> BTreeMap<String, Bar> {
  let orders = || chains.iter().flat_map(|chain| chain.orders.iter().map(move |order| (chain, order)));
  let mut barred = BTreeMap::new();

  for (_, order) in orders() {
    let after = reached(chains, &order.then);

    if !after.contains(order.then.as_str()) {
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

    for repository in &ring {
      barred.entry((*repository).to_owned()).or_insert_with(|| Bar::Ring {
        repositories: ring.iter().map(|named| (*named).to_owned()).collect(),
        items: items.iter().copied().collect(),
      });
    }
  }

  for chain in chains {
    let Some(part) = chain.unreadable.first() else { continue };

    for (repository, _) in &chain.commits {
      barred.entry(repository.clone()).or_insert_with(|| Bar::Unreadable {
        part: part.clone(),
        item: chain.number(),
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
      barred.entry(order.then.clone()).or_insert_with(|| Bar::Unmet {
        first: order.first.clone(),
        then: order.then.clone(),
        item: chain.number(),
      });
    }
  }

  let mut grew = true;

  while grew {
    grew = false;

    for (_, order) in orders() {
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
