//! Commits waiting for their repositories' batch deployments that are not going live, told by the deploy queue's
//! flush (docs/agent-control.md, 「The deploy queue is flushed every hour」): a repository no deployment of this
//! machine puts live, told at once for each set of its waiting commits, and a commit still waiting
//! `deploy_stale_minutes` after the first flush read it waiting, told then and again each further
//! `deploy_stale_minutes` it waits, raised from its second telling on to the private room of the account owning its
//! ordering supervisor, unless its orderer's room is bound to the item's scope.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::job_notices;
use crate::watches::deploy_failures::{by_orderer, keyed_by_orderer};
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::{JobService, Orderer, ordered_by_of};
use agency_server::queue::settings;

/// The settings row what the flush has read of the waiting commits stands in.
pub const STATE_KEY: &str = "deploy_stalls";
/// The kind of the notice of a repository nothing deploys.
pub const UNDEPLOYABLE: &str = "deploy-undeployable";
/// The kind of the notice of commits waiting too long.
pub const STALE: &str = "deploy-stale";

const HOUR_MS: i64 = 3_600_000;

/// One commit waiting for a repository's batch deployment: its item, as the job service holds it, and the commit.
#[derive(Clone, Debug)]
pub struct Wait {
  pub item: Value,
  pub commit: String,
}

impl Wait {
  /// The item's number.
  pub fn id(&self) -> i64 {
    self.item["id"].as_i64().unwrap_or_default()
  }
}

/// Why a repository's waiting commits are not going live, as one flush read it, and whether no deployment of this
/// machine puts the repository live at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stall {
  pub why: String,
  pub undeployable: bool,
}

/// What the flush keeps between reads: when each waiting commit was first read waiting, how many times each waiting
/// commit was told as waiting too long, and the waiting commits each repository nothing deploys was told for, each
/// commit keyed by its repository, its item and the commit.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
  #[serde(default)]
  pub since: BTreeMap<String, i64>,
  #[serde(default)]
  pub stale: BTreeMap<String, i64>,
  #[serde(default)]
  pub undeployable: BTreeMap<String, String>,
}

fn key(repository: &str, wait: &Wait) -> String {
  format!("{repository}|{}|{}", wait.id(), wait.commit)
}

fn listed(waits: &[&Wait]) -> String {
  waits
    .iter()
    .map(|wait| {
      let commit = wait.commit.get(..12).unwrap_or(&wait.commit);

      fill_marks(
        &JOB_NOTICES.deploy_stalled_item,
        &[("item", &wait.id().to_string()), ("commit", commit)],
      )
    })
    .collect::<Vec<_>>()
    .join("; ")
}

/// What one stalled notice tells: its kind, the repository it is about and its summary.
struct Telling<'a> {
  event: &'a str,
  repository: &'a str,
  summary: String,
}

/// One notice `telling` owed to the orderer of each of `waits`, one instruction an orderer, its order built by
/// `order` from that orderer's waits listed; the owner's private room for an item whose orderer is not read.
async fn owe(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  telling: &Telling<'_>,
  waits: &[&Wait],
  order: impl Fn(&str) -> String,
) -> Result<(), String> {
  let heard = by_orderer(service, waits.to_vec(), |wait| &wait.item).await;
  let several = heard.len() > 1;

  for (to, waits) in heard {
    let orderer = Orderer {
      room: to.0,
      requester: None,
      ordered_by: to.1.clone(),
      scope_room: false,
    };
    let notice = keyed_by_orderer(stalled_notice(telling, &waits, &order, &orderer), several, &to);

    outbox::owe(db, vars, notice).await?;
  }

  Ok(())
}

// The notice of the waiting commits as `telling` names them, told once, for `orderer`.
fn stalled_notice(
  telling: &Telling<'_>,
  waits: &[&Wait],
  order: impl Fn(&str) -> String,
  orderer: &Orderer,
) -> Notice {
  let ids: Vec<i64> = waits.iter().map(|wait| wait.id()).collect();
  let body = job_notices::deploy_stalled(
    telling.event,
    telling.repository,
    &telling.summary,
    &order(&listed(waits)),
    &ids,
    orderer,
  );

  Notice::instruction(body, Keep::Once)
}

/// Commits told as waiting too long before, raised as well to the private room of the account owning each ordering
/// supervisor, under a key of their own beside the orderers' copies; one whose orderer's room is bound to its
/// item's scope is raised to no one.
async fn raise(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  telling: &Telling<'_>,
  waits: &[&Wait],
  order: impl Fn(&str) -> String,
) -> Result<(), String> {
  let mut unbound: BTreeMap<Option<String>, Vec<&Wait>> = BTreeMap::new();

  for wait in waits {
    let supervisor = match service.orderer_of(&wait.item).await {
      Ok(orderer) if orderer.scope_room => continue,
      Ok(orderer) => orderer.ordered_by,
      Err(_) => ordered_by_of(&wait.item),
    };

    unbound.entry(supervisor).or_default().push(wait);
  }

  for (supervisor, waits) in unbound {
    let named = supervisor.as_deref().map(|name| format!(":{name}")).unwrap_or_default();
    let orderer = Orderer {
      ordered_by: supervisor,
      ..Orderer::default()
    };
    let raised = crate::job_end::raised_to(db, vars, &orderer).await;
    let notice = stalled_notice(telling, &waits, &order, &raised);
    let key = format!("{}@raised{named}", notice.key);

    outbox::owe(db, vars, notice.keyed(key)).await?;
  }

  Ok(())
}

/// The waiting commits of one flush at `now` read against what the flush kept: each commit timed from the first
/// flush that read it waiting, a repository nothing deploys told once for each set of its waiting commits, and the
/// commits still waiting `deploy_stale_minutes` after that first read told once, each with why its repository is
/// not going live as `stalls` gives it. A commit that no longer waits leaves the row. A notice the store would not
/// take is told again by the next flush.
pub async fn told(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  waiting: &BTreeMap<String, Vec<Wait>>,
  stalls: &BTreeMap<String, Stall>,
  now: i64,
) -> Result<(), String> {
  let kept: State = settings::get(db, STATE_KEY)
    .await
    .map_err(|why| why.detail)?
    .and_then(|kept| serde_json::from_str(&kept).ok())
    .unwrap_or_default();
  let bound = agency_server::notice_settings::DEPLOY_STALE_MINUTES
    .whole(db)
    .await
    .saturating_mul(60_000);
  let mut state = State::default();

  for (repository, waits) in waiting {
    let Some(stall) = stalls.get(repository) else { continue };
    let mut overdue: Vec<&Wait> = vec![];
    let mut raised: Vec<&Wait> = vec![];
    let mut longest = 0;

    for wait in waits {
      let key = key(repository, wait);
      let first = kept.since.get(&key).copied().unwrap_or(now);
      let told = kept.stale.get(&key).copied().unwrap_or_default();

      state.since.insert(key.clone(), first);

      if told > 0 {
        state.stale.insert(key, told);
      }

      // Told once it has waited the bound, and again each further bound it waits.
      if now - first >= bound.saturating_mul(told + 1) {
        overdue.push(wait);
        longest = longest.max(now - first);

        if told > 0 {
          raised.push(wait);
        }
      }
    }

    if stall.undeployable {
      let mark = waits.iter().map(|wait| key(repository, wait)).collect::<Vec<_>>().join(",");
      let all: Vec<&Wait> = waits.iter().collect();
      let told_before = kept.undeployable.get(repository) == Some(&mark);
      let telling = Telling {
        event: UNDEPLOYABLE,
        repository,
        summary: format!("Nothing on this machine deploys {repository}"),
      };
      let order = |items: &str| {
        fill_marks(
          &JOB_NOTICES.deploy_undeployable_order,
          &[("repository", repository), ("why", &stall.why), ("items", items)],
        )
      };

      match told_before {
        true => {
          state.undeployable.insert(repository.clone(), mark);
        }
        false => match owe(db, vars, service, &telling, &all, order).await {
          Ok(()) => {
            println!("deploy flush: {repository}, which nothing here deploys, owed for {mark}");
            state.undeployable.insert(repository.clone(), mark);
          }
          Err(why) => {
            eprintln!("deploy flush: {repository}, which nothing here deploys, was not owed: {why}")
          }
        },
      }
    }

    if overdue.is_empty() {
      continue;
    }

    let hours = (longest / HOUR_MS).to_string();
    let order = |items: &str| {
      fill_marks(
        &JOB_NOTICES.deploy_stale_order,
        &[("repository", repository), ("why", &stall.why), ("hours", &hours), ("items", items)],
      )
    };

    let telling = Telling {
      event: STALE,
      repository,
      summary: format!("Commits have waited {hours} hours for {repository}'s batch deployment"),
    };

    let owed = match owe(db, vars, service, &telling, &overdue, &order).await {
      Ok(()) => raise(db, vars, service, &telling, &raised, &order).await,
      Err(why) => Err(why),
    };

    match owed {
      Ok(()) => {
        println!("deploy flush: {} commit(s) of {repository} waiting {hours} hours, owed", overdue.len());

        for wait in &overdue {
          *state.stale.entry(key(repository, wait)).or_default() += 1;
        }
      }
      Err(why) => eprintln!("deploy flush: {repository}'s commits waiting too long were not owed: {why}"),
    }
  }

  let written = serde_json::to_string(&state).map_err(|why| why.to_string())?;

  settings::set(db, STATE_KEY, &written).await.map_err(|why| why.detail)
}
