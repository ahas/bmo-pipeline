use super::drafts::HeldItem;
use super::readiness::{Resting, notices_off, serves};
use super::{WAITING_WHY_LABEL, parent_of, room_of};
use crate::agency;
use crate::item_states::deploy_failed;
use crate::start_room::{self, StartRoom};
use crate::test_line::Counts;
use agency_server::Refusal;
use agency_server::deployed::local_checkouts;
use agency_server::places::Ground;
use agency_server::queue::orderer::ORDERED_BY;
use agency_server::queue::orderer::{JobService, ordered_by_of};
use agency_server::repositories::{ACCOUNT_LABEL, named_by};
use agency_server::role_agents::RoleAgent;
use agency_server::watches::availability::{self, Reading};
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use store::all;

/// An open item as the alarm reads it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Open {
  pub id: i64,
  pub title: String,
  /// The checkout it is to go to, where it names one.
  pub assignee: Option<String>,
  /// The agent its `agent` label names, where it names one: its job waits for that agent alone.
  pub agent: Option<String>,
  /// The model its `model` label names, where it names one: with no agent named, its job waits for a free agent
  /// of its role on that model.
  pub model: Option<String>,
  /// The role its first stage runs as.
  pub role: Option<String>,
  /// Its priority in its queue, the lower first; it may be negative.
  pub priority: i64,
  /// Its place in its queue among items of one priority, the lower first.
  pub position: i64,
  /// The room it was asked in, where it names one: its `roomId`, else the room its `scope` names.
  pub room: Option<i64>,
  /// The item it was raised from, where it names one.
  pub parent: Option<i64>,
  /// The supervisor its `ordered-by` label names, where it names one: the voice a notice of the item takes.
  pub ordered_by: Option<String>,
  /// The account it is for: the one `account_of` reads, else its ordering supervisor's owner, filled in as the
  /// standing is read; its job runs on that account's seats alone.
  pub account: Option<i64>,
  /// The queue it waits in.
  pub queue: String,
  /// Whether its queue is paused or under a hold, and so gives no lease.
  pub paused: bool,
  /// Why its orderer lets it wait, its `waiting-why` label, where it names one.
  pub waiting_why: Option<String>,
  /// What the wait named, its `waiting-for` label; none where the wait names nothing.
  pub waiting_for: Vec<crate::queue::take::Wait>,
  /// The moment the item last changed, what a wait that names nothing is counted from.
  pub changed_at: i64,
  /// Whether it is labelled to start past every limit but memory and disk.
  pub start_now: bool,
}

impl Open {
  /// The item as the orderer's resolver reads it, its ordering supervisor kept under the label it reads.
  pub fn as_item(&self) -> Value {
    json!({
      "id": self.id,
      "title": self.title,
      "roomId": self.room,
      "raisedBy": self.parent,
      "labels": { (ORDERED_BY): self.ordered_by },
    })
  }

  /// The role its job runs as: its `role` label's, else the role a job runs as.
  pub fn role(&self) -> &str {
    self.role.as_deref().unwrap_or_else(|| agency_server::agent_roles::job_role())
  }

  /// The model its job is to take an agent for: its `model` label's where no `agent` label names one
  /// (docs/repositories.md, 「An agent an item names」).
  pub fn asked_model(&self) -> Option<&str> {
    self.model.as_deref().filter(|_| self.agent.is_none())
  }

  /// Its place in the queue's order: the lowest priority, then the earliest place, then the lowest number. This
  /// is the order the seats ask in (docs/agent-control.md, 「The queue's order is its priority」).
  pub fn ordered(&self) -> (i64, i64, i64) {
    (self.priority, self.position, self.id)
  }
}

/// What the queue stands at as one pass reads it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Standing {
  /// The open items in the queues that take leases.
  pub open: Vec<Open>,
  /// The open items in the queues that give no lease.
  pub paused: Vec<Open>,
  /// The checkouts nothing holds now, as `POST /assignments` reads them (docs/api.md, 「assignments and jobs」).
  pub free: Vec<String>,
  /// The repositories that make a job checkout for every launch, each on this machine, by name: no launch of
  /// theirs ever waits for a checkout (docs/worker-slots.md, 「A checkout for every launch」).
  pub growing: Vec<String>,
  /// The repository each checkout is of, by the checkout's name; a checkout it does not name is a base, its
  /// repository its own name.
  pub repositories: BTreeMap<String, String>,
  /// Every checkout agency holds, free or not.
  pub known: Vec<String>,
  /// The repository host work goes to, an item naming no repository, where one is marked (docs/worker-slots.md,
  /// 「Host work」).
  pub host: Option<String>,
  /// The agents that take no more now, as a launch reads them: they carry as many runs at work as an agent
  /// carries at once (docs/role-agents.md, 「When an agent is busy」).
  pub carrying: Vec<String>,
  /// Every agent the store holds, by role and then by name.
  pub agents: Vec<RoleAgent>,
  /// Every role the store holds, by name.
  pub roles: Vec<String>,
  /// Why each free agent that cannot be used now cannot, by its name (docs/agent-control.md, 「An agent that cannot
  /// be used now」): none of them is idle.
  pub unusable: BTreeMap<String, String>,
  /// The free agents held back because their engine already serves all of its runs at once
  /// (docs/agent-control.md, 「A seat whose engine is full asks for nothing」).
  pub limited: BTreeSet<String>,
  /// The agents resting for their provider's peak hours, by name, with when each is free of them, in epoch
  /// seconds (docs/peak-hours.md).
  pub peak: BTreeMap<String, i64>,
  /// The ask standing open on each item, by its number (docs/agent-control.md, 「A free seat asks for the top
  /// item of its place」).
  pub asks: BTreeMap<i64, crate::queue::take::Ask>,
  /// Why the ordered take could not work each item it tried, by the item's number: the look that failed wrote it,
  /// this look reads it back, and it stands on the item's row until a look works the item again
  /// (docs/agent-control.md, 「A take that cannot work an item says so」).
  pub failed: BTreeMap<i64, String>,
  /// What the last look that could not run whole at all said, once it has stood stopped long enough to be told:
  /// the one sentence the platform owner is told. None where the look has run
  /// (docs/agent-control.md, 「A take that cannot work an item says so」).
  pub stalled: Option<String>,
  /// What each item whose launch waits for an earlier job's files is told, by its number.
  pub same_files: BTreeMap<i64, String>,
  /// What holds a new job's start. While it holds an item, no seat asks for that item and no kept answer of its
  /// is carried out; a stage of a running job is still asked about (docs/agent-control.md, 「A launch waits for
  /// room」).
  pub room: StartRoom,
  /// The agents holding a job of their own that rests — its program resting on its own
  /// background work, or its send waiting on shell commands alone — by the agent's name. Such a seat is free for
  /// one more job and is no idle agent: the tellings that name what is idle say what its job waits on instead
  /// (docs/agent-control.md, 「When an agent is idle with a job of its own resting」).
  pub resting: BTreeMap<String, Resting>,
  /// The seats an ask of their own was answered `wait` naming themselves — `@<seat>` carried out on the item
  /// they asked about, which still stands open and carries it — while a job of theirs stands, and which
  /// therefore asks for nothing more until the job it holds ends. The items behind keep their place in the
  /// order with no wait written on them (docs/agent-control.md, 「A seat a wait names itself asks for nothing」).
  pub held_off: Vec<String>,
  /// The accounts the open items are for, each one's seats the queue offers to that account's items alone
  /// (docs/role-agents.md, 「Which agent a run takes」).
  pub accounts: BTreeSet<i64>,
  /// The held items, by their number, which the standing lists with why each is held and what it waits for; the
  /// pass reads them in beside the open ones.
  pub held: Vec<HeldItem>,
}

impl Standing {
  /// The standing of `agents` alone, as far as `takes_work` reads it, for a seat chosen outside the queue's look.
  /// The reading of which seats can be used asks their engines, so it is made only where some seat is switched
  /// on, not at rest and free. A seat named in `own` is held by the work asking, so it is not read as busy.
  pub async fn of_seats(
    ground: &Ground,
    agents: Vec<RoleAgent>,
    own: &[&str],
  ) -> Result<Standing, Refusal> {
    let mut carrying = agency_server::agent_capacity::carried(&ground.db, None).await?.full();

    carrying.retain(|name| !own.contains(&name.as_str()));

    let mut standing = Standing {
      carrying,
      agents,
      ..Standing::default()
    };

    if standing.agents.iter().any(|agent| standing.takes_work(agent)) {
      let reading =
        availability::read(&ground.db, &ground.roots.data, &standing.agents, &standing.carrying).await;

      standing.judged_by(&reading);
    }

    Ok(standing)
  }

  /// What a reading of the seats says of which can be used, kept on the standing.
  pub fn judged_by(&mut self, reading: &Reading) {
    self.unusable = reading.unusable.clone();
    self.limited = reading.limited.clone();
    self.peak = reading.peak.clone();
  }

  /// Whether a seat can work now: switched on, carrying no run, usable, its engine not full, and not at rest.
  /// Whether it serves a given piece of work, by its model, role, place, account or node, is the caller's to say.
  pub fn takes_work(&self, agent: &RoleAgent) -> bool {
    agent.enabled
      && !self.carrying.contains(&agent.name)
      && !self.unusable.contains_key(&agent.name)
      && !self.limited.contains(&agent.name)
      && !self.rests(agent)
  }

  /// Whether a checkout the assignee names, or a checkout of the repository it names, is free, or the repository
  /// it names makes one for every launch, as each on this machine does; for an item naming none, an empty
  /// workbench of the repository marked to take host work, which its launch adds where none is marked
  /// (docs/worker-slots.md, 「Host work」).
  pub fn free_for(&self, assignee: Option<&str>) -> bool {
    let Some(assignee) = assignee.or(self.host.as_deref()) else {
      return true;
    };

    if self.growing.iter().any(|repository| repository == assignee) {
      return true;
    }

    self.free.iter().any(|checkout| {
      let repository = self.repositories.get(checkout).map_or(checkout.as_str(), String::as_str);

      agency_server::queue::workers::answers_to(checkout, repository, assignee)
    })
  }

  /// Whether an item's assignee names a checkout agency holds, by its name or by a name its repository stood under
  /// before a rename (docs/policy.md, 「The renames」).
  pub fn knows(&self, assignee: &str) -> bool {
    let held = |name: &str| self.known.iter().any(|known| known == name);

    held(assignee) || agency_server::repositories::now_named(assignee).is_some_and(|now| held(&now))
  }

  /// The agents switched on, of the item's role, whose road runs `model`, in the item's queue: the
  /// candidates of an item naming that model (docs/role-agents.md, 「The place a seat belongs to」 and 「Which agent
  /// a run takes」).
  pub fn candidates<'a>(&'a self, item: &'a Open, model: &'a str) -> impl Iterator<Item = &'a RoleAgent> {
    self.agents.iter().filter(move |agent| {
      agent.enabled
        && agent.place.as_deref() == Some(item.queue.as_str())
        && agent.role == item.role()
        && agent.runs(model)
    })
  }

  /// Whether `agent` could be given `item` now, as an idle agent is read (docs/agent-control.md, 「A free
  /// seat asks for the top item of its place」): a checkout the item may go to is free or grows, and its
  /// `agent` label names this agent, whatever its role, since the job runs as its agent's; or, naming none,
  /// its role is the agent's and its `model` label names a model the agent's road runs or none.
  pub fn could_take(&self, agent: &RoleAgent, item: &Open) -> bool {
    let named = match &item.agent {
      Some(name) => name == &agent.name,
      None => {
        serves(agent, item)
          && item.role() == agent.role
          && item.model.as_deref().is_none_or(|model| agent.runs(model))
      }
    };

    named && Self::launches(item, agent) && self.free_for(item.assignee.as_deref())
  }

  /// Whether the item's launch may take the seat: a launch for the account the item is for, which takes that
  /// account's seats alone; an item for no account takes none.
  pub fn launches(item: &Open, agent: &RoleAgent) -> bool {
    item.account.is_some()
      && agency_server::role_agents::Launcher {
        account: item.account,
        run_place: None,
      }
      .may_seat(agent)
  }

  /// Whether a seat is one the queue offers: one of an account some open item is for, never a declaration.
  pub fn offers(&self, agent: &RoleAgent) -> bool {
    self.accounts.iter().any(|account| {
      agency_server::role_agents::Launcher {
        account: Some(*account),
        run_place: None,
      }
      .may_seat(agent)
    })
  }

  /// Whether an agent is free: switched on, a seat of an account an open item is for, on a road naming a provider
  /// and a model, and carrying no run.
  pub fn free_now(&self, agent: &RoleAgent) -> bool {
    agent.enabled
      && self.offers(agent)
      && agent.provider.is_some()
      && agent.model.is_some()
      && !self.carrying.contains(&agent.name)
  }

  /// Whether an agent rests, by its switch or for its provider's peak hours.
  pub fn rests(&self, agent: &RoleAgent) -> bool {
    agent.rest || self.peak.contains_key(&agent.name)
  }

  /// Whether an agent is idle here but for the items it could take: free, and able to work now.
  /// A seat at rest takes no work of its own, so it is never the idle agent an item could start on nor one the
  /// owner is told of as having nothing to take, though a run naming it still goes out on it
  /// (`docs/role-agents.md`, 「A seat at rest」).
  pub fn free_agent(&self, agent: &RoleAgent) -> bool {
    self.free_now(agent) && self.takes_work(agent)
  }
}

/// Each item as it is for an account: the one the item names, else its ordering supervisor's owner.
pub async fn for_accounts(db: &DatabaseConnection, open: Vec<Open>) -> Result<Vec<Open>, Refusal> {
  let owners: BTreeMap<String, i64> = all(
    db,
    r#"SELECT "name", "owner_account" FROM "supervisors" WHERE "owner_account" IS NOT NULL"#,
    vec![],
  )
  .await?
  .iter()
  .filter_map(|row| {
    Some((row.try_get::<String>("", "name").ok()?, row.try_get::<i64>("", "owner_account").ok()?))
  })
  .collect();

  Ok(
    open
      .into_iter()
      .map(|mut item| {
        if item.account.is_none() {
          item.account = item.ordered_by.as_ref().and_then(|name| owners.get(name).copied());
        }

        item
      })
      .collect(),
  )
}

/// What agency itself holds of the queue's standing: its checkouts, its jobs, the machine's room a launch is
/// judged by and the alarm's own rows, the open items split by whether their queue gives a lease.
pub async fn held(
  db: &DatabaseConnection,
  nodes: &dyn agency_server::peers::machines::Machines,
  open: Vec<Open>,
  line: Option<Counts>,
) -> Result<Standing, Refusal> {
  // The queue offers each account's seats to its own items alone.
  let open = for_accounts(db, open).await?;
  let accounts: BTreeSet<i64> = open.iter().filter_map(|item| item.account).collect();
  // An item a job of agency's is still at work on waits on nothing, its lease run out or not. The seat a job of
  // its own holds it off by is read from the name the job carries (`item_agent`), which is not the checkout the
  // job runs in (`worker_name`): the two stand under different names on the live machine.
  let standing_jobs: Vec<(i64, Option<String>)> = crate::job_rows::live_items(db)
    .await?
    .iter()
    .filter_map(|row| {
      let seat = row.try_get::<Option<String>>("", "item_agent").ok()?.filter(|seat| !seat.is_empty());

      Some((row.try_get::<i64>("", "item_id").ok()?, seat))
    })
    .collect();
  let working: Vec<i64> = standing_jobs.iter().map(|(item, _)| *item).collect();
  // A `wait` the seat was answered with, naming the seat itself, holds that seat off while a job of its own
  // stands: it takes no second job, so it asks for nothing more until the job it holds ends, and the items
  // behind keep their order with no wait written on them. It is read off the rows kept past a restart: the ask
  // carried out with that wait stands on the item the seat asked about, not on the item its own job stands on,
  // and the asked item must still be open and still carry `@<seat>` (docs/agent-control.md, 「A seat a wait
  // names itself asks for nothing」).
  let held_off: Vec<String> = {
    let standing: BTreeSet<&str> = standing_jobs.iter().filter_map(|(_, seat)| seat.as_deref()).collect();
    let waited = all(
      db,
      r#"SELECT DISTINCT "agent", "item_id" FROM "queue_asks" WHERE "outcome" = 'waiting'"#,
      vec![],
    )
    .await?
    .iter()
    .filter_map(|row| {
      Some((row.try_get::<String>("", "agent").ok()?, row.try_get::<i64>("", "item_id").ok()?))
    })
    .filter(|(seat, item)| {
      standing.contains(&seat.as_str())
        && open
          .iter()
          .any(|open| &open.id == item && open.waiting_for.iter().any(|wait| wait.names_seat(seat)))
    })
    .map(|(seat, _)| seat)
    .collect::<BTreeSet<String>>();
    // The same for a stage of a job at work whose wait names the seat that asked about it: the seat is held off
    // while a job of another item stands on it.
    let mut waited = waited;

    for wait in crate::queue::stage_waits::every(db).await.map_err(Refusal::failed)? {
      let Some(asked) = wait.asked.as_deref() else { continue };

      if wait.why.is_some()
        && working.contains(&wait.item)
        && crate::queue::take::waits_of(wait.waiting_for.as_deref().unwrap_or_default())
          .iter()
          .any(|part| part.names_seat(asked))
        && standing_jobs
          .iter()
          .any(|(item, seat)| *item != wait.item && seat.as_deref() == Some(asked))
      {
        waited.insert(asked.to_owned());
      }
    }

    waited.into_iter().collect()
  };
  let (paused, open): (Vec<Open>, Vec<Open>) = open
    .into_iter()
    .filter(|item| !working.contains(&item.id))
    .partition(|item| item.paused);
  // A checkout is free as an assignment reads it: the holds that have ended let go first, then nothing holding
  // it, a hold no job has started on as much as a job at work.
  agency_server::queue::holds::release_ended(db).await?;

  let busy = agency_server::queue::holds::held_checkouts(db).await?;
  // Busy as a launch reads it, from the same rows (docs/role-agents.md, 「When an agent is busy」).
  let carrying = agency_server::agent_capacity::carried(db, None).await?.full();
  // The seats holding a job of their own that rests. Such a seat is free for one more
  // job — it asks, and an item may start on it — and it is no idle agent: what its own job waits on is told
  // with it instead (docs/agent-control.md, 「When an agent is idle with a job of its own resting」). Which part
  // resting holds it is read off agency's watches, as the mark on its row was written by them; a
  // mark no watch of agency's names stands as resting simply.
  let run_waits = agency::waits_told().await;
  let resting: BTreeMap<String, Resting> = crate::job_rows::resting_jobs(db)
    .await?
    .iter()
    .filter_map(|row| {
      Some((
        row.try_get::<String>("", "item_agent").ok()?,
        Resting {
          job: row.try_get("", "id").ok()?,
          item: row.try_get("", "item_id").ok()?,
          holding: row
            .try_get::<Option<String>>("", "run_name")
            .ok()
            .flatten()
            .as_deref()
            .and_then(|run| run_waits.holding(run))
            .unwrap_or(agency_server::run_waits::HOLDING_MARKED),
        },
      ))
    })
    .fold(BTreeMap::new(), |mut held, (agent, one)| {
      held.entry(agent).or_insert(one);

      held
    });

  let agents = agency_server::role_agents::every(db).await?;
  let roles = agency_server::agent_roles::names(db).await?;

  let workers = agency_server::queue::workers::workers(db).await?;
  let known = workers.iter().map(|worker| worker.name.clone()).collect();
  let host = agency_server::repositories::host(db).await?.map(|repository| repository.name);
  let repositories = workers
    .iter()
    .filter(|worker| worker.is_support())
    .map(|worker| (worker.name.clone(), worker.repository().to_owned()))
    .collect();
  // A base on this machine takes no job, so it is never counted free (docs/worker-slots.md, 「The base checkout
  // and the support checkouts」).
  let free = workers
    .into_iter()
    .filter(|worker| worker.takes_jobs() && !busy.contains(&worker.name))
    .map(|worker| worker.name)
    .collect();
  // What holds a start, read once for the whole standing: the one reading a launch is refused by, and a reason of
  // its own, never a want of checkouts (docs/agent-control.md, 「A launch waits for room」).
  let room = start_room::read(db, nodes, line, agency_server::now_ms()).await?;
  let growing = agency_server::repositories::every(db)
    .await?
    .into_iter()
    .filter(agency_server::repositories::Repository::grows)
    .map(|repository| repository.name)
    .collect();
  let same_files = crate::same_files::launches(db)
    .await
    .map_err(Refusal::failed)?
    .into_iter()
    .map(|(item, shared)| (item, crate::same_files::words(&shared)))
    .collect();

  Ok(Standing {
    same_files,
    failed: BTreeMap::new(),
    // What the take could not work is read into the standing by the pass that runs the look: the items'
    // sentences from the rows that keep them, and this look's own from the process that ran it.
    stalled: None,
    open,
    paused,
    free,
    growing,
    repositories,
    known,
    host,
    carrying,
    agents,
    roles,
    unusable: BTreeMap::new(),
    limited: BTreeSet::new(),
    peak: BTreeMap::new(),
    asks: BTreeMap::new(),
    room,
    resting,
    held_off,
    accounts,
    held: Vec::new(),
  })
}

// The job service's open items, each marked by whether its queue gives a lease — open, holding nothing. An item
// stands open only once an approver approved it or it was raised with an unattended label, so its state is the
// whole of whether it may be launched.
/// Whether an open item's record already holds a merged commit waiting for its deployment: its work stands on main
/// and only its repository's batch deployment remains, so it is no work a checkout could take, and it is told only
/// as waiting to go live (the job service's docs/api.md, 「Where its closes stand」).
pub fn merged_awaiting_deploy(item: &Value) -> bool {
  crate::watches::closes::of(item).iter().any(crate::watches::closes::Close::awaits)
}

/// The job service's open items as a queue offers them. One whose commit waits for its deployment is left out
/// until a run that carried it has ended without going live, which makes it work a checkout takes again. Deploy
/// records are read under `home`.
pub async fn open_items(
  service: &JobService,
  db: &DatabaseConnection,
  home: &Path,
) -> Result<Vec<Open>, String> {
  let queues = service.read("/queues", &[]).await?;
  let taking: Vec<&str> = queues["items"]
    .as_array()
    .into_iter()
    .flatten()
    .filter(|queue| {
      queue["state"] == "open" && queue["holds"].as_array().is_none_or(|holds| holds.is_empty())
    })
    .filter_map(|queue| queue["name"].as_str())
    .collect();

  let items = service.every_page("/items", &[("state", "open")]).await?;
  let checkouts = match items.iter().any(merged_awaiting_deploy) {
    true => local_checkouts(db).await,
    false => BTreeMap::new(),
  };
  let mut open = vec![];

  for item in items.iter().filter(|item| !notices_off(item)) {
    if merged_awaiting_deploy(item) && !deploy_failed(&checkouts, home, item).await {
      continue;
    }

    open.extend(open_of(item, !taking.contains(&item["queueName"].as_str().unwrap_or_default())));
  }

  Ok(open)
}

/// The account an item of the job service is for: the one its `account` label names, else its `account` field's.
pub fn account_of(item: &Value) -> Option<i64> {
  named_by(&item["labels"], ACCOUNT_LABEL)
    .and_then(|account| account.trim().parse().ok())
    .or_else(|| item["account"].as_i64())
}

/// An item of the job service as the queue reads it; none for a member carrying no number. Whether its queue
/// gives no lease is told in, since only the minute pass reads the queues.
pub fn open_of(item: &Value, paused: bool) -> Option<Open> {
  let queue = item["queueName"].as_str().unwrap_or_default().to_owned();
  // A launch takes the seat of the stage it starts at: an item naming its own agent or model is offered to that
  // seat, and one naming neither to that stage's role, the scout, or the coder where its plan is given
  // (docs/repositories.md, 「An agent an item names」).
  let pipeline = crate::pipeline_graph::default();
  let given =
    crate::given_plan::pointed(item).and_then(|_| crate::given_plan::implementation_stage(&pipeline));
  let first_node = match given {
    Some(stage) => {
      let count = crate::pipeline_graph::steps(&pipeline, &[]).len();

      crate::pipeline_graph::node_at(&pipeline, stage, count)
    }
    None => pipeline.node.first(),
  };
  let first = first_node.map(|node| node.key.as_str()).unwrap_or_default();
  let first_role = first_node.map(|node| node.agent.as_str()).unwrap_or_default();
  let seat = agency_server::repositories::stage_seat(&item["labels"], first, first_role, true);

  Some(Open {
    id: item["id"].as_i64()?,
    title: item["title"].as_str().unwrap_or_default().to_owned(),
    assignee: item["assigneeName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned),
    agent: seat.agent,
    model: seat.model,
    role: (!first_role.is_empty()).then(|| first_role.to_owned()),
    priority: item["priority"].as_i64().unwrap_or_default(),
    position: item["position"].as_i64().unwrap_or_default(),
    room: room_of(item),
    parent: parent_of(item),
    ordered_by: ordered_by_of(item),
    account: account_of(item),
    paused,
    waiting_why: named_by(&item["labels"], WAITING_WHY_LABEL).map(str::to_owned),
    waiting_for: named_by(&item["labels"], crate::queue::take::WAITING_FOR_LABEL)
      .map(crate::queue::take::waits_of)
      .unwrap_or_default(),
    changed_at: item["changedAt"].as_i64().unwrap_or_default(),
    start_now: start_room::start_now(&item["labels"]),
    queue,
  })
}
