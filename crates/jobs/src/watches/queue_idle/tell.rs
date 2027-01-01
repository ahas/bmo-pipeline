use super::belongs::Belongs;
use super::readiness::{
  Why, agent_refusal, kept_from_work, not_let_wait, notices_off, roads_of_queue, role_unknown,
  unlaunchable, why_waiting, without_candidate,
};
use super::standing::{Open, Standing, for_accounts, open_of};
use super::{
  AGENT_TOLD_PREFIX, NO_CANDIDATE_TOLD_PREFIX, PAUSED_TOLD_PREFIX, ROLE_TOLD_PREFIX, ROOM_TOLD_PREFIX,
  TAKE_FAILED_OWED, TAKE_STOPPED_OWED, UNLAUNCHABLE_TOLD_PREFIX, UNUSED_OWED, UNUSED_SEEN_PREFIX,
  UNUSED_TOLD_PREFIX, room_of,
};
use crate::job_notices;
use crate::queue::take::CODE_SAME_FILES;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::queue::orderer::{JobService, Orderer, ordered_by_of};
use agency_server::role_agents::RoleAgent;
use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use server_base::Refusal;
use server_base::settings;
use std::collections::{BTreeMap, BTreeSet};
use tool_call::account_service::AccountService;

// The item numbers a family of rows is kept for, each with its moment.
async fn marks(db: &DatabaseConnection, prefix: &str) -> Result<BTreeMap<i64, i64>, Refusal> {
  let mut held = BTreeMap::new();

  for name in settings::named(db, prefix).await? {
    if let (Ok(id), Some(at)) = (name.parse::<i64>(), setting_number(db, &format!("{prefix}{name}")).await?)
    {
      held.insert(id, at);
    }
  }

  Ok(held)
}

// The told rows of a family let go for every item no longer among `standing`; the items still told answered.
pub(super) async fn kept_marks(
  db: &DatabaseConnection,
  prefix: &str,
  standing: &BTreeSet<i64>,
) -> Result<BTreeSet<i64>, String> {
  let fault = |why: Refusal| why.detail;
  let told = marks(db, prefix).await.map_err(fault)?;

  for id in told.keys().filter(|id| !standing.contains(id)) {
    settings::forget(db, &format!("{prefix}{id}")).await.map_err(fault)?;
  }

  Ok(told.into_keys().filter(|id| standing.contains(id)).collect())
}

// The orderer of an item as the pass finds it: through the job service where the deployment names one, else
// the room the item names itself.
async fn orderer(service: Option<&JobService>, item: &Value) -> Result<Orderer, String> {
  match service {
    Some(service) => service.orderer_of(item).await,
    None => Ok(Orderer {
      room: room_of(item),
      requester: None,
      ordered_by: ordered_by_of(item),
      scope_room: false,
    }),
  }
}

// The free agents of one receiver, role and model that one item keeps from work.
struct Kept<'a> {
  item: i64,
  to: Belongs,
  role: &'a str,
  model: &'a str,
  agents: BTreeSet<&'a str>,
}

// Each item with each role and model it keeps from work, by the key its rows are kept under.
fn kept_pairs(standing: &Standing) -> BTreeMap<String, Kept<'_>> {
  let mut pairs = BTreeMap::new();

  for idle in kept_from_work(standing) {
    let (role, model) = (idle.agent.role.as_str(), idle.agent.model.as_deref().unwrap_or_default());

    let to = Belongs::of_agent(idle.agent);

    for item in idle.items {
      pairs
        .entry(format!("{}:{}:{role}:{model}", item.id, to.key()))
        .or_insert_with(|| Kept {
          item: item.id,
          to: to.clone(),
          role,
          model,
          agents: BTreeSet::new(),
        })
        .agents
        .insert(idle.agent.name.as_str());
    }
  }

  pairs
}

// Since when each pair has stood, the moment kept for a new one and let go for one that no longer stands.
async fn seen_since(
  db: &DatabaseConnection,
  pairs: &BTreeMap<String, Kept<'_>>,
  now: i64,
) -> Result<BTreeMap<String, i64>, String> {
  let fault = |why: Refusal| why.detail;
  let mut seen = BTreeMap::new();

  for pair in settings::named(db, UNUSED_SEEN_PREFIX).await.map_err(fault)? {
    let key = format!("{UNUSED_SEEN_PREFIX}{pair}");

    if pairs.contains_key(&pair) {
      seen.insert(pair, setting_number(db, &key).await.map_err(fault)?.unwrap_or(now));
    } else {
      settings::forget(db, &key).await.map_err(fault)?;
    }
  }

  for pair in pairs.keys() {
    if !seen.contains_key(pair) {
      settings::set(db, &format!("{UNUSED_SEEN_PREFIX}{pair}"), &now.to_string())
        .await
        .map_err(fault)?;
      seen.insert(pair.clone(), now);
    }
  }

  Ok(seen)
}

// The pairs already told, each let go once its item no longer waits for the receiver it was told to.
async fn told_pairs(db: &DatabaseConnection, standing: &Standing) -> Result<BTreeSet<String>, String> {
  let fault = |why: Refusal| why.detail;
  let waiting: BTreeSet<(i64, String)> = not_let_wait(standing)
    .iter()
    .map(|item| (item.id, Belongs::of_item(item).key()))
    .collect();
  let mut told = BTreeSet::new();

  for pair in settings::named(db, UNUSED_TOLD_PREFIX).await.map_err(fault)? {
    let mut parts = pair.split(':');
    let item = parts.next().and_then(|item| item.parse::<i64>().ok());
    let still = item
      .zip(parts.next())
      .is_some_and(|(item, to)| waiting.contains(&(item, to.to_owned())));

    if still {
      told.insert(pair);
    } else {
      settings::forget(db, &format!("{UNUSED_TOLD_PREFIX}{pair}")).await.map_err(fault)?;
    }
  }

  Ok(told)
}

// What a receiver is told of its due pairs, each with how long it has stood, and how many agents they keep: the
// agents counted by role and model, each item once with its longest time.
fn kept_order(standing: &Standing, due: &[(&Kept<'_>, i64)]) -> (usize, String) {
  let mut agents: BTreeMap<(&str, &str), BTreeSet<&str>> = BTreeMap::new();
  let mut stood: BTreeMap<i64, i64> = BTreeMap::new();

  for (kept, for_ms) in due {
    agents.entry((kept.role, kept.model)).or_default().extend(&kept.agents);

    let longest = stood.entry(kept.item).or_default();

    *longest = (*longest).max(*for_ms);
  }

  let counted: Vec<String> = agents
    .iter()
    .map(|((role, model), names)| {
      fill_marks(
        &QUEUE_IDLE.agents_unused_agent,
        &[("count", &names.len().to_string()), ("role", role), ("model", model)],
      )
    })
    .collect();
  let items: Vec<String> = not_let_wait(standing)
    .iter()
    .filter_map(|item| {
      let minutes = (stood.get(&item.id)? / 60_000).to_string();

      Some(fill_marks(
        &QUEUE_IDLE.agents_unused_item,
        &[("item", &item.id.to_string()), ("minutes", &minutes)],
      ))
    })
    .collect();
  let order = fill_marks(
    &QUEUE_IDLE.agents_unused_order,
    &[("agents", &counted.join(", ")), ("items", &items.join(", "))],
  );

  (agents.values().map(BTreeSet::len).sum(), order)
}

/// The free agents that waiting items keep from work told to those they work for, once for each item, role and
/// model that has stood so for `unused_seconds`, in one notice a receiver, kept while a told item of its still waits
/// (docs/agent-control.md, 「An idle agent with nothing to take is told to those it works for」).
pub async fn tell_unused(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  accounts: &AccountService,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  let Some(receiver) = Receiver::of(vars) else { return Ok(()) };
  let fault = |why: Refusal| why.detail;
  let pairs = kept_pairs(standing);
  let seen = seen_since(db, &pairs, now).await?;
  let told = told_pairs(db, standing).await?;
  let mut due: BTreeMap<&Belongs, Vec<(&String, &Kept<'_>, i64)>> = BTreeMap::new();

  for (pair, kept) in &pairs {
    let Some(for_ms) = seen.get(pair).map(|since| now - since) else { continue };

    if for_ms >= QUEUE_IDLE.unused_seconds.saturating_mul(1000) {
      due.entry(&kept.to).or_default().push((pair, kept, for_ms));
    }
  }

  due.retain(|_, pairs| pairs.iter().any(|(pair, ..)| !told.contains(*pair)));

  let still_told: BTreeSet<String> = told
    .iter()
    .filter_map(|pair| pair.split(':').nth(1))
    .map(str::to_owned)
    .chain(due.keys().map(|to| to.key()))
    .collect();
  let mut owed = outbox::owed(db, UNUSED_OWED).await?;

  for (suffix, row) in &owed {
    if !suffix.strip_prefix(':').is_some_and(|to| still_told.contains(to)) {
      outbox::let_go_as_read(db, vars, &format!("{UNUSED_OWED}{suffix}"), row).await?;
    }
  }

  for (to, pairs) in due {
    let key = format!("{UNUSED_OWED}:{}", to.key());
    let orderer = match to.orderer(db, &receiver, accounts, None, &standing.agents).await {
      Ok(Some(orderer)) => orderer,
      Ok(None) => {
        if let Some(row) = owed.remove(&format!(":{}", to.key())) {
          outbox::let_go_as_read(db, vars, &key, &row).await?;
        }

        continue;
      }
      Err(why) => {
        eprintln!("queue: whom to tell of {}'s agents kept from work was not read: {why}", to.key());

        continue;
      }
    };
    let stood: Vec<(&Kept<'_>, i64)> = pairs.iter().map(|(_, kept, for_ms)| (*kept, *for_ms)).collect();
    let (agents, order) = kept_order(standing, &stood);
    let body = agency_server::watches::availability::owner_instruction(
      UNUSED_OWED,
      &key,
      format!("{agents} agents are kept from work"),
      order.clone(),
      &orderer,
    );

    outbox::owe(db, vars, Notice::instruction(body, Keep::Kept)).await?;

    for (pair, ..) in pairs {
      settings::set(db, &format!("{UNUSED_TOLD_PREFIX}{pair}"), &now.to_string())
        .await
        .map_err(fault)?;
    }

    println!("queue: {order}, owed to {}", to.key());
  }

  Ok(())
}

// The item a failure is kept for, as this look holds it, else as the job service does: none where the service holds
// it no longer, or its notices are switched off.
async fn failed_item(
  db: &DatabaseConnection,
  service: &JobService,
  standing: &Standing,
  id: i64,
) -> Result<Option<Open>, String> {
  if let Some(item) = standing.open.iter().chain(&standing.paused).find(|item| item.id == id) {
    return Ok(Some(item.clone()));
  }

  let item = service.item(id).await?.filter(|item| !notices_off(item));
  let read = item.and_then(|item| open_of(&item, false)).into_iter().collect();

  Ok(for_accounts(db, read).await.map_err(|why| why.detail)?.pop())
}

/// The items the ordered take could not work, told to those they belong to as one instruction a receiver, kept
/// while any of its items stands so and owed again when its set of items changed (docs/agent-control.md, 「A take
/// that cannot work an item says so」). A queue that cannot work an item asks nothing about it, never clears the
/// wait written on it and launches nothing of it, so this is never only a line in a log.
pub async fn tell_take_failures(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  accounts: &AccountService,
  standing: &Standing,
) -> Result<(), String> {
  let (Some(receiver), Some(service)) = (Receiver::of(vars), JobService::of(vars)) else {
    return Ok(());
  };
  let mut failed: BTreeMap<Belongs, Vec<(Open, &String)>> = BTreeMap::new();

  for (&id, why) in &standing.failed {
    if let Some(item) = failed_item(db, &service, standing, id).await? {
      failed.entry(Belongs::of_item(&item)).or_default().push((item, why));
    }
  }

  let mut owed = outbox::owed(db, TAKE_FAILED_OWED).await?;
  let standing_keys: BTreeSet<String> = failed.keys().map(|to| format!(":{}", to.key())).collect();

  for (suffix, row) in &owed {
    let key = format!("{TAKE_FAILED_OWED}{suffix}");

    if key != TAKE_STOPPED_OWED && !standing_keys.contains(suffix) {
      outbox::let_go_as_read(db, vars, &key, row).await?;
    }
  }

  for (to, items) in failed {
    let suffix = format!(":{}", to.key());
    let key = format!("{TAKE_FAILED_OWED}{suffix}");
    let mark = items.iter().map(|(item, _)| item.id.to_string()).collect::<Vec<_>>().join(",");
    let row = owed.remove(&suffix);

    if row.as_ref().is_some_and(|row| row.mark == mark) {
      continue;
    }

    let account = items.iter().find_map(|(item, _)| item.account);
    let orderer = match to.orderer(db, &receiver, accounts, account, &standing.agents).await {
      Ok(Some(orderer)) => orderer,
      Ok(None) => {
        if let Some(row) = row {
          outbox::let_go_as_read(db, vars, &key, &row).await?;
        }

        continue;
      }
      Err(why) => {
        eprintln!(
          "queue: whom to tell of {}'s items the take could not work was not read: {why}",
          to.key()
        );

        continue;
      }
    };
    let listed: Vec<String> = items
      .iter()
      .map(|(item, why)| {
        fill_marks(&QUEUE_IDLE.take_failed_item, &[("item", &item.id.to_string()), ("why", why)])
      })
      .collect();
    let body = agency_server::watches::availability::owner_instruction(
      TAKE_FAILED_OWED,
      &key,
      format!("{} items the queue could not work", items.len()),
      fill_marks(&QUEUE_IDLE.take_failed_order, &[("items", &listed.join("; "))]),
      &orderer,
    );

    outbox::owe(db, vars, Notice::instruction(body, Keep::Kept).marked(mark.clone())).await?;
    println!("queue: the take cannot work what it marks {mark}, owed to {}", to.key());
  }

  Ok(())
}

/// The look that has stood stopped whole for `take_stall_seconds`, told to the platform owner's private room, since
/// a queue whose look has not run works nothing: kept while it stands, owed again where its cause changed
/// (docs/agent-control.md, 「A take that cannot work an item says so」).
pub async fn tell_stopped_look(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  standing: &Standing,
) -> Result<(), String> {
  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let owed = outbox::owed(db, TAKE_STOPPED_OWED).await?.remove("");
  let Some(said) = &standing.stalled else {
    if let Some(owed) = owed {
      outbox::let_go_as_read(db, vars, TAKE_STOPPED_OWED, &owed).await?;
    }

    return Ok(());
  };
  // The mark is the cause, so the owner is told again only where it changed.
  let mark = stall_mark(said);

  if owed.is_some_and(|owed| owed.mark == mark) {
    return Ok(());
  }

  let listed = fill_marks(&QUEUE_IDLE.take_failed_look, &[("why", said)]);
  let body = agency_server::watches::availability::owner_instruction(
    TAKE_FAILED_OWED,
    TAKE_STOPPED_OWED,
    "The queue's ordered take has not looked".to_owned(),
    fill_marks(&QUEUE_IDLE.take_failed_order, &[("items", &listed)]),
    &Orderer::default(),
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Kept).marked(mark.clone())).await?;
  println!("queue: the take has not looked, marked {mark}, owed to the owner");

  Ok(())
}

/// The mark of one stopped look: the digest of its cause.
fn stall_mark(said: &str) -> String {
  use sha2::{Digest, Sha256};

  format!("look:{}", &format!("{:x}", Sha256::digest(said.as_bytes()))[..12])
}

/// Each open item standing under a reason someone outside the queue must mend, or whose launch waits for the same
/// files, told to its orderer once for that
/// kind of reason after `room_wait_seconds` under it (docs/agent-control.md, 「A waiting item whose reason someone
/// must mend is told to its orderer」); the mark let go once the item stands under no such reason. A seat at work, a
/// seat at rest, an engine full of runs and an item behind others in the order are not told: the seat asks by itself
/// once it is free. An item `without_candidate` holds is left to its own notice. `since` holds since when each
/// subject's reason holds, as the kept reasons answer it.
pub async fn tell_room_waits(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  standing: &Standing,
  since: &BTreeMap<String, i64>,
  now: i64,
) -> Result<(), String> {
  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let service = JobService::of(vars);
  let fault = |why: Refusal| why.detail;
  let idle: Vec<&RoleAgent> = standing.agents.iter().filter(|agent| standing.free_agent(agent)).collect();
  let lacking: BTreeSet<i64> = without_candidate(standing).iter().map(|item| item.id).collect();
  let wanting: Vec<(&Open, Why)> = standing
    .open
    .iter()
    .filter(|item| !lacking.contains(&item.id))
    .map(|item| (item, why_waiting(standing, item, &idle)))
    .filter(|(_, why)| why.must_be_mended() || why.kind == CODE_SAME_FILES)
    .collect();
  let ids: BTreeSet<i64> = wanting.iter().map(|(item, _)| item.id).collect();

  let_go_marks(db, ROOM_TOLD_PREFIX, &ids).await?;

  for (item, why) in wanting {
    let key = format!("{ROOM_TOLD_PREFIX}{}", item.id);
    let Some(from) = since.get(&format!("item:{}", item.id)).copied() else { continue };

    if now - from < QUEUE_IDLE.room_wait_seconds.saturating_mul(1000)
      || settings::get(db, &key).await.map_err(fault)?.as_deref() == Some(why.kind)
    {
      continue;
    }

    let orderer = orderer(service.as_ref(), &item.as_item()).await?;
    let order = fill_marks(
      &QUEUE_IDLE.room_order,
      &[
        ("item", &item.id.to_string()),
        ("minutes", &((now - from) / 60_000).to_string()),
        ("why", &why.text),
      ],
    );
    let notice = agency_server::outbox::instruction(
      "item-waits-for-room",
      item.id,
      &orderer,
      format!("Job#{} cannot be taken", item.id),
      order,
    );

    outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
    settings::set(db, &key, why.kind).await.map_err(fault)?;
    println!("queue: item #{} cannot be taken ({}), owed to its orderer", item.id, why.kind);
  }

  Ok(())
}

/// The open items that cannot go told to their orderer once each: those its paused queue holds, and those
/// whose assignee no checkout is of; each row let go once its item no longer stands so.
pub async fn tell_stuck(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let service = JobService::of(vars);
  let fault = |why: Refusal| why.detail;
  let paused: BTreeSet<i64> = standing.paused.iter().map(|item| item.id).collect();
  let was_paused = marks(db, PAUSED_TOLD_PREFIX).await.map_err(fault)?;
  let told = kept_marks(db, PAUSED_TOLD_PREFIX, &paused).await?;

  // An item told as waiting on its paused queue that now waits in a queue that gives leases is told so once.
  for item in standing.open.iter().filter(|item| was_paused.contains_key(&item.id)) {
    let orderer = orderer(service.as_ref(), &item.as_item()).await?;
    let order =
      fill_marks(&JOB_NOTICES.resumed_order, &[("item", &item.id.to_string()), ("queue", &item.queue)]);
    let notice = agency_server::outbox::instruction(
      "item-queue-resumed",
      item.id,
      &orderer,
      format!("Job#{}'s queue gives leases again", item.id),
      order,
    );

    outbox::owe(db, vars, Notice::instruction(notice, Keep::Once).riding()).await?;
    println!(
      "queue: item #{}'s queue {} gives leases again, owed to its orderer",
      item.id, item.queue
    );
  }

  for item in standing.paused.iter().filter(|item| !told.contains(&item.id)) {
    let orderer = orderer(service.as_ref(), &item.as_item()).await?;

    let notice = job_notices::paused(item.id, &item.queue, &orderer);

    outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
    settings::set(db, &format!("{PAUSED_TOLD_PREFIX}{}", item.id), &now.to_string())
      .await
      .map_err(fault)?;
    println!("queue: item #{} waits on its paused queue {}, owed to its orderer", item.id, item.queue);
  }

  let stuck = unlaunchable(standing);
  let standing_ids: BTreeSet<i64> = stuck.iter().map(|item| item.id).collect();
  let told = kept_marks(db, UNLAUNCHABLE_TOLD_PREFIX, &standing_ids).await?;

  for item in stuck.into_iter().filter(|item| !told.contains(&item.id)) {
    let assignee = item.assignee.as_deref().unwrap_or_default();
    let orderer = orderer(service.as_ref(), &item.as_item()).await?;

    let notice = job_notices::unlaunchable(item.id, assignee, &orderer);

    outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
    settings::set(db, &format!("{UNLAUNCHABLE_TOLD_PREFIX}{}", item.id), &now.to_string())
      .await
      .map_err(fault)?;
    println!(
      "queue: item #{} names {assignee}, which no checkout is of, owed to its orderer",
      item.id
    );
  }

  let refused: Vec<(&Open, String)> = standing
    .open
    .iter()
    .chain(&standing.paused)
    .filter_map(|item| Some((item, agent_refusal(standing, item)?)))
    .collect();
  let refused_ids: BTreeSet<i64> = refused.iter().map(|(item, _)| item.id).collect();

  let_go_marks(db, AGENT_TOLD_PREFIX, &refused_ids).await?;

  for (item, why) in refused {
    let label = item.agent.as_deref().unwrap_or_default();

    tell_agent_refused(db, vars, item.id, &item.as_item(), label, &why).await?;
  }

  let unknown = role_unknown(standing);
  let unknown_ids: BTreeSet<i64> = unknown.iter().map(|item| item.id).collect();

  let_go_marks(db, ROLE_TOLD_PREFIX, &unknown_ids).await?;

  for item in unknown {
    let label = item.role.as_deref().unwrap_or_default();

    tell_role_unknown(db, vars, item.id, &item.as_item(), label, &standing.roles).await?;
  }

  let lacking = without_candidate(standing);
  let lacking_ids: BTreeSet<i64> = lacking.iter().map(|item| item.id).collect();

  let_go_marks(db, NO_CANDIDATE_TOLD_PREFIX, &lacking_ids).await?;

  for item in lacking {
    let (role, model) = (item.role(), item.asked_model().unwrap_or_default());
    let agents = roads_of_queue(role, &item.queue, item.account, &standing.agents);

    tell_no_candidate(db, vars, item.id, &item.as_item(), role, model, &agents).await?;
  }

  Ok(())
}

/// An item no launch takes for its model told to its orderer, once for that role and model (docs/agent-control.md,
/// 「An item's change is told to its orderer」): the role and the model told are kept by the item, so the same pair
/// is not told again and another one is. `item` carries its title and what its orderer is found by; `agents` the
/// roads of the agents of the role its launch may take.
/// Answers whether it was told now.
#[allow(clippy::too_many_arguments)]
pub async fn tell_no_candidate(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  item: &Value,
  role: &str,
  model: &str,
  agents: &str,
) -> Result<bool, String> {
  if Receiver::of(vars).is_none() {
    return Ok(false);
  }

  let fault = |why: Refusal| why.detail;
  let key = format!("{NO_CANDIDATE_TOLD_PREFIX}{id}");
  let pair = format!("{role} {model}");

  if settings::get(db, &key).await.map_err(fault)?.as_deref() == Some(pair.as_str()) {
    return Ok(false);
  }

  let mut item = item.clone();

  item["id"] = json!(id);

  let orderer = orderer(JobService::of(vars).as_ref(), &item).await?;

  let notice = job_notices::no_candidate(id, role, model, agents, &orderer);

  outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
  settings::set(db, &key, &pair).await.map_err(fault)?;
  println!(
    "queue: item #{id} names model={model} for the {role} role, which no agent it may take runs, owed to its \
     orderer"
  );

  Ok(true)
}

/// An item whose launch was refused for its `agent` label told to its orderer, once for that label
/// (docs/agent-control.md, 「An item's change is told to its orderer」): the label told is kept by the item, so
/// the same label refused again is not told again and another one is. Answers whether it was told now.
pub async fn tell_agent_refused(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  item: &Value,
  label: &str,
  why: &str,
) -> Result<bool, String> {
  let notice = |orderer: &Orderer| job_notices::agent_refused(id, label, why, orderer);
  let said = format!("queue: item #{id} names agent={label}, which no job can run on, owed to its orderer");

  tell_once(db, vars, id, item, label, AGENT_TOLD_PREFIX, notice, said).await
}

/// An item whose `role` label names no role agency holds told to its orderer, once for that label, with the roles it
/// holds. Answers whether it was told now.
pub async fn tell_role_unknown(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  item: &Value,
  label: &str,
  roles: &[String],
) -> Result<bool, String> {
  let notice = |orderer: &Orderer| job_notices::role_unknown(id, label, roles, orderer);
  let said =
    format!("queue: item #{id} names role={label}, which agency does not hold, owed to its orderer");

  tell_once(db, vars, id, item, label, ROLE_TOLD_PREFIX, notice, said).await
}

// A label told to its item's orderer once, the label told kept by the item under `prefix`.
#[allow(clippy::too_many_arguments)]
async fn tell_once(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  item: &Value,
  label: &str,
  prefix: &str,
  notice: impl FnOnce(&Orderer) -> Value,
  said: String,
) -> Result<bool, String> {
  if Receiver::of(vars).is_none() {
    return Ok(false);
  }

  let fault = |why: Refusal| why.detail;
  let key = format!("{prefix}{id}");

  if settings::get(db, &key).await.map_err(fault)?.as_deref() == Some(label) {
    return Ok(false);
  }

  let mut item = item.clone();

  item["id"] = json!(id);

  let orderer = orderer(JobService::of(vars).as_ref(), &item).await?;

  outbox::owe(db, vars, Notice::instruction(notice(&orderer), Keep::Once)).await?;
  settings::set(db, &key, label).await.map_err(fault)?;
  println!("{said}");

  Ok(true)
}

// The marks of a family kept by an item's number let go for every item no longer among `standing`, so an item that
// comes to stand so again is told again.
async fn let_go_marks(
  db: &DatabaseConnection,
  prefix: &str,
  standing: &BTreeSet<i64>,
) -> Result<(), String> {
  let fault = |why: Refusal| why.detail;

  for id in settings::named(db, prefix).await.map_err(fault)? {
    if id.parse::<i64>().is_ok_and(|id| !standing.contains(&id)) {
      settings::forget(db, &format!("{prefix}{id}")).await.map_err(fault)?;
    }
  }

  Ok(())
}

/// The mark of an item's refused `agent` label let go, as a job of the item is launched.
pub async fn agent_told_let_go(db: &DatabaseConnection, id: i64) {
  if let Err(why) = settings::forget(db, &format!("{AGENT_TOLD_PREFIX}{id}")).await {
    eprintln!("queue: the told mark of item #{id}'s agent was not let go: {}", why.detail);
  }
}

/// The mark of an item's model told as having no candidate let go, as a job of the item is launched.
pub async fn no_candidate_told_let_go(db: &DatabaseConnection, id: i64) {
  if let Err(why) = settings::forget(db, &format!("{NO_CANDIDATE_TOLD_PREFIX}{id}")).await {
    eprintln!("queue: the told mark of item #{id}'s model was not let go: {}", why.detail);
  }
}

async fn setting_number(db: &DatabaseConnection, key: &str) -> Result<Option<i64>, Refusal> {
  Ok(
    settings::get(db, key)
      .await?
      .and_then(|value| value.trim().parse::<i64>().ok())
      .filter(|value| *value > 0),
  )
}
