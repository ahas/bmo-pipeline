use super::readiness::{
  Why, agent_refusal, kept_from_work, not_let_wait, role_unknown, unlaunchable, why_waiting,
  without_candidate,
};
use super::standing::{Open, Standing};
use super::{
  AGENT_TOLD_PREFIX, NO_CANDIDATE_TOLD_PREFIX, PAUSED_TOLD_PREFIX, ROLE_TOLD_PREFIX, ROOM_TOLD_PREFIX,
  TAKE_FAILED_OWED, UNLAUNCHABLE_TOLD_PREFIX, UNUSED_OWED, UNUSED_SEEN_PREFIX, UNUSED_TOLD_PREFIX, room_of,
};
use crate::job_notices;
use agency_server::Refusal;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::queue::orderer::{JobService, Orderer, ordered_by_of};
use agency_server::queue::settings;
use agency_server::role_agents::RoleAgent;
use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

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

// The free agents of one role and model that one item keeps from work.
struct Kept<'a> {
  item: i64,
  role: &'a str,
  model: &'a str,
  agents: BTreeSet<&'a str>,
}

// Each item with each role and model it keeps from work, by the key its rows are kept under.
fn kept_pairs(standing: &Standing) -> BTreeMap<String, Kept<'_>> {
  let mut pairs = BTreeMap::new();

  for idle in kept_from_work(standing) {
    let (role, model) = (idle.agent.role.as_str(), idle.agent.model.as_deref().unwrap_or_default());

    for item in idle.items {
      pairs
        .entry(format!("{}:{role}:{model}", item.id))
        .or_insert_with(|| Kept {
          item: item.id,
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

// The pairs already told, each let go once its item no longer waits.
async fn told_pairs(db: &DatabaseConnection, standing: &Standing) -> Result<BTreeSet<String>, String> {
  let fault = |why: Refusal| why.detail;
  let waiting: BTreeSet<i64> = not_let_wait(standing).iter().map(|item| item.id).collect();
  let mut told = BTreeSet::new();

  for pair in settings::named(db, UNUSED_TOLD_PREFIX).await.map_err(fault)? {
    let item = pair.split_once(':').and_then(|(item, _)| item.parse::<i64>().ok());

    if item.is_some_and(|item| waiting.contains(&item)) {
      told.insert(pair);
    } else {
      settings::forget(db, &format!("{UNUSED_TOLD_PREFIX}{pair}")).await.map_err(fault)?;
    }
  }

  Ok(told)
}

// What the owner is told of the due pairs, each with how long it has stood, and how many agents they keep: the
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

/// The free agents that waiting items keep from work told to the owner's private room, once for each item, role
/// and model that has stood so for `unused_seconds`, in one notice kept while a told item still waits
/// (docs/agent-control.md, 「An idle agent with nothing to take is told to the owner」).
pub async fn tell_unused(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let fault = |why: Refusal| why.detail;
  let pairs = kept_pairs(standing);
  let seen = seen_since(db, &pairs, now).await?;
  let told = told_pairs(db, standing).await?;
  let due: Vec<(&String, &Kept<'_>, i64)> = pairs
    .iter()
    .filter_map(|(pair, kept)| {
      let for_ms = now - seen.get(pair)?;

      (for_ms >= QUEUE_IDLE.unused_seconds.saturating_mul(1000)).then_some((pair, kept, for_ms))
    })
    .collect();

  if due.iter().all(|(pair, ..)| told.contains(*pair)) {
    if told.is_empty()
      && let Some(owed) = outbox::owed(db, UNUSED_OWED).await?.remove("")
    {
      outbox::let_go_as_read(db, vars, UNUSED_OWED, &owed).await?;
    }

    return Ok(());
  }

  let stood: Vec<(&Kept<'_>, i64)> = due.iter().map(|(_, kept, for_ms)| (*kept, *for_ms)).collect();
  let (agents, order) = kept_order(standing, &stood);
  let body = agency_server::watches::availability::owner_instruction(
    UNUSED_OWED,
    UNUSED_OWED,
    format!("{agents} agents are kept from work"),
    order.clone(),
    None,
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Kept)).await?;

  for (pair, ..) in due {
    settings::set(db, &format!("{UNUSED_TOLD_PREFIX}{pair}"), &now.to_string())
      .await
      .map_err(fault)?;
  }

  println!("queue: {order}, owed to the owner");

  Ok(())
}

/// What the ordered take could not work, told to the owner's private room as one instruction kept while anything
/// stands so and owed again when what it tells changed: each item the look could not work, and beside them the
/// look that has stood stopped whole for `take_stall_seconds` (docs/agent-control.md, 「A take that cannot work an
/// item says so」). A queue that cannot work an item asks nothing about it, never clears the wait written on it and
/// launches nothing of it, and a queue whose look has not run at all works nothing, so this is never only a line
/// in a log.
pub async fn tell_take_failures(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  standing: &Standing,
) -> Result<(), String> {
  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let owed = outbox::owed(db, TAKE_FAILED_OWED).await?.remove("");
  let failed: Vec<(&i64, &String)> = standing.failed.iter().collect();

  if failed.is_empty() && standing.stalled.is_none() {
    if let Some(owed) = owed {
      outbox::let_go_as_read(db, vars, TAKE_FAILED_OWED, &owed).await?;
    }

    return Ok(());
  }

  // The mark is what is being told: each item's number, and a look that has stood stopped by its cause, so the
  // owner is owed the instruction again when either changed and left alone while the same thing stands.
  let mut mark: Vec<String> = failed.iter().map(|(id, _)| id.to_string()).collect();

  if let Some(said) = &standing.stalled {
    mark.push(stall_mark(said));
  }

  let mark = mark.join(",");

  if owed.is_some_and(|owed| owed.mark == mark) {
    return Ok(());
  }

  let mut listed: Vec<String> = standing
    .stalled
    .as_deref()
    .map(|why| fill_marks(&QUEUE_IDLE.take_failed_look, &[("why", why)]))
    .into_iter()
    .collect();

  listed.extend(
    failed.iter().map(|(id, why)| {
      fill_marks(&QUEUE_IDLE.take_failed_item, &[("item", &id.to_string()), ("why", why)])
    }),
  );

  let order = fill_marks(&QUEUE_IDLE.take_failed_order, &[("items", &listed.join("; "))]);
  let summary = match (&standing.stalled, failed.len()) {
    (Some(_), 0) => "The queue's ordered take has not looked".to_owned(),
    (Some(_), most) => {
      format!("The queue's ordered take has not looked, with {most} items it could not work")
    }
    (None, most) => format!("{most} items the queue could not work"),
  };
  let body = agency_server::watches::availability::owner_instruction(
    TAKE_FAILED_OWED,
    TAKE_FAILED_OWED,
    summary,
    order,
    None,
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Kept).marked(mark.clone())).await?;
  println!("queue: the take cannot work what it marks {mark}, owed to the owner");

  Ok(())
}

/// The mark one stopped look adds: the digest of its cause, so the owner is told again where the cause changed
/// and once only while the same one stands.
fn stall_mark(said: &str) -> String {
  use sha2::{Digest, Sha256};

  format!("look:{}", &format!("{:x}", Sha256::digest(said.as_bytes()))[..12])
}

/// Each open item standing under a reason someone outside the queue must mend, told to its orderer once for that
/// kind of reason after `room_wait_seconds` under it (docs/agent-control.md, 「A waiting item whose reason someone
/// must mend is told to its orderer」); the mark let go once the item stands under no such reason. A seat at work, a
/// seat at rest, an engine full of runs and an item behind others in the order are not told: the seat asks by itself
/// once it is free. `since` holds since when each subject's reason holds, as the kept reasons answer it.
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
  let wanting: Vec<(&Open, Why)> = standing
    .open
    .iter()
    .map(|item| (item, why_waiting(standing, item, &idle)))
    .filter(|(_, why)| why.must_be_mended())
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
    let agents = agency_server::role_agents::roads_held(role, &standing.agents);

    tell_no_candidate(db, vars, item.id, &item.as_item(), role, model, &agents, "").await?;
  }

  Ok(())
}

/// An item no launch takes for its model told to its orderer, once for that role and model (docs/agent-control.md,
/// 「An item's change is told to its orderer」): the role and the model told are kept by the item, so the same pair
/// is not told again and another one is. `item` carries its title and what its orderer is found by; `untaken` the
/// agents of the role on the model its launch may not take, a line each with why, empty where none runs it.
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
  untaken: &str,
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

  let notice = job_notices::no_candidate(id, role, model, agents, untaken, &orderer);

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
