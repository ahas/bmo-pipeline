use super::ask::Ask;
use super::held_text::waits_said;
use super::{
  CODE_AGENTS_ASKING, CODE_ANSWER, CODE_CHECKOUT, CODE_COULD_START, CODE_FAILED, CODE_KEPT, CODE_LAUNCH,
  CODE_LIMIT, CODE_NO_SEAT, CODE_SAME_FILES, CODE_WAIT, PENDING,
};
use crate::queue::stage_waits::{self, StageWait};
use crate::watches::queue_idle::{Open, Standing, open_of, serves};
use agency_server::role_agents::RoleAgent;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Whether a seat may ask about an item: the seat may ask at all, and the account whose open item it would be
/// offered for has it. What holds a launch holds it item by item (`top_item`).
pub fn may_ask(standing: &Standing, agent: &RoleAgent) -> bool {
  seat_ready(standing, agent) && standing.offers(agent)
}

/// Whether the seat may ask for anything at all, a stage of a running job included: it can work now, on a road
/// naming a provider and a model, of a place, and not held off. The machine's room holds no stage
/// (docs/agent-control.md, 「A seat asks where all of these hold」).
pub(super) fn seat_ready(standing: &Standing, agent: &RoleAgent) -> bool {
  standing.takes_work(agent)
    && agent.provider.is_some()
    && agent.model.is_some()
    && agent.place.is_some()
    && !standing.held_off.iter().any(|seat| seat == &agent.name)
}

/// What holds an item from being asked about now, where it is held at all: another seat's open ask, a `start`
/// answer kept for the machine's room or a free checkout, or the `wait` answer its orderer or the supervisor gave
/// it. One answer spares the same question from every seat.
pub fn held_by(standing: &Standing, item: &Open, ask: Option<&Ask>) -> Option<(&'static str, String)> {
  if let Some(ask) = ask {
    return match ask.state.as_str() {
      "open" => Some((
        CODE_ANSWER,
        format!("the seat {} asks for it, waiting on the supervisor's answer", ask.agent),
      )),
      PENDING => Some(kept_held(standing, item, ask)),
      "refused" => Some((
        CODE_LAUNCH,
        format!(
          "the seat {} asked for it and the answer could not be taken: {}",
          ask.agent,
          ask.why.as_deref().unwrap_or_default()
        ),
      )),
      // An ask carried out, answered `wait` or taken back holds nothing of itself.
      _ => None,
    };
  }

  if let Some(words) = standing.same_files.get(&item.id).filter(|_| !item.start_now) {
    return Some((CODE_SAME_FILES, words.clone()));
  }

  let why = item.waiting_why.as_deref()?;
  let waits = item.waiting_for.clone();

  Some((
    CODE_WAIT,
    match waits.is_empty() {
      true => why.to_owned(),
      false => format!("{why}; waits for {}", waits_said(&waits)),
    },
  ))
}

/// What is said of an answer `start` that stands kept: which block holds it, with the machine's own figure where
/// it is the machine's room (docs/agent-control.md, 「A kept answer is carried out when the block has passed」).
fn kept_held(standing: &Standing, item: &Open, ask: &Ask) -> (&'static str, String) {
  let seat = format!("the seat {} holds the supervisor's answer `start`", ask.agent);

  if let Some(held) = standing.room.held(item.start_now) {
    return (held.code, format!("{seat}; {}", held.said()));
  }

  if let Some(words) = standing.same_files.get(&item.id).filter(|_| !item.start_now) {
    return (CODE_SAME_FILES, format!("{seat}; {words}"));
  }

  if !standing.free_for(item.assignee.as_deref()) {
    let repository = item.assignee.as_deref().unwrap_or("its repository");

    return (CODE_CHECKOUT, format!("{seat}; every checkout {repository} names is at work"));
  }

  (CODE_KEPT, format!("{seat}; its launch is being carried out"))
}

/// The item as it stands at the moment an ask is put for it, read again from the job service, `was` how this
/// look had it. None where it no longer stands open to be taken, has left the place this look read it in, or has
/// been set to wait since — in which case nothing is asked about it.
pub(super) fn stands_to_ask(fresh: &Value, was: &Open) -> Option<Open> {
  if fresh["state"] != "open" || fresh["queueName"] != was.queue {
    return None;
  }

  let read = open_of(fresh, was.paused)?;

  read.waiting_why.is_none().then_some(read)
}

/// The item `agent` would ask about now: the top of what its place serves, in the queue's order, that it could take
/// and that nothing holds, a launch of it held by nothing either (docs/agent-control.md, 「A free seat asks for the
/// top item of its place」).
pub fn top_item<'a>(
  standing: &Standing,
  agent: &RoleAgent,
  items: &'a [Open],
  held: &BTreeMap<i64, Ask>,
) -> Option<&'a Open> {
  let mut askable: Vec<&Open> = items
    .iter()
    .filter(|item| serves(agent, item) && standing.could_take(agent, item))
    .collect();

  askable.sort_by_key(|item| item.ordered());
  askable.into_iter().find(|item| {
    standing.room.held(item.start_now).is_none() && held_by(standing, item, held.get(&item.id)).is_none()
  })
}

/// Whether `agent` may take the stage waiting under `wait`: of its place and role, on the model the stage names
/// where it names one, a seat the wait's account may take, and standing on the node the job's checkout stands on
/// where the agent names a home (docs/agent-control.md, 「A free seat asks for the top item of its place」).
pub fn serves_stage(agent: &RoleAgent, wait: &StageWait) -> bool {
  agent.place.as_deref() == Some(wait.place.as_str())
    && agent.role == wait.role
    && wait.model.as_deref().is_none_or(|model| agent.runs(model))
    && agency_server::role_agents::Launcher {
      account: wait.account,
      run_place: None,
    }
    .may_seat(agent)
    && agent.stands_on(wait.node.as_deref())
}

/// What holds a stage wait that has no question and no `wait` answer, the first that holds of the list in
/// docs/api.md, 「assignments and jobs」. `asks` are the asks standing, `promised` the seats promised to live jobs
/// and `unasked` whether this look could not put the stage's ask.
pub fn stage_held(
  standing: &Standing,
  wait: &StageWait,
  asks: &[Ask],
  promised: &BTreeSet<String>,
  unasked: bool,
  now: i64,
) -> &'static str {
  let again = QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);
  let open = || asks.iter().filter(|ask| ask.state == "open");

  if wait.files.is_some() {
    return CODE_SAME_FILES;
  }

  if wait.refused_at.is_some_and(|refused| now - refused < again) {
    return CODE_LAUNCH;
  }

  if unasked {
    return CODE_FAILED;
  }

  if open().any(|ask| ask.item == wait.item) {
    return CODE_ANSWER;
  }

  let able: Vec<&RoleAgent> = standing
    .agents
    .iter()
    .filter(|agent| agent.enabled && serves_stage(agent, wait))
    .collect();

  if able.is_empty() {
    return CODE_NO_SEAT;
  }

  let ready: Vec<&RoleAgent> = able
    .iter()
    .copied()
    .filter(|agent| seat_ready(standing, agent) && !promised.contains(&agent.name))
    .collect();

  if ready.iter().any(|agent| !open().any(|ask| ask.agent == agent.name)) {
    return CODE_COULD_START;
  }

  if !ready.is_empty() {
    return CODE_AGENTS_ASKING;
  }

  if able.iter().all(|agent| standing.limited.contains(&agent.name)) {
    return CODE_LIMIT;
  }

  if able.iter().all(|agent| !agent.rest && standing.peak.contains_key(&agent.name)) {
    return "agents_peak_resting";
  }

  if able.iter().all(|agent| standing.rests(agent)) {
    return "agents_resting";
  }

  let unusable = able.iter().any(|agent| {
    !standing.carrying.contains(&agent.name)
      && !standing.rests(agent)
      && (standing.unusable.contains_key(&agent.name) || agent.provider.is_none() || agent.model.is_none())
  });

  if unusable { "agents_unusable" } else { "agents_busy" }
}

/// The stage wait at its job and key changed as `change` does, where it still stands.
pub(super) async fn stage_wait_set(
  db: &DatabaseConnection,
  job: i64,
  key: &str,
  change: impl FnOnce(&mut StageWait),
) -> Result<(), String> {
  let Some(mut current) = stage_waits::read(db, job, key).await? else { return Ok(()) };

  change(&mut current);
  stage_waits::write(db, &current).await
}

/// The item as a launch hands it over: its title, what its work is to reach, its labels with its `agent` label set to the seat the answer named so the run goes out on that one alone,
/// its scope and its repository — read from the job service itself, so a job the queue took starts on the same
/// thing a job handed over by hand starts on. Of what the item says of itself only the goal goes: the words it was
/// asked in, what stands around its work, its notes and the rewrites a further instruction left behind reach no
/// work (docs/api.md, 「assignments and jobs」).
pub fn job_item(item: &Value, seat: &str) -> Value {
  let mut labels: BTreeMap<String, String> = item["labels"]
    .as_object()
    .into_iter()
    .flat_map(|held| held.iter())
    .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_owned())))
    .collect();

  labels.insert("agent".to_owned(), seat.to_owned());
  labels.remove("model");

  json!({
    "title": item["title"].as_str().unwrap_or_default(),
    "goal": agency_server::item_words::goal(item),
    "labels": labels,
    "scope": item["scope"],
    "roomId": item["roomId"],
    "assigneeName": item["assigneeName"],
  })
}
