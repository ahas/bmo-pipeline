use super::belongs::Belongs;
use super::standing::{Open, Standing};
use agency_server::role_agents::RoleAgent;
use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use serde_json::Value;

/// Whether `agent` stands where the queue offers it `item`: in the item's own queue (docs/agent-control.md, 「A
/// free seat asks for the top item of its place」).
pub fn serves(agent: &RoleAgent, item: &Open) -> bool {
  agent.place.as_deref() == Some(item.queue.as_str())
}

/// The roads of the agents of `role` a launch for `account` may take in `queue`, a line each.
pub fn roads_of_queue(role: &str, queue: &str, account: Option<i64>, agents: &[RoleAgent]) -> String {
  let launcher = agency_server::role_agents::Launcher {
    account,
    run_place: None,
  };
  let seats: Vec<RoleAgent> = agents
    .iter()
    .filter(|agent| {
      account.is_some() && agent.role == role && agent.counted_place() == queue && launcher.may_seat(agent)
    })
    .cloned()
    .collect();

  if seats.is_empty() {
    return format!("(no {role} agent of its queue is one its launch may take)");
  }

  agency_server::role_agents::roads_held(role, &seats)
}

/// A job a free agent holds that rests: its number, the item it works, and which part of
/// resting holds it, by the code `resting` gives it. The standing tells the oldest such job of a
/// seat, which is the one its rest outlives the others of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resting {
  pub job: i64,
  pub item: i64,
  pub holding: &'static str,
}

// What the resting reading reads of a job, as the standing's line says it: the words the policy holds for each
// of its codes.
pub fn resting_words(holding: &str) -> &'static str {
  let why = &JOB_NOTICES.reasons.why;

  match holding {
    agency_server::run_waits::HOLDING_WORK => &why.resting_work,
    agency_server::run_waits::HOLDING_COMMAND => &why.resting_command,
    _ => &why.resting_marked,
  }
}

/// An idle agent and the open items it could take, in the queue's order.
#[derive(Clone, Debug, PartialEq)]
pub struct Idle<'a> {
  pub agent: &'a RoleAgent,
  pub items: Vec<&'a Open>,
}

/// Every idle agent: free, and able to take one open item at least, by role and then by name — what the
/// standing says of it, which is read for its reason line and for no notice of its own
/// (docs/agent-control.md, 「The queue's standing, and why each item waits」).
pub fn idle_agents(standing: &Standing) -> Vec<Idle<'_>> {
  standing
    .agents
    .iter()
    .filter(|agent| standing.free_agent(agent))
    .filter_map(|agent| {
      let mut items: Vec<&Open> =
        standing.open.iter().filter(|item| standing.could_take(agent, item)).collect();

      items.sort_by_key(|item| item.ordered());
      (!items.is_empty()).then_some(Idle { agent, items })
    })
    .collect()
}

/// Every free agent that could take no open item while items of its place and role wait that it cannot take, by
/// role and then by name, each with those items of its own receiver in the queue's order, the paused ones after
/// them.
pub fn kept_from_work(standing: &Standing) -> Vec<Idle<'_>> {
  let waiting = not_let_wait(standing);

  standing
    .agents
    .iter()
    .filter(|agent| standing.free_agent(agent))
    .filter(|agent| !standing.open.iter().any(|item| standing.could_take(agent, item)))
    .filter_map(|agent| {
      let items: Vec<&Open> = waiting
        .iter()
        .copied()
        .filter(|item| {
          serves(agent, item)
            && Belongs::of_item(item) == Belongs::of_agent(agent)
            && item.role() == agent.role
            && (item.account.is_none() || Standing::launches(item, agent))
        })
        .collect();

      (!items.is_empty()).then_some(Idle { agent, items })
    })
    .collect()
}

/// The waiting items their orderer did not let wait, in the queue's order, the paused ones after them.
pub fn not_let_wait(standing: &Standing) -> Vec<&Open> {
  let idle: Vec<&RoleAgent> = standing.agents.iter().filter(|agent| standing.free_agent(agent)).collect();

  waiting_in_order(standing)
    .into_iter()
    .filter(|item| !why_waiting(standing, item, &idle).lets_wait())
    .collect()
}

/// The open items naming a model, and no agent, that no agent of their role switched on runs, so no launch
/// takes them (docs/repositories.md, 「An agent an item names」).
pub fn without_candidate(standing: &Standing) -> Vec<&Open> {
  standing
    .open
    .iter()
    .chain(&standing.paused)
    .filter(|item| {
      item
        .asked_model()
        .is_some_and(|model| standing.candidates(item, model).next().is_none())
    })
    .collect()
}

/// The open items whose assignee is no checkout agency holds, so no launch will ever take them.
pub fn unlaunchable(standing: &Standing) -> Vec<&Open> {
  standing
    .open
    .iter()
    .filter(|item| item.assignee.as_ref().is_some_and(|worker| !standing.knows(worker)))
    .collect()
}

/// Why an open item's `agent` label takes no launch now, where it does not: an agent the agency does not register,
/// or one switched off. An agent that names no road is left to the launch, which takes it on the road of the
/// supervisor that ordered the job where that supervisor names one (docs/repositories.md, 「An agent an item
/// names」).
pub fn agent_refusal(standing: &Standing, item: &Open) -> Option<String> {
  let label = item.agent.as_deref()?;

  match standing.agents.iter().find(|agent| agent.name == label) {
    None => Some(format!(
      "the agency registers no agent {label}. The agents it may name:\n{}",
      roads_of_queue(item.role(), &item.queue, item.account, &standing.agents)
    )),
    Some(agent) if !agent.enabled => Some(format!("the agent {label} is switched off")),
    Some(_) => None,
  }
}

/// The open items whose `role` label names no role the store holds.
pub fn role_unknown(standing: &Standing) -> Vec<&Open> {
  standing
    .open
    .iter()
    .chain(&standing.paused)
    .filter(|item| item.role.as_ref().is_some_and(|role| !standing.roles.contains(role)))
    .collect()
}

/// Whether an item's notices are switched off (docs/agent-control.md, 「An item's notices switched off」): the job
/// service answers its switch-off, with its reason, as `noticesOff`.
pub fn notices_off(item: &Value) -> bool {
  item["noticesOff"].is_object()
}

// The waiting items in the queue's order, the paused ones after them.
fn waiting_in_order(standing: &Standing) -> Vec<&Open> {
  let mut waiting: Vec<&Open> = standing.open.iter().collect();

  waiting.sort_by_key(|item| item.ordered());

  let mut paused: Vec<&Open> = standing.paused.iter().collect();

  paused.sort_by_key(|item| item.ordered());
  waiting.extend(paused);
  waiting
}

/// Why a waiting item does not start: the kind of reason, whose it is, and the reason as the standing says it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Why {
  pub kind: &'static str,
  /// `orderer` for its orderer's own reason, `system` for every other.
  pub source: &'static str,
  pub text: String,
}

impl Why {
  fn system(kind: &'static str, text: String) -> Self {
    Self {
      kind,
      source: "system",
      text,
    }
  }

  /// Whether the reason is the orderer's own word on the item — its `waiting-why` label, said with `todo_wait` or
  /// by answering a seat's ask `wait`. The standing counts such an item in one line and gives it no line of its own.
  pub fn lets_wait(&self) -> bool {
    self.source == "orderer"
  }

  /// Whether the reason is one somebody outside the queue must mend and no other notice has told of: no checkout
  /// it may go to can come, or every seat that could take it cannot be used now. Everything else the standing
  /// gives, a seat at work, a seat at rest, an engine serving all of its runs, the machine's room, an item
  /// standing behind others in the order, passes by itself: the seat asks again when it is free, in the queue's
  /// order, and none of it asks anything of a supervisor. An item no seat takes at all, for none of its role
  /// stands in its place, or none runs the model it asks for, or its role is none agency holds, is told of by the
  /// notice that names that label (`docs/agent-control.md`, 「A label agency does not hold is refused as it is
  /// set」), so it is not told twice from here.
  pub fn must_be_mended(&self) -> bool {
    matches!(self.kind, "no_checkout" | "agents_unusable")
  }
}

/// Why one waiting item does not start, the first that holds in the order a launch meets them; an item an idle
/// agent could take now says which.
pub fn why_waiting(standing: &Standing, item: &Open, idle: &[&RoleAgent]) -> Why {
  let why = &JOB_NOTICES.reasons.why;
  let assignee = item.assignee.clone().unwrap_or_else(|| JOB_NOTICES.any_worker.clone());

  // A look that could not work this item says so before anything else does: the queue's own road for the item is
  // broken, and no other reason on its line is worth reading until that is mended
  // (docs/agent-control.md, 「A take that cannot work an item says so」).
  if let Some(said) = standing.failed.get(&item.id) {
    return Why::system(crate::queue::take::CODE_FAILED, said.clone());
  }

  // What the take holds the item for: the seat's open ask, the answer that could not be carried out, or the
  // `wait` answer its orderer or the supervisor gave it. The wait's own sentence is worded as the catalogue words
  // an orderer's wait; the other two say themselves.
  if let Some((code, said)) = crate::queue::take::held_by(standing, item, standing.asks.get(&item.id)) {
    return match code {
      crate::queue::take::CODE_WAIT => Why {
        kind: code,
        source: "orderer",
        text: fill_marks(&why.let_wait, &[("why", &said)]),
      },
      _ => Why::system(code, said),
    };
  }

  if item.paused {
    return Why::system("paused", fill_marks(&why.paused, &[("queue", &item.queue)]));
  }

  if item.assignee.as_ref().is_some_and(|worker| !standing.knows(worker)) {
    return Why::system("unlaunchable", fill_marks(&why.unlaunchable, &[("assignee", &assignee)]));
  }

  if item.agent.is_none() && !standing.roles.iter().any(|role| role == item.role()) {
    return Why::system("role_unknown", fill_marks(&why.role_unknown, &[("role", item.role())]));
  }

  if let Some(refused) = agent_refusal(standing, item) {
    return Why::system("agent_refused", fill_marks(&why.agent_refused, &[("why", &refused)]));
  }

  if let Some(model) = item.asked_model()
    && item.agent.is_none()
    && standing.candidates(item, model).next().is_none()
  {
    return Why::system(
      crate::queue::take::CODE_NO_SEAT,
      fill_marks(&why.no_candidate, &[("role", item.role()), ("model", model)]),
    );
  }

  // The machine has no room for a launch, so nothing is asked for and nothing carried out until it has. A screen
  // has fixed words of its own for this code; the figure each reason names stands in the sentence (docs/
  // agent-control.md, 「A launch waits for room」).
  if !standing.machine_held.is_empty() {
    return Why::system(
      crate::queue::take::CODE_ROOM,
      format!("the machine has no room for a launch: {}", standing.machine_held.join("; ")),
    );
  }

  if !standing.free_for(item.assignee.as_deref()) {
    return Why::system("no_checkout", fill_marks(&why.no_checkout, &[("assignee", &assignee)]));
  }

  let ready: Vec<&str> = idle
    .iter()
    .filter(|agent| standing.could_take(agent, item))
    .map(|agent| agent.name.as_str())
    .collect();

  if !ready.is_empty() {
    return Why::system("could_start", fill_marks(&why.could_start, &[("agents", &ready.join(", "))]));
  }

  let able: Vec<&RoleAgent> = standing
    .agents
    .iter()
    .filter(|agent| agent.enabled)
    .filter(|agent| match &item.agent {
      Some(name) => &agent.name == name,
      None => {
        serves(agent, item)
          && Standing::launches(item, agent)
          && agent.role == item.role()
          && item.model.as_deref().is_none_or(|model| agent.runs(model))
      }
    })
    .collect();
  if item.agent.is_none() && able.is_empty() {
    return Why::system(
      crate::queue::take::CODE_NO_SEAT,
      fill_marks(&why.no_seat, &[("queue", &item.queue), ("role", item.role())]),
    );
  }

  // A seat at rest asks for nothing of its own, so it is none of the seats this item waits on for a run to end or a
  // road to open: those reasons name only the seats that could still ask. An engine serving all of its runs at once
  // is read over every seat that could take it, resting or not, since it is the shared cause a screen has fixed
  // words for (docs/agent-control.md, 「A seat whose engine is full asks for nothing」).
  let asking: Vec<&RoleAgent> = able.iter().copied().filter(|agent| !standing.rests(agent)).collect();
  let unusable: Vec<String> = asking
    .iter()
    .filter(|agent| standing.free_now(agent))
    .filter_map(|agent| {
      let said = standing.unusable.get(&agent.name)?;

      Some(fill_marks(&why.unusable_named, &[("agent", &agent.name), ("why", said)]))
    })
    .collect();

  if !unusable.is_empty() {
    return Why::system(
      "agents_unusable",
      fill_marks(&why.agents_unusable, &[("agents", &unusable.join("; "))]),
    );
  }

  let filled: Vec<&str> = able
    .iter()
    .filter(|agent| standing.limited.contains(&agent.name))
    .map(|agent| agent.name.as_str())
    .collect();

  if !filled.is_empty() && filled.len() == able.len() {
    return Why::system(
      crate::queue::take::CODE_LIMIT,
      format!("the seats {} each serve all of their runs at once", filled.join(", ")),
    );
  }

  // Every seat that could take it rests for its peak hours, which end by themselves (docs/peak-hours.md).
  let peaking = |agent: &&RoleAgent| !agent.rest && standing.peak.contains_key(&agent.name);

  if !able.is_empty() && able.iter().all(peaking) {
    let names: Vec<&str> = able.iter().map(|agent| agent.name.as_str()).collect();

    return Why::system(
      "agents_peak_resting",
      fill_marks(&why.agents_peak_resting, &[("agents", &names.join(", "))]),
    );
  }

  // Every seat that could take it rests: the item waits on the owner's switch, which moves by a hand and not by
  // room appearing (docs/role-agents.md, 「A seat at rest」).
  if !able.is_empty() && asking.is_empty() {
    let resting: Vec<&str> = able.iter().map(|agent| agent.name.as_str()).collect();

    return Why::system(
      "agents_resting",
      fill_marks(&why.agents_resting, &[("agents", &resting.join(", "))]),
    );
  }

  let names: Vec<&str> = asking.iter().map(|agent| agent.name.as_str()).collect();

  Why::system("agents_busy", fill_marks(&why.agents_busy, &[("agents", &names.join(", "))]))
}

// The moment a peak rest ends, as the time of day it is said in.
fn time_of_day(at: i64) -> String {
  chrono::DateTime::from_timestamp(at, 0)
    .map(|moment| moment.with_timezone(&chrono::Local).format("%H:%M").to_string())
    .unwrap_or_default()
}

/// Every reason the standing holds, as the store's `queue_reasons` keeps it (docs/agent-control.md, 「The
/// queue's standing, and why each item waits」): each waiting item's, each idle agent's, each free agent's
/// that cannot be used now, each free agent's that rests and each free agent's that could take no open
/// item.
pub fn reasons(standing: &Standing) -> Vec<agency_server::queue::reasons::Reason> {
  use agency_server::queue::reasons::Reason;

  let idle_now: Vec<Idle<'_>> = idle_agents(standing);
  let idle: Vec<&RoleAgent> = standing.agents.iter().filter(|agent| standing.free_agent(agent)).collect();
  let mut held: Vec<Reason> = waiting_in_order(standing)
    .into_iter()
    .map(|item| {
      let why = why_waiting(standing, item, &idle);

      Reason {
        subject: format!("item:{}", item.id),
        kind: "item".to_owned(),
        code: why.kind.to_owned(),
        reason: why.text,
        source: why.source.to_owned(),
      }
    })
    .collect();

  for agent in standing.agents.iter().filter(|agent| standing.free_now(agent)) {
    // An engine serving all of its runs at once is the reason a row gives first, wherever the seat's switch
    // stands, since it is the one a screen names by its fixed words. Beyond it, a seat at rest says it rests:
    // it is neither idle nor unable to be used, only held from asking by its own switch
    // (docs/role-agents.md, 「A seat at rest」).
    let (kind, code, reason) = if standing.limited.contains(agent.name.as_str()) {
      (
        "agent",
        crate::queue::take::CODE_LIMIT,
        standing.unusable.get(&agent.name).cloned().unwrap_or_default(),
      )
    } else if agent.rest {
      ("agent", "at-rest", JOB_NOTICES.reasons.why.at_rest.clone())
    } else if let Some(&until) = standing.peak.get(&agent.name) {
      let until = fill_marks(&JOB_NOTICES.reasons.why.peak_rest, &[("until", &time_of_day(until))]);

      ("agent", "peak-rest", until)
    } else if let Some(why) = standing.unusable.get(&agent.name) {
      ("agent", "unusable", why.clone())
    } else if let Some(one) = standing.resting.get(&agent.name) {
      // A seat whose own job rests keeps a row of its own before any idle reading: it
      // could take an item, and it is no agent with nothing going on.
      (
        "agent",
        "job-resting",
        fill_marks(
          &JOB_NOTICES.reasons.why.job_resting,
          &[
            ("job", &one.job.to_string()),
            ("item", &one.item.to_string()),
            ("wait", resting_words(one.holding)),
          ],
        ),
      )
    } else if let Some(one) = idle_now.iter().find(|one| one.agent.name == agent.name) {
      let lines: Vec<String> = one.items.iter().map(|item| format!("Job#{}", item.id)).collect();

      (
        "idle",
        "idle-for",
        fill_marks(&JOB_NOTICES.reasons.why.idle_for, &[("items", &lines.join(", "))]),
      )
    } else {
      ("agent", "nothing-to-take", JOB_NOTICES.reasons.why.nothing_to_take.clone())
    };

    held.push(Reason {
      subject: format!("agent:{}", agent.name),
      kind: kind.to_owned(),
      code: code.to_owned(),
      reason,
      source: "system".to_owned(),
    });
  }

  held
}
