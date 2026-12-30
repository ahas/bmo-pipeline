//! The queue's minute pass (docs/agent-control.md, 「An item's change is told to its orderer」, 「The queue's
//! standing, and why each item waits」): what a free seat asks for itself is another pass
//! (「A free seat asks for the top item of its place」); this one owes each item's orderer what calls for its judgement
//! (「An item's change is told to its orderer」), each in agency's outbox and each once: an open item its paused
//! queue holds, one whose assignee no checkout is of, one whose `agent` or `role` label no launch takes, one whose
//! model no agent of its role runs, a draft awaiting approval, and a held item every item it waits on has ended;
//! and it reads the job service's events for the rest. An item whose notices are switched off is told of by none
//! of these (「An item's notices switched off」).

mod belongs;
mod drafts;
mod readiness;
mod standing;
mod tell;

pub use belongs::Belongs;
pub use drafts::{Draft, approval_instruction, draft_of, drafts_due};
pub use readiness::{
  Resting, idle_agents, notices_off, reasons, resting_words, roads_of_queue, serves, unlaunchable,
  why_waiting, without_candidate,
};
pub use standing::{
  Open, Standing, account_of, for_accounts, held, merged_awaiting_deploy, open_items, open_of,
};
pub use tell::{
  agent_told_let_go, no_candidate_told_let_go, tell_agent_refused, tell_no_candidate, tell_role_unknown,
  tell_room_waits, tell_stopped_look, tell_take_failures, tell_unused,
};

use agency_server::peers::gate::Gate;
use agency_server::queue::orderer::JobService;
use drafts::{held_items, tell_drafts};
use sea_orm::DatabaseConnection;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tell::tell_stuck;

pub use agency_server::queue::orderer::{parent_of, room_of};

/// The settings rows, one an item by its number, of the `role` label the orderer was told names no role.
pub const ROLE_TOLD_PREFIX: &str = "queue_role_told:";
/// The settings rows, one an item by its number, of when the orderer was told the item waits on its paused
/// queue.
pub const PAUSED_TOLD_PREFIX: &str = "queue_paused_told:";
/// The settings rows, one an item by its number, of when the orderer was told the item names no checkout.
pub const UNLAUNCHABLE_TOLD_PREFIX: &str = "queue_unlaunchable_told:";
/// The settings rows, one an item by its number, of the `agent` label whose refused launch the orderer was
/// told of.
pub const AGENT_TOLD_PREFIX: &str = "queue_agent_told:";
/// The settings rows, one an item by its number, of the role and the model the orderer was told no agent runs.
pub const NO_CANDIDATE_TOLD_PREFIX: &str = "queue_no_candidate_told:";
/// The settings rows, one an item by its number, of when the orderer was told the draft awaits approval.
pub const DRAFT_TOLD_PREFIX: &str = "queue_draft_told:";

/// The settings rows, one a pair as `<item>:<receiver>:<role>:<model>`, of when the item was first seen keeping
/// free agents of that receiver, role and model from work.
pub const UNUSED_SEEN_PREFIX: &str = "queue_agent_unused:";
/// The settings rows, keyed as those of `UNUSED_SEEN_PREFIX`, of when the receiver was told of the pair, each kept
/// while its item waits.
pub const UNUSED_TOLD_PREFIX: &str = "queue_agent_unused_told:";
/// The key each receiver's notice of its agents kept from work is owed under, followed by `:<receiver>`.
pub const UNUSED_OWED: &str = "agents-unused";
/// The key each receiver's notice of the items a take cannot work is owed under, followed by `:<receiver>`.
pub const TAKE_FAILED_OWED: &str = "queue-take-failed";
/// The key the platform owner's notice of a take whose look stands stopped is owed under.
pub const TAKE_STOPPED_OWED: &str = "queue-take-failed:look";
/// The settings rows, one an item by its number, of the kind of reason its orderer was last told of under.
pub const ROOM_TOLD_PREFIX: &str = "queue_room_told:";

/// The label an item carries why its orderer lets it wait (the job service's `todo_wait`).
pub const WAITING_WHY_LABEL: &str = "waiting-why";

/// The queue's look: the standing read, its reasons kept, the ordered take run, and every notice the queue owes
/// told. A deployment naming no job service looks at nothing.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  gate: &Arc<dyn Gate>,
  data: &std::path::Path,
  nodes: &dyn agency_server::peers::machines::Machines,
  front: &Arc<agency_server::control::Front>,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else { return Ok(()) };

  if let Err(why) = agency_server::label_values::publish(db, &service).await {
    eprintln!("queue: the label values were not published: {why}");
  }

  let now = agency_server::now_ms();

  let open = match open_items(&service, db, &front.ground().roots.home).await {
    Ok(open) => open,
    Err(why) => return not_looked(db, vars, front, &why, now).await,
  };
  let line = crate::test_line::read(front.ground().vars(), &front.ground().roots.home).await;
  let mut standing = match held(db, nodes, open, line).await {
    Ok(standing) => standing,
    Err(why) => return not_looked(db, vars, front, &why.detail, now).await,
  };
  // A free agent the system knows cannot be used now is no idle agent (docs/agent-control.md, 「An agent that
  // cannot be used now」).
  let reading =
    agency_server::watches::availability::read(db, data, &standing.agents, &standing.carrying).await;

  standing.judged_by(&reading);

  standing.asks = crate::queue::take::holding(db, now).await.unwrap_or_else(|why| {
    eprintln!("queue: the standing asks were not read: {}", why.detail);
    BTreeMap::new()
  });
  // What the take's own look could not work, kept since then: each such item says that on its row, and none of
  // the queue's other reasons is worth reading over it (docs/agent-control.md, 「A take that cannot work an item
  // says so」).
  standing.failed = crate::queue::take::failures(db).await.unwrap_or_else(|why| {
    eprintln!("queue: what the take could not work was not read: {why}");
    BTreeMap::new()
  });

  standing.held = held_items(&service).await.unwrap_or_else(|why| {
    eprintln!("queue: the held items were not read: {why}");
    Vec::new()
  });

  let since = match agency_server::queue::reasons::keep(db, &reasons(&standing), now).await {
    Ok(since) => since,
    Err(why) => {
      eprintln!("queue: the queue's reasons were not kept: {}", why.detail);
      BTreeMap::new()
    }
  };

  // Whether the look ran is noted where it can be read back: a look that has stood stopped is told to the owner
  // in a notice of its own, and let go by the next look that runs.
  let looked = crate::queue::take::pass(db, vars, front, &standing, now).await;

  front.take_stall().noted(&looked, now);

  if let Err(why) = looked {
    eprintln!("queue: the ordered take did not run: {why}");
  }

  standing.stalled = front.take_stall().told(now);

  let accounts = agency_server::apps::service(front.ground());

  if let Err(why) = tell_unused(db, vars, &accounts, &standing, now).await {
    eprintln!("queue: the agents kept from work were not told: {why}");
  }

  if let Err(why) = tell_take_failures(db, vars, &accounts, &standing).await {
    eprintln!("queue: what the take could not work was not told: {why}");
  }

  if let Err(why) = tell_stopped_look(db, vars, &standing).await {
    eprintln!("queue: a stopped look was not told: {why}");
  }

  if let Err(why) = tell_room_waits(db, vars, &standing, &since, now).await {
    eprintln!("queue: an item waiting for room was not told: {why}");
  }

  if let Err(why) =
    agency_server::watches::availability::tell_changes(db, vars, &reading, &standing.agents).await
  {
    eprintln!("queue: a registration's or a node's change was not told: {why}");
  }

  if let Err(why) = tell_stuck(db, vars, &standing, now).await {
    eprintln!("queue: an item that cannot go was not told: {why}");
  }

  if let Err(why) = tell_drafts(db, vars).await {
    eprintln!("queue: a draft awaiting approval was not told: {why}");
  }

  if let Err(why) = crate::job_notices::long_starts(db, vars).await {
    eprintln!("queue: a job that stays starting was not told: {why}");
  }

  if let Err(why) = crate::job_notices::long_waits(db, vars).await {
    eprintln!("queue: a job that waits long was not told again: {why}");
  }

  if let Err(why) = crate::job_notices::long_reviews(db, vars).await {
    eprintln!("queue: a job under review that waits long was not told again: {why}");
  }

  if let Err(why) = crate::watches::job_events::pass(db, vars, gate, front).await {
    eprintln!("queue: the job service's events were not told: {why}");
  }

  // Words kept for a running job while its send could not take them are offered to that send again.
  crate::job_words::offer_kept(db, gate).await;

  Ok(())
}

/// The minute pass where the queue could not be read at all: the stopped look is noted and told, and the pass
/// stops there. An empty reading is nobody's standing: telling one would take back the notices that still hold and
/// say the queue is clear when nothing was read. So only this look's own sentence is told
/// (docs/agent-control.md, 「A take that cannot work an item says so」).
async fn not_looked(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<agency_server::control::Front>,
  why: &str,
  now: i64,
) -> Result<(), String> {
  let said = why.to_owned();

  front.take_stall().noted(&Err(said.clone()), now);
  eprintln!("queue: the ordered take did not run: {said}");

  let stalled = Standing {
    stalled: front.take_stall().told(now),
    ..Standing::default()
  };

  tell_stopped_look(db, vars, &stalled).await
}

/// What cannot go told at once, as the owner adds, changes, switches or removes an agent or a role
/// (docs/agent-control.md, 「A label agency does not hold is refused as it is set」): the label values published
/// and the open items read and told as the minute pass tells them. A deployment naming no job service tells
/// nothing.
pub async fn agents_changed(
  db: &DatabaseConnection,
  nodes: &dyn agency_server::peers::machines::Machines,
  vars: &BTreeMap<String, String>,
  home: &Path,
) {
  let Some(service) = JobService::of(vars) else { return };

  if let Err(why) = agency_server::label_values::publish(db, &service).await {
    eprintln!("queue: the label values were not published: {why}");
  }

  let standing = match open_items(&service, db, home).await {
    // Only the items no launch takes are told here, which the test line has no say in.
    Ok(open) => held(db, nodes, open, None).await.map_err(|why| why.detail),
    Err(why) => Err(why),
  };

  match standing {
    Ok(standing) => {
      if let Err(why) = tell_stuck(db, vars, &standing, agency_server::now_ms()).await {
        eprintln!("queue: an item no launch takes after an agent's change was not told: {why}");
      }
    }
    Err(why) => eprintln!("queue: the queue was not read after an agent's change: {why}"),
  }
}
