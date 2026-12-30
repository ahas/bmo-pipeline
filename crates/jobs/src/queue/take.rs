//! The ordered take (docs/agent-control.md, 「A free seat asks for the top item of its place」): a free seat of a
//! place asks its supervisor for the top item of that place it could take, and takes it only on the answer
//! `start`. The queue's order — `priority` from lowest, then `position` from lowest, then the number — is the
//! order the seats ask in, so the top of the queue is worked first without anybody launching it by hand. One seat
//! holds one ask and one item stands one ask, so an item is asked about once however many seats could take it.
//!
//! The ask is a question of the job service, put in the seat's name and answered by the supervisor alone; it
//! never passes to a person. Its notice stands in the orderer's room, one notice while the ask is open, replaced
//! and never added to when the supervisor is told of it again. `start` is carried out here, in the three steps a
//! launch of the item has always taken: the item's lease, its checkout, its job. `wait` leaves the item where it
//! stands in the order, with its reason and what it waits for, and asks again once that has come.
//!
//! The take works as two callers of the job service, because the service reads who the caller is on one of its
//! calls alone. The ask is a question the supervisor alone answers, which the service takes from a caller it
//! marks as supervising the work (`of_supervisor`: agency's key, with the token `BMO_JOB_CHAT_TOKEN` or its file
//! behind it); under the deployment's shared token, which names no caller, the service answers it 403
//! `not-the-addressee`. Every other call goes under agency's key with that shared token behind it, which the
//! service answers alike for them: the question's withdrawal and its `unsent` close, which move its state and name
//! no addressee; the readings of items, queues, notes and work orders; the two roads that write an item's labels;
//! and the lease, whose holder it reads only for an item a caller raises from another. The answer itself is not
//! read here — it comes on the job service's event — and
//! neither the reminder nor the refusal told back is a call on the service at all: both are notices of the
//! receiver. A deployment naming no supervisors' token cannot ask at all, so the whole look says so with what to
//! set rather than putting its ask where the service will refuse it.
//!
//! A machine with no room for a launch holds new items alone: while the room is held no seat asks about an item,
//! and a stage of a running job is still asked about. An answer `start` already given for the machine's room or a
//! checkout still at work is kept, its lease and its checkout let go, and carried out by itself once the block has
//! passed — the supervisor is not asked twice. A new `start` that comes while an answer stands kept is kept with it,
//! and the kept answers go out in the queue's order. A seat keeping such an answer still asks about stages, and the
//! answer gives way to a stage the seat takes. Any other answer that cannot be carried out is refused, said once,
//! and asked about again later.
//!
//! What may run alongside what is never settled here: the seat asks, the supervisor answers, and the judgement is
//! in the answer.

mod answers;
mod ask;
mod asks;
mod ends;
mod failures;
mod held_text;
mod launch;
mod matching;
mod stage_reasons;

pub use answers::answered;
pub use ask::{Ask, by_question, holding, open, standing_asks};
pub use asks::retold_now;
pub use ends::{Named, parts_come};
pub use failures::{answer_failed, failures};
pub use held_text::{Part, Wait, choices, kept, parts_of, waits_of, waits_said};
pub use matching::{held_by, job_item, may_ask, serves_stage, stage_held, top_item};

use crate::queue::stage_waits::{self, StageWait};
use crate::watches::queue_idle::{Open, Standing, serves};
use agency_server::control::Front;
use agency_server::outbox::Receiver;
use agency_server::queue::orderer::JobService;
use agency_server::role_agents::RoleAgent;
use answers::{Carried, carried_out, end_unanswered, still_kept_for, withdraw};
use asks::{asked, asked_stage, question_ended, tell, tell_stage};
use ends::{ends_over, stages_over};
use failures::{Failure, Step, kept_failures};
use matching::{seat_ready, stage_wait_set, stands_to_ask};
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use store::all;
use tokio::sync::Mutex;

/// The label an item carries what a `wait` answer named it waits for, beside its `waiting-why` reason.
pub const WAITING_FOR_LABEL: &str = "waiting-for";
/// The answer that lets the seat take the item.
pub const START: &str = "start";
/// The answer that leaves the item waiting.
pub const WAIT: &str = "wait";
/// The kind prefix an ask's notice is owed under, `<seat>` after it: one notice a seat's own, which its asks take
/// sends standing in.
pub const ASK_OWED: &str = "queue-ask:";
/// The kind prefix of the notice that an answer could not be taken, `<item>@<seat>` after it: it names the item the
/// answer was for, and stands apart from the seat's own ask notice, which the next ask takes up again.
pub const ASK_REFUSED_OWED: &str = "queue-ask-refused:";
/// How long the lease a take holds its item for, in milliseconds.
const LEASE_TTL_MS: i64 = 3_600_000;

/// The item waits for the supervisor's answer.
pub const CODE_ANSWER: &str = "supervisor-answer";
/// The item waits for the thing a `wait` answer named.
pub const CODE_WAIT: &str = "seat-wait";
/// The seat's engine serves all of its runs at once already (docs/agent-control.md, 「A seat whose engine is full
/// asks for nothing」).
pub const CODE_LIMIT: &str = "server-concurrency";
/// The item's queue holds no seat that could take it, by its role or by the model it names (docs/repositories.md,
/// 「An agent an item names」).
pub const CODE_NO_SEAT: &str = "no-seat-of-place";
/// An answer `start` could not be carried out, so the launch never started; the item keeps its place in the order.
pub const CODE_LAUNCH: &str = "launch-refused";
/// The machine has no room for a launch: no seat asks about an item, and a kept answer waits (docs/agent-control.md, 「A launch
/// waits for room」). A screen has fixed words of its own for this code.
pub const CODE_ROOM: &str = "machine-room-held";
/// The testbed's line, or the gap between starts beside it, holds new jobs: no seat asks about an item, and a kept
/// answer waits (docs/agent-control.md, 「A launch waits for the test line」). A screen has fixed words for this code.
pub const CODE_LINE: &str = "test-line-held";
/// An earlier job changes the same files and is not merged yet.
pub const CODE_SAME_FILES: &str = "same-files";
/// The answer `start` stands kept for a checkout of the item's repository to free.
pub const CODE_CHECKOUT: &str = "checkout-held";
/// The answer `start` stands kept and is carried out on the take's own next look.
pub const CODE_KEPT: &str = "start-kept";
/// A look at the take could not work this item at all, so the queue says nothing else about it until a look can
/// (docs/agent-control.md, 「A take that cannot work an item says so」). A screen has fixed words for this code.
pub const CODE_FAILED: &str = "take-failed";
/// A seat is ready for the item or the stage, and no look has given it one yet.
pub const CODE_COULD_START: &str = "could_start";
/// Every seat ready for a stage holds another ask open.
pub const CODE_AGENTS_ASKING: &str = "agents_asking";
/// The settings key prefix each failed item's record is kept under, by its number: the road of the take that
/// failed it, the sentence said of it, and the moment it was kept.
pub const FAILED_PREFIX: &str = "queue_take_failed:";

// Held over a try to launch on an answer and over taking such an answer back: the try's own lease moves the item,
// which another look would otherwise read as somebody else's change.
static ANSWERING: Mutex<()> = Mutex::const_new(());

/// The state an ask whose `start` answer is kept stands in: it waits for the machine's room, a free checkout or its
/// turn behind the answers kept before it.
pub const PENDING: &str = "pending";
/// What the take says of a deployment that names no supervisors' token, the caller its ask needs. The whole look
/// is refused by it, so this stands on the owner's notice above the items, and names what to set (docs/agent-control.md,
/// 「A take that cannot work an item says so」).
const NO_ASKER: &str = "the take has no supervisors' token to put its ask under: name BMO_JOB_CHAT_TOKEN on the \
                       deployment, or BMO_JOB_CHAT_TOKEN_FILE holding a file that does";

/// What an ask came to.
pub mod outcome {
  pub const LAUNCHED: &str = "launched";
  pub const WAITING: &str = "waiting";
  pub const REFUSED: &str = "refused";
  pub const SEATED: &str = "seated";
}

// What one look of the take works with.
struct Looking<'a> {
  db: &'a DatabaseConnection,
  vars: &'a BTreeMap<String, String>,
  front: &'a Arc<Front>,
  service: &'a JobService,
  asker: &'a JobService,
  standing: &'a Standing,
  // The seats live jobs were promised as this look began.
  promised: &'a BTreeSet<String>,
  now: i64,
}

// What tending a standing item ask came to: nothing more for this look, its kept answer due, or the ask taken back.
enum Tended {
  Left,
  Kept,
  Withdrawn,
}

// The answer an open ask was found settled on carried out, a failure kept on the item's row.
async fn answer_carried(looking: &Looking<'_>, question: i64, choice: &str, said: Option<&str>) {
  let &Looking {
    db,
    vars,
    front,
    service,
    ..
  } = looking;

  if let Err(why) = answered(db, vars, front, service, question, choice, said).await {
    eprintln!("queue: the answer to question #{question} was not carried out: {why}");

    if let Err(kept) = answer_failed(db, question, &why).await {
      eprintln!("queue: what the answer could not do was not kept: {kept}");
    }
  }
}

// Whether an open ask goes no further in this look: its question has ended unanswered and the ask is ended with it,
// or the question could not be read.
async fn closed_to_answers(
  looking: &Looking<'_>,
  ask: &Ask,
  wait: Option<&StageWait>,
  failed: &mut BTreeMap<i64, Failure>,
) -> bool {
  match question_ended(looking.asker, ask.question).await {
    Ok(false) => false,
    Ok(true) => {
      if let Err(why) = end_unanswered(looking.db, looking.vars, ask, wait, looking.now).await {
        eprintln!("queue: item #{}'s ask was not ended: {why}", ask.item);
        failed.insert(ask.item, Failure::of(Step::Withdraw, format!("its ask would not be ended: {why}")));
      }

      true
    }
    Err(why) => {
      eprintln!("queue: question #{} of item #{}'s ask was not read: {why}", ask.question, ask.item);

      true
    }
  }
}

// A standing ask about a stage: taken back where the seat can no longer take the wait, else its answer read or the
// question told again.
async fn stage_ask_tended(
  looking: &Looking<'_>,
  ask: &Ask,
  wait: &StageWait,
  seat: Option<&RoleAgent>,
  failed: &mut BTreeMap<i64, Failure>,
) {
  let &Looking {
    db,
    vars,
    service,
    standing,
    now,
    ..
  } = looking;

  if !seat.is_some_and(|seat| serves_stage(seat, wait)) || standing.peak.contains_key(&ask.agent) {
    let said = "the seat serves the stage's place, role or road no longer, or rests for peak hours";

    match withdraw(db, vars, service, ask, said).await {
      Ok(()) => {
        if let Err(why) = stage_wait_set(db, wait.job, &wait.key, |current| current.question = None).await {
          eprintln!("queue: the stage wait of job {} was not cleared: {why}", wait.job);
        }
      }
      Err(why) => {
        eprintln!("queue: the {} stage ask of job {} was not taken back: {why}", wait.key, wait.job);
        failed.insert(
          wait.item,
          Failure::of(Step::Withdraw, format!("its stage ask would not be taken back: {why}")),
        );
      }
    }

    return;
  }

  if ask.state == "open" {
    if closed_to_answers(looking, ask, Some(wait), failed).await {
      return;
    }

    match looking.asker.settled_answer(ask.question).await {
      Ok(Some((choice, said))) => {
        answer_carried(looking, ask.question, &choice, said.as_deref()).await;
      }
      answer => {
        if let Err(why) = answer {
          eprintln!(
            "queue: the {} stage wait of job {} was not read for its answer: {why}",
            wait.key, wait.job
          );
        }

        if now - ask.told_at >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000)
          && let Err(why) = tell_stage(db, vars, service, ask, seat, wait).await
        {
          eprintln!(
            "queue: the {} stage wait of job {} was not asked about again: {why}",
            wait.key, wait.job
          );
          failed.insert(
            wait.item,
            Failure::of(Step::Ask, format!("its stage ask would not be told again: {why}")),
          );
        }
      }
    }
  }
}

// A standing ask about an item: held, kept, answered or told again while it still stands, else taken back.
async fn item_ask_tended(
  looking: &Looking<'_>,
  ask: &Ask,
  item: Option<&Open>,
  seat: Option<&RoleAgent>,
  failed: &mut BTreeMap<i64, Failure>,
) -> Tended {
  let &Looking {
    db,
    vars,
    service,
    standing,
    promised,
    now,
    ..
  } = looking;

  let moved = item.is_none_or(|item| item.queue != ask.place);
  let gone = seat.is_none_or(|seat| item.is_some_and(|item| !serves(seat, item)));
  // A kept answer holds only while the item stands as it did when the answer was given and the seat still
  // waits to carry it: an item changed or put on hold, or a seat resting, switched off, or given another job, is
  // asked about again.
  let changed =
    ask.state == PENDING && item.is_some_and(|item| ask.lapsed_by(item.changed_at, item.start_now));
  let unable = ask.state == PENDING
    && (seat.is_some_and(|seat| seat.rest || !seat.enabled)
      || standing.carrying.contains(&ask.agent)
      || promised.contains(&ask.agent));

  // A seat whose peak hours began takes nothing, so what it asked and what was answered is taken back.
  let peaking = standing.peak.contains_key(&ask.agent);

  if !moved && !gone && !changed && !unable && !peaking {
    if ask.state == PENDING {
      return Tended::Kept;
    } else if ask.state == "open" {
      // The take reads the answer of its own open ask, and does not wait for the event of the reply to reach the
      // queue's minute pass: an answered item is taken up, or set to wait, within one look. Where the reply's own
      // event reaches the answer first, this reading finds the ask already taken and does nothing (the event
      // watch carries it too), and where both reach it in the same moment the writing of the answer decides
      // which one carries it out (docs/agent-control.md, 「An answered ask is carried out by the shorter road」).
      if closed_to_answers(looking, ask, None, failed).await {
        return Tended::Left;
      }

      match looking.asker.settled_answer(ask.question).await {
        Ok(Some((choice, said))) => {
          answer_carried(looking, ask.question, &choice, said.as_deref()).await;
        }
        // No answer stands on it yet: it is told again on its own span, as it was before this reading.
        answer => {
          if let Err(why) = answer {
            eprintln!("queue: item #{}'s ask was not read for its answer: {why}", ask.item);
          }

          if now - ask.told_at >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000)
            && let Err(why) = tell(db, vars, service, ask, seat, item).await
          {
            eprintln!("queue: item #{} was not asked about again: {why}", ask.item);
            failed
              .insert(ask.item, Failure::of(Step::Ask, format!("its ask would not be told again: {why}")));
          }
        }
      }
    }

    return Tended::Left;
  }

  let mut _answering = None;

  // An answer may be on its way to a launch: taking it back waits for that try, and goes by the ask as the try
  // left it.
  if ask.state == PENDING || ask.decision.is_some() {
    _answering = Some(ANSWERING.lock().await);

    let current = match by_question(db, ask.question).await {
      Ok(Some(current)) if current.state == ask.state => current,
      Ok(_) => return Tended::Left,
      Err(why) => {
        eprintln!("queue: item #{}'s ask was not read again: {}", ask.item, why.detail);

        return Tended::Left;
      }
    };

    // Where the look's reading of the item is all that speaks against a kept answer, the item read now decides,
    // since that reading may be older than the try or caught the item under its lease.
    let by_the_item = !unable
      && !peaking
      && !(gone && !moved && !changed)
      && !standing.paused.iter().any(|paused| paused.id == ask.item);

    if current.state == PENDING
      && by_the_item
      && let Some(seat) = seat
      && still_kept_for(db, service, seat, &current).await
    {
      return Tended::Left;
    }
  }

  let said = if peaking {
    "the seat rests for its provider's peak hours"
  } else if ask.state == PENDING {
    "the item changed, was taken or was put on hold, or the seat rests, is gone, has moved or has another job, \
     so its kept answer is asked about again"
  } else {
    "the item was taken, changed state or was put on hold, or the seat serves its place no longer"
  };

  match withdraw(db, vars, service, ask, said).await {
    Ok(()) => Tended::Withdrawn,
    // This ask could not be taken back. The next look tries again, and the item says so on its row meanwhile;
    // no other item waits on it.
    Err(why) => {
      eprintln!("queue: item #{}'s ask was not taken back: {why}", ask.item);
      failed
        .insert(ask.item, Failure::of(Step::Withdraw, format!("its ask would not be taken back: {why}")));

      Tended::Left
    }
  }
}

// What one free seat asks in a look: the stage waiting for a seat first, else the top item of its place. A seat
// keeping an answer asks about no second item. The stage whose ask could not be put is answered, by job and key.
async fn seat_asks(
  looking: &Looking<'_>,
  agent: &RoleAgent,
  waits: &mut [StageWait],
  open_questions: &mut BTreeSet<i64>,
  held: &mut BTreeMap<i64, Ask>,
  still_kept: &BTreeSet<String>,
  failed: &mut BTreeMap<i64, Failure>,
) -> Option<(i64, String)> {
  let &Looking {
    db,
    vars,
    front,
    service,
    asker,
    standing,
    now,
    ..
  } = looking;

  // A stage waiting for its supervisor to give it a seat is asked about before the top item of the seat's
  // place: the work of the job already stands with its checkout and lease, so it is cleared first
  // (docs/agent-control.md, 「A free seat asks for the top item of its place」).
  let wait_at = waits.iter().position(|wait| {
    serves_stage(agent, wait)
      && wait.question.is_none_or(|question| !open_questions.contains(&question))
      && wait.why.is_none()
      && wait.files.is_none()
      && wait
        .refused_at
        .is_none_or(|refused| now - refused >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000))
  });

  if let Some(at) = wait_at {
    let wait = waits[at].clone();

    match asked_stage(db, vars, service, asker, agent, &wait, now).await {
      Ok(Some(ask)) => {
        waits[at].question = Some(ask.question);
        open_questions.insert(ask.question);
        failed.remove(&wait.item);
      }
      Ok(None) => {}
      Err(why) => {
        eprintln!(
          "queue: the seat {} did not ask for the {} stage of Job#{}: {why}",
          agent.name, wait.key, wait.item
        );
        failed.insert(wait.item, Failure::of(Step::Ask, format!("its stage ask would not be put: {why}")));

        return Some((wait.job, wait.key));
      }
    }

    return None;
  }

  // An item is asked about only by a seat the item's account offers: open items are what build that
  // account set, so no open item means no item ask of its own.
  if still_kept.contains(&agent.name) || !may_ask(standing, agent) {
    return None;
  }

  let was = top_item(standing, agent, &standing.open, held)?;

  // The item is read again at the moment its ask is put. An answer carried out since this look read the
  // queue — by the event of its reply, or by this look's own reading of it — lands on the item in between, and
  // an ask about an item just set to wait, taken, held or ended would put the same question to the supervisor
  // twice (docs/agent-control.md, 「A free seat asks for the top item of its place」).
  let stands = match service.item(was.id).await {
    Ok(Some(fresh)) => stands_to_ask(&fresh, was),
    Ok(None) => None,
    Err(why) => {
      eprintln!("queue: item #{} was not read before its ask: {why}", was.id);

      None
    }
  };

  let Some(item) = stands else {
    println!(
      "queue: item #{was_id} is asked about no more this look: it moved, was taken, or was set to wait",
      was_id = was.id
    );

    return None;
  };

  match asked(db, vars, front, service, asker, agent, &item, now).await {
    Ok(Some(ask)) => {
      // The ask is up: a failure of an earlier look that could not put it, and one this look's own earlier
      // seat left behind, are both worked by it.
      failed.remove(&ask.item);
      held.insert(ask.item, ask);
    }
    // The seat lost the write to another look and left; the item stays free for the next seat unless the
    // winning ask stood on it.
    Ok(None) => {}
    // One seat that could not put its ask holds nothing up: the next seat asks, and the item says on its own
    // row that the queue could not work it.
    Err(why) => {
      eprintln!("queue: the seat {} did not ask for item #{}: {why}", agent.name, item.id);
      failed.insert(item.id, Failure::of(Step::Ask, format!("its ask would not be put: {why}")));
    }
  }

  None
}

/// The whole of one look at the take: every ask whose item or seat moved is taken back, every open one still
/// standing is kept told, every `start` answer kept for the machine's room or a free checkout is carried out, in the
/// queue's order, once its block has passed and its seat has no stage ask open, every wait whose named thing has
/// come is taken off its item, and every seat that may ask is given a waiting stage or the top item of its place.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else { return Ok(()) };
  // The ask is the one call of the take the job service takes from a caller that supervises the work alone, so a
  // deployment naming no supervisors' token asks nothing: the look is refused whole, with what to set, and no ask
  // is put under a caller the service answers 403 (docs/agent-control.md, 「The ask is a question of the job
  // service, put in the seat's name」).
  let Some(asker) = JobService::of_supervisor(vars) else {
    return Err(NO_ASKER.to_owned());
  };

  let live: BTreeSet<i64> = all(
    db,
    &format!(r#"SELECT "id" FROM "jobs" WHERE "state" IN {}"#, agency_server::job_facts::LIVE),
    vec![],
  )
  .await
  .map_err(|why| why.detail)?
  .iter()
  .filter_map(|row| row.try_get::<i64>("", "id").ok())
  .collect();
  let mut waits: Vec<StageWait> = Vec::new();

  for wait in stage_waits::every(db).await? {
    if live.contains(&wait.job) {
      waits.push(wait);
    } else {
      stage_waits::forget(db, wait.job, &wait.key).await?;
    }
  }

  let began = waits;
  let mut asks = standing_asks(db).await.map_err(|why| why.detail)?;
  // Read after the asks, so a stage answered just before this look shows as a promise.
  let promised = crate::control::work::promised_seats(front.ground()).await?;
  let mut held = holding(db, now).await.map_err(|why| why.detail)?;
  let items: BTreeMap<i64, &Open> = standing.open.iter().map(|item| (item.id, item)).collect();

  // Kept answers go out in the queue's order; an ask whose item this look does not list comes last.
  asks.sort_by_key(|ask| {
    let listed = items.get(&ask.item);

    (listed.is_none(), listed.map(|item| item.ordered()))
  });

  let seats: BTreeMap<&str, &RoleAgent> =
    standing.agents.iter().map(|agent| (agent.name.as_str(), agent)).collect();
  let asking: BTreeSet<&str> = asks.iter().map(|ask| ask.agent.as_str()).collect();
  let opened: BTreeSet<&str> =
    asks.iter().filter(|ask| ask.state == "open").map(|ask| ask.agent.as_str()).collect();
  let mut kept: Vec<Ask> = Vec::new();

  let mut failed: BTreeMap<i64, Failure> = BTreeMap::new();

  let looking = Looking {
    db,
    vars,
    front,
    service: &service,
    asker: &asker,
    standing,
    promised: &promised,
    now,
  };

  for ask in &asks {
    // An ask whose question a stage wait holds is about the stage and not about an item: its answer names the
    // stage a seat, and a wait a seat can no longer take is taken back.
    let seat = seats.get(ask.agent.as_str()).copied();

    if let Some(wait) = began.iter().find(|wait| wait.question == Some(ask.question)).cloned() {
      stage_ask_tended(&looking, ask, &wait, seat, &mut failed).await;

      continue;
    }

    match item_ask_tended(&looking, ask, items.get(&ask.item).copied(), seat, &mut failed).await {
      Tended::Left => {}
      Tended::Kept => kept.push(ask.clone()),
      Tended::Withdrawn => {
        held.remove(&ask.item);
      }
    }
  }

  // A seat whose stage ask stood open as the look began launches nothing on its kept answer: a `start` for the
  // stage may have been read above.
  let mut short = false;

  for ask in kept.iter().filter(|ask| !opened.contains(ask.agent.as_str())) {
    let start_now = items.get(&ask.item).is_some_and(|item| item.start_now);

    // Room freed before the next try would go to a less urgent item; one labelled to start now passes more.
    if short && !start_now {
      continue;
    }

    if !start_now && standing.same_files.contains_key(&ask.item) {
      continue;
    }

    match carried_out(db, vars, front, &service, ask, standing, now).await {
      Ok(Carried::NoRoom) if start_now => break,
      Ok(Carried::NoRoom) => short = true,
      Ok(Carried::Done) => {}
      Err(why) => {
        eprintln!("queue: the answer kept for item #{} did not go out: {why}", ask.item);
        failed
          .insert(ask.item, Failure::of(Step::Kept, format!("its kept answer would not go out: {why}")));
      }
    }
  }

  let (ended, ends) = ends_over(db, &service, standing, now).await;

  for id in &ended {
    println!("queue: item #{id} has waited for what its answer named, and is asked about again");
  }

  failed.extend(ends);
  // Every wait this look took off its item is worked, whatever the item looked like when the look read the queue.
  let cleared: BTreeSet<i64> = ended.into_iter().collect();
  let mut waits = stage_waits::every(db).await?;

  waits.retain(|wait| live.contains(&wait.job));

  failed.extend(stages_over(db, front, &service, &mut waits, now).await);

  let stood = standing_asks(db).await.map_err(|why| why.detail)?;
  let mut open_questions: BTreeSet<i64> = stood.iter().map(|ask| ask.question).collect();
  let still_kept: BTreeSet<String> =
    stood.into_iter().filter(|ask| ask.state == PENDING).map(|ask| ask.agent).collect();

  let mut unasked: BTreeSet<(i64, String)> = BTreeSet::new();

  if Receiver::of(vars).is_some() {
    for agent in standing.agents.iter().filter(|agent| seat_ready(standing, agent)) {
      // A seat with an ask standing as the look began asks again only where that ask is its kept answer still.
      let name = agent.name.as_str();

      if promised.contains(name)
        || opened.contains(name)
        || (asking.contains(name) && !still_kept.contains(name))
      {
        continue;
      }

      let missed =
        seat_asks(&looking, agent, &mut waits, &mut open_questions, &mut held, &still_kept, &mut failed)
          .await;

      unasked.extend(missed);
    }
  }

  if let Err(why) = stage_reasons::noted(&looking, &began, &unasked).await {
    eprintln!("queue: why the stages wait was not noted: {why}");
  }

  // What this look could not work is kept, so the minute pass reads it back onto each item's row. What stands from
  // an earlier look goes only by the road that failed having been worked since, never by a look that had no seat
  // to ask with (docs/agent-control.md, 「A take that cannot work an item says so」).
  if let Err(why) = kept_failures(db, &failed, standing, &cleared).await {
    return Err(format!("what the take could not work was not kept: {why}"));
  }

  Ok(())
}

/// One look at the take on its own clock: the queue read afresh and every seat given its turn at asking. Answers
/// and the queue's own changes move the take at once, through the job service's events; this is what catches what
/// none of them reached, a seat that freed when its last job ended above all. Whether it ran is noted for the
/// standing, so a look that has stood stopped is told and never only a line in the log.
pub async fn look(front: &Arc<Front>) -> Result<(), String> {
  let outcome = looked(front).await;

  front.take_stall().noted(&outcome, agency_server::now_ms());

  outcome
}

/// The look itself: the queue read whole and the take run over it. Anything it cannot read or write is the whole
/// look's failure, since nothing of it went out from a reading that never came.
async fn looked(front: &Arc<Front>) -> Result<(), String> {
  let ground = front.ground();
  let vars = ground.vars();
  let Some(service) = JobService::of(vars) else { return Ok(()) };

  let open = crate::watches::queue_idle::open_items(&service, &ground.db, &ground.roots.home).await?;
  let line = crate::test_line::read(vars, &ground.roots.home).await;
  let mut standing =
    crate::watches::queue_idle::held(&ground.db, ground.peers.machines.as_ref(), open, line)
      .await
      .map_err(|why| why.detail)?;
  let reading = agency_server::watches::availability::read(
    &ground.db,
    &ground.roots.data,
    &standing.agents,
    &standing.carrying,
  )
  .await;
  let now = agency_server::now_ms();

  standing.judged_by(&reading);
  standing.asks = holding(&ground.db, now).await.map_err(|why| why.detail)?;

  pass(&ground.db, vars, front, &standing, now).await
}
