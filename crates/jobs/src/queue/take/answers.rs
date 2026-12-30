use super::ask::{
  Ask, by_question, carried, held_on, kept_answer, let_go, settled, standing_asks, unanswered,
};
use super::ends::{Named, wait_come};
use super::held_text::{Wait, kept, waiting_whole, waits_of};
use super::launch::{changed_by_try, checkout_repositories, launched, repository_of, running};
use super::matching::stage_wait_set;
use super::{ANSWERING, ASK_REFUSED_OWED, PENDING, START, WAIT, WAITING_FOR_LABEL, outcome};
use crate::agency;
use crate::queue::stage_waits::{self, StageWait};
use crate::start_room;
use crate::watches::queue_idle::{
  Open, Standing, WAITING_WHY_LABEL, for_accounts, notices_off, open_of, serves,
};
use agency_server::control::Front;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::JobService;
use agency_server::role_agents::RoleAgent;
use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// What a try of a kept answer tells the look about the answers after it.
pub(super) enum Carried {
  /// The machine's room or the test line held this one, so none after it that they hold too is tried.
  NoRoom,
  Done,
}

/// The kept answers carried out by themselves: where the machine has room again and a checkout of the item's
/// repository stands free, the launch the supervisor agreed to is taken up on the seat it named, with no question
/// put again. A block still standing leaves it kept; a refusal no block explains is refused as an answer that
/// could not be taken at all (docs/agent-control.md, 「A kept answer is carried out when the block has passed」).
pub(super) async fn carried_out(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  standing: &Standing,
  now: i64,
) -> Result<Carried, String> {
  let _answering = ANSWERING.lock().await;
  // Read again under the lock: another look may have carried this answer or taken it back since.
  let Some(ask) = by_question(db, ask.question)
    .await
    .map_err(|why| why.detail)?
    .filter(|ask| ask.state == PENDING)
  else {
    return Ok(Carried::Done);
  };

  // Its seat went between this look's reading and this answer: the next look takes the ask back with it.
  let Some(seat) = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?
  else {
    return Ok(Carried::Done);
  };

  let Some(item) = service.item(ask.item).await? else { return Ok(Carried::Done) };

  // The item was taken, changed state or was put on hold since this look read the queue: nothing is launched on a
  // kept answer that no longer stands, and the next look takes the ask back, after which it is asked about again.
  if item["state"] != "open" || !still_serves(db, &seat, &item).await? {
    return Ok(Carried::Done);
  }

  let start_now = start_room::start_now(&item["labels"]);

  // Changed since this look read the queue: the answer was given for the item as it stood before.
  if ask.lapsed_by(item["changedAt"].as_i64().unwrap_or_default(), start_now) {
    return Ok(Carried::Done);
  }

  // The block still stands: the answer is kept as it is, and which block it is says itself on the item's line.
  let assignee = item["assigneeName"].as_str().filter(|name| !name.is_empty());

  if standing.room.held(start_now).is_some() || !standing.free_for(assignee) {
    return Ok(Carried::Done);
  }

  match launched(service, front, &seat, &item).await {
    Ok(()) => {
      carried(db, ask.id, outcome::LAUNCHED, None, now).await.map_err(|why| why.detail)?;
      println!(
        "queue: item #{} launched on {}: the block that held the supervisor's answer has passed",
        ask.item, seat.name
      );
    }
    Err(stop) if stop.will_pass() => {
      let changed = changed_by_try(service, &item).await;

      held_on(db, ask.id, &stop.said, changed).await.map_err(|why| why.detail)?;
      println!("queue: item #{} is kept a while longer: {}", ask.item, stop.said);

      if stop.holds_launches() {
        return Ok(Carried::NoRoom);
      }
    }
    Err(stop) => {
      refused(db, vars, service, &ask, &stop.said, now).await?;
    }
  }

  Ok(Carried::Done)
}

pub(super) fn waiting_said(item: &Open) -> String {
  waiting_whole(item.waiting_why.as_deref(), &item.waiting_for)
}

/// The jobs of `repository` that run now, the item's own left out. A job names the checkout it works in and no
/// repository, so its repository is read off the store's checkout of that name (docs/worker-slots.md, 「Names and
/// places」).
pub(super) async fn running_jobs(
  db: &DatabaseConnection,
  repository: &str,
  item: i64,
) -> Result<String, String> {
  let rows = crate::job_rows::live_beside(db, item).await.map_err(|why| why.detail)?;
  let of = checkout_repositories(db).await?;
  let run_waits = agency::waits_told().await;
  let lines: Vec<String> = rows
    .iter()
    .filter_map(|row| {
      let checkout = row.try_get::<String>("", "worker_name").ok()?;

      if repository_of(&of, &checkout) != repository {
        return None;
      }

      // A seat asks for a job of its own only while the one it holds waits on something of its own. What it
      // waits on is said with it, so an ask never reads as a seat with nothing going on
      // (docs/agent-control.md, 「When an agent is idle with a job of its own resting」).
      let holding = row.try_get::<bool>("", "resting").unwrap_or(false).then(|| {
        row
          .try_get::<Option<String>>("", "run_name")
          .ok()
          .flatten()
          .as_deref()
          .and_then(|run| run_waits.holding(run))
          .unwrap_or(agency_server::run_waits::HOLDING_MARKED)
      });
      let mut marks: Vec<(&str, String)> = vec![
        ("job", row.try_get::<i64>("", "id").ok()?.to_string()),
        ("agent", row.try_get::<Option<String>>("", "item_agent").ok()?.unwrap_or_default()),
        ("state", row.try_get::<String>("", "state").ok()?),
      ];
      let wait = holding.map(crate::watches::queue_idle::resting_words);
      let line = match wait {
        Some(wait) => {
          marks.push(("wait", wait.to_owned()));

          &QUEUE_IDLE.ask_running_resting
        }
        None => &QUEUE_IDLE.ask_running_job,
      };
      let filled: Vec<(&str, &str)> = marks.iter().map(|(key, value)| (*key, value.as_str())).collect();

      Some(fill_marks(line, &filled))
    })
    .collect();

  Ok(if lines.is_empty() { "nothing".to_owned() } else { lines.join("\n") })
}

/// An ask taken back, with its question where the supervisor has not answered it yet, and its notice. The question
/// is taken back under the deployment's own caller: moving a question's state reads no addressee, so of the
/// question's roads only the ask needed the supervisors' caller (the job service's docs/api.md, 「The
/// addressee」).
pub(super) async fn withdraw(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  why: &str,
) -> Result<(), String> {
  if ask.state == "open" {
    service.withdraw(ask.question).await;
  }
  outbox::let_go(db, vars, &ask.owed()).await?;
  let_go(db, ask.id, Some(why), agency_server::now_ms()).await.map_err(|why| why.detail)?;
  println!("queue: the seat {}'s ask for item #{} is taken back: {why}", ask.agent, ask.item);

  Ok(())
}

/// The open ask ended where its question ended unanswered: its notice is let go, and its item, or the stage `wait`
/// names, rests `ask_again_seconds` while its seat is free for another ask.
pub(super) async fn end_unanswered(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  ask: &Ask,
  wait: Option<&StageWait>,
  now: i64,
) -> Result<(), String> {
  outbox::let_go(db, vars, &ask.owed()).await?;

  let why = "the question was taken back unanswered";

  if unanswered(db, ask.id, why, now).await.map_err(|why| why.detail)? {
    if let Some(wait) = wait {
      stage_refused(db, wait, now).await;
    }

    println!("queue: the seat {}'s ask for item #{} is over: {why}", ask.agent, ask.item);
  }

  Ok(())
}

/// The answer an ask got. `start` runs the item on the seat at once; `wait` leaves it where it stands in the order,
/// with its reason and what it waits for; an answer that cannot be taken is refused with the sentence that says
/// why, and the item stays in the order to be asked about again once the span an unanswered ask is told of over has
/// passed. Called as the job service tells that its question was settled.
pub async fn answered(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  question: i64,
  choice: &str,
  said: Option<&str>,
) -> Result<bool, String> {
  let now = agency_server::now_ms();
  let Some(ask) = by_question(db, question).await.map_err(|why| why.detail)? else {
    return Ok(false);
  };

  if ask.state != "open" {
    return Ok(false);
  }

  let stage = stage_waits::every(db).await?.into_iter().find(|wait| wait.question == Some(question));

  outbox::let_go(db, vars, &ask.owed()).await?;
  // The answer is taken up by the road that writes it first: where the other road has it already, nothing of this
  // one is done, and the ask is left as that road leaves it.
  if !settled(db, question, choice, said, now).await.map_err(|why| why.detail)? {
    return Ok(false);
  }
  let seat = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?;

  if let Some(wait) = stage {
    return match choice {
      START => seated_stage(db, vars, front, service, &ask, &wait, now).await,
      WAIT => {
        let taken = waited_stage(db, vars, service, &ask, &wait, said.unwrap_or_default(), now).await?;

        job_changed(front, wait.job).await;

        Ok(taken)
      }
      _ => {
        stage_refused(db, &wait, now).await;

        refused(db, vars, service, &ask, "the answer gives neither start nor wait", now).await
      }
    };
  }

  match choice {
    START => started(db, vars, front, service, &ask, seat.as_ref(), now).await,
    WAIT => waited(db, vars, service, &ask, seat.as_ref(), said.unwrap_or_default(), now).await,
    _ => refused(db, vars, service, &ask, "the answer gives neither start nor wait", now).await,
  }
}

/// The `start` answer of a stage's ask carried out: the stage is given the agent of the seat that asked, written on
/// the job's stage seats and through its lease as a move after the supervisor's word does (docs/job-review.md,
/// 「Stages」). Where the move is refused the wait stands for another ask and the answer is refused with the
/// sentence that says why.
async fn seated_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  wait: &StageWait,
  now: i64,
) -> Result<bool, String> {
  use crate::control::job_moves;

  let ground = front.ground();
  let wanted = job_moves::Wanted::Agent(ask.agent.clone());
  // A job waiting in a busy agent's line learns of its new seat only as a stage under way is moved.
  let given = match wait.busy {
    Some(_) => {
      let stops = crate::agency::RunStops::of_ground(ground);

      job_moves::moved(ground, &stops, wait.job, Some(&wait.key), &wanted, false)
        .await
        .map(drop)
    }
    None => job_moves::seat_moved(ground, wait.job, &wait.key, &wanted, false).await.map(drop),
  };

  match given {
    Ok(()) => {
      stage_waits::forget(db, wait.job, &wait.key).await?;
      carried(db, ask.id, outcome::SEATED, None, now).await.map_err(|why| why.detail)?;
      println!(
        "queue: the {} stage of Job#{} goes to {}: the supervisor answered start",
        wait.key, wait.item, ask.agent
      );

      Ok(true)
    }
    Err(refusal) => {
      stage_refused(db, wait, now).await;

      refused(db, vars, service, ask, &refusal.error, now).await
    }
  }
}

/// The `wait` answer of a stage's ask judged as a new item's is (`judged`): taken, the stage keeps the reason, what
/// it names and the seat that asked, and is asked about again only once they have come (`stages_over`). No label
/// goes on the item, since a running job's lease holds its labels fixed. Refused, the stage rests
/// `ask_again_seconds` before it is asked about again.
async fn waited_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  wait: &StageWait,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  let (why, named) = match judged(db, service, ask, None, Some(wait), said, now).await? {
    Verdict::Refused(said) => {
      stage_refused(db, wait, now).await;

      return refused(db, vars, service, ask, &said, now).await;
    }
    Verdict::Taken { why, named } => (why, named),
  };

  stage_wait_set(db, wait.job, &wait.key, |current| {
    current.question = None;
    current.waited_at = Some(now);
    current.why = Some(why.clone());
    current.waiting_for = kept(&named);
    current.asked = Some(ask.agent.clone());
    current.refused_at = None;
  })
  .await?;
  carried(db, ask.id, outcome::WAITING, Some(&why), now).await.map_err(|why| why.detail)?;
  println!(
    "queue: the {} stage of Job#{} waits, on the supervisor's answer: {why}",
    wait.key, wait.item
  );

  Ok(true)
}

/// A stage's ask whose answer was not taken: its question is cleared and the moment kept, so the stage rests
/// `ask_again_seconds` before it is asked about again.
async fn stage_refused(db: &DatabaseConnection, wait: &StageWait, now: i64) {
  let set = stage_wait_set(db, wait.job, &wait.key, |current| {
    current.question = None;
    current.refused_at = Some(now);
  })
  .await;

  if let Err(why) = set {
    eprintln!("queue: the stage wait of job {} was not cleared: {why}", wait.job);
  }
}

/// The job told to the streams as changed, so a screen reads again what it waits for.
pub(super) async fn job_changed(front: &Arc<Front>, job: i64) {
  let ground = front.ground();
  let marks = crate::job_waits::marks(&ground.db, &[job]).await;
  let Ok((member, _)) = crate::control::work::job(&ground.db, job).await else { return };
  let mut members = vec![member];

  if let Some(marks) = marks {
    crate::job_waits::carry(&marks, &mut members);
  }

  for member in members {
    crate::control::work::publish(ground, "job.changed", member);
  }
}

/// The `start` answer carried out on the seat the ask named and no other.
async fn started(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  seat: Option<&RoleAgent>,
  now: i64,
) -> Result<bool, String> {
  const UNSERVED: &str = "the seat serves the item's place no longer";

  let Some(seat) = seat else {
    return refused(db, vars, service, ask, UNSERVED, now).await;
  };

  if !seat.enabled {
    return refused(db, vars, service, ask, "the seat is switched off", now).await;
  }

  // Held from before the item is read until what the try came to is kept, so no look takes the ask back over
  // the lease this try holds.
  let _answering = ANSWERING.lock().await;

  // A look may have taken the ask back while this answer waited for another's try.
  if by_question(db, ask.question)
    .await
    .map_err(|why| why.detail)?
    .is_none_or(|ask| ask.state != "open")
  {
    return Ok(false);
  }

  let Some(item) = service.item(ask.item).await? else {
    return refused(db, vars, service, ask, "the item is gone", now).await;
  };

  if item["state"] != "open" {
    return refused(db, vars, service, ask, "the item is no longer open to be taken", now).await;
  }

  if !still_serves(db, seat, &item).await? {
    return refused(db, vars, service, ask, UNSERVED, now).await;
  }

  // A new answer goes ahead of none kept before it: it is kept with them, and the take's next look carries them
  // out in the queue's order.
  let kept = standing_asks(db).await.map_err(|why| why.detail)?;

  if kept.iter().any(|other| other.state == PENDING && other.id != ask.id) {
    let said = format!("Job#{} goes out in the queue's order with the answers kept before it", ask.item);
    let changed = item["changedAt"].as_i64().unwrap_or_default();

    kept_answer(db, ask.id, &said, changed, now).await.map_err(|why| why.detail)?;
    println!("queue: item #{} is kept on the supervisor's answer: {said}", ask.item);

    return Ok(true);
  }

  match launched(service, front, seat, &item).await {
    Ok(()) => {
      carried(db, ask.id, outcome::LAUNCHED, None, now).await.map_err(|why| why.detail)?;
      println!("queue: item #{} launched on {}: the supervisor answered start", ask.item, seat.name);

      Ok(true)
    }
    // The machine's room or a checkout every member of which is at work stopped it, and nothing else: the answer
    // is kept, its lease and its checkout already let go, and carried out by itself once the block has passed.
    // The supervisor is asked once, not once for every look the machine takes (docs/agent-control.md, 「A kept
    // answer is carried out when the block has passed」).
    Err(stop) if stop.will_pass() => {
      let changed = changed_by_try(service, &item).await;

      kept_answer(db, ask.id, &stop.said, changed, now).await.map_err(|why| why.detail)?;
      println!("queue: item #{} is kept on the supervisor's answer: {}", ask.item, stop.said);

      Ok(true)
    }
    Err(stop) => refused(db, vars, service, ask, &stop.said, now).await,
  }
}

/// Whether the item, read now, still stands as the answer `ask` keeps was given for: what a look whose own reading
/// of the queue says otherwise asks before it takes the answer back. A read that fails keeps the answer.
pub(super) async fn still_kept_for(
  db: &DatabaseConnection,
  service: &JobService,
  seat: &RoleAgent,
  ask: &Ask,
) -> bool {
  let stands = async {
    let Some(item) = service.item(ask.item).await? else { return Ok(false) };

    Ok::<bool, String>(
      item["state"] == "open"
        && !notices_off(&item)
        && item["queueName"] == ask.place.as_str()
        && !ask.lapsed_by(
          item["changedAt"].as_i64().unwrap_or_default(),
          start_room::start_now(&item["labels"]),
        )
        && still_serves(db, seat, &item).await?,
    )
  };

  stands.await.unwrap_or_else(|why| {
    eprintln!("queue: item #{} was not read before its kept answer was taken back: {why}", ask.item);

    true
  })
}

/// Whether `seat` still stands where the queue offers it `item`, both read as they are now: what an answer `start`
/// is carried out on, since the seat or the item may have moved.
async fn still_serves(db: &DatabaseConnection, seat: &RoleAgent, item: &Value) -> Result<bool, String> {
  let read: Vec<Open> = open_of(item, false).into_iter().collect();
  let read = for_accounts(db, read).await.map_err(|why| why.detail)?;

  Ok(read.iter().any(|item| serves(seat, item)))
}

/// What an answer `wait` comes to once judged: refused with the sentence that says why, or taken with its reason and
/// what it names.
enum Verdict {
  Refused(String),
  Taken { why: String, named: Vec<Wait> },
}

/// A `wait` answer judged by the one rule a new item's and a running job's stage share: its first line is the
/// reason and the rest names what it waits for. An answer naming a thing that has come already at the moment it is
/// given, an item at its end, a seat free now or a moment past, an item that is not there, or a wait naming nothing
/// while nothing of the item's repository or of its seat runs is refused with the sentence that says so, so an
/// answer never loops. A named item's own jobs are not read behind this moment: an item sent back, stopped or
/// relaunched stands open with a closed job of its own behind it, and a wait for its work has not come. A `stage`
/// is judged with its own job left out of every count, names no item of its own, and has no seat of its own to
/// wait for the end of a job on.
async fn judged(
  db: &DatabaseConnection,
  service: &JobService,
  ask: &Ask,
  seat: Option<&RoleAgent>,
  stage: Option<&StageWait>,
  said: &str,
  now: i64,
) -> Result<Verdict, String> {
  let (why, named) = match said.split_once('\n') {
    Some((why, parts)) => (why.trim().to_owned(), waits_of(parts)),
    None => (said.trim().to_owned(), Vec::new()),
  };

  if why.is_empty() {
    return Ok(Verdict::Refused("a wait names why the item waits".to_owned()));
  }

  let at_service = Named::Service(service);
  let except = stage.map(|wait| wait.job);

  for part in &named {
    if let Wait::ItemEnd(id) | Wait::ItemDeploy(id) = part {
      if stage.is_some_and(|wait| wait.item == *id) {
        return Ok(Verdict::Refused(format!(
          "the answer named Job#{id}, which is the job this stage belongs to and cannot come while it waits"
        )));
      }

      if service.item(*id).await?.is_none() {
        return Ok(Verdict::Refused(format!(
          "the answer named Job#{id}, which the job service does not hold"
        )));
      }
    }

    // What has come is what has come by this moment: the named item standing at its own end, a seat already
    // free, a moment already past. Its jobs are read from this moment on, as they are in the standing's look from
    // the moment the wait was given: an item whose earlier run closed and which stands open again with nothing
    // running is work still to be done, and a wait for it has not come.
    if wait_come(db, &at_service, part, now, now, Some(ask.agent.as_str()), except).await? {
      return Ok(Verdict::Refused(format!("the answer named {}, which has already come", part.said())));
    }
  }

  let repository = service
    .item(ask.item)
    .await?
    .and_then(|item| item["assigneeName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned));

  if named.is_empty()
    && !running(db, repository.as_deref(), seat.map(|seat| seat.name.as_str()), None, except).await?
  {
    return Ok(Verdict::Refused(
      "a wait naming nothing waits for a job of the item's repository or of its seat to end, and none runs: name \
       what it waits for, or when it is asked about again"
        .to_owned(),
    ));
  }

  Ok(Verdict::Taken { why, named })
}

/// The `wait` answer taken: its reason and what it names go on the item, and no seat asks about it until that has
/// come (`judged` says which answers are refused).
async fn waited(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  seat: Option<&RoleAgent>,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  let (why, named) = match judged(db, service, ask, seat, None, said, now).await? {
    Verdict::Refused(said) => return refused(db, vars, service, ask, &said, now).await,
    Verdict::Taken { why, named } => (why, named),
  };

  service
    .merge_labels(
      &[ask.item],
      &[(WAITING_WHY_LABEL, Some(why.as_str())), (WAITING_FOR_LABEL, kept(&named).as_deref())],
    )
    .await?;
  carried(db, ask.id, outcome::WAITING, Some(&why), now).await.map_err(|why| why.detail)?;
  println!("queue: item #{} waits, on the supervisor's answer: {why}", ask.item);

  Ok(true)
}

/// The answer could not be taken: the ask records the sentence, the supervisor is told it, and the item stays in
/// the order to be asked about again.
async fn refused(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  carried(db, ask.id, outcome::REFUSED, Some(said), now).await.map_err(|why| why.detail)?;

  if let Ok((_, orderer)) = service.orderer_of_id(ask.item).await {
    let notice = Notice::instruction(
      agency_server::outbox::tagged(json!({
        "room": orderer.room,
        "said": {
          "order": agency_server::outbox::one_line(fill_marks(
            &QUEUE_IDLE.ask_refused_order,
            &[("agent", &ask.agent), ("item", &ask.item.to_string()), ("said", said)],
          )),
        },
        "agentName": orderer.ordered_by,
        "sort": "job",
        "kind": format!("{ASK_REFUSED_OWED}{}@{}", ask.item, ask.agent),
        "summary": format!("The answer for Job#{} could not be taken", ask.item),
        "run": Value::Null,
      })),
      Keep::Once,
    );

    outbox::owe(db, vars, notice).await?;
  }

  println!("queue: item #{}: the answer could not be taken: {said}", ask.item);

  Ok(true)
}
