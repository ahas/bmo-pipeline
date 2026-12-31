use super::carry::{Branch, Carried};
use super::hold::{hold_job, send_off};
use super::identity::{launch_account, worker_node};
use super::resume::{SEAT_LEFT, seat_left};
use super::row::noted_line;
use super::stages::{StageSeats, stage_seats_of};
use crate::control::resumed_seats::busy_stage_left;
use crate::pipeline_graph;
use crate::queue::stage_waits::{self, StageWait};
use crate::seats;
use agency_server::now_ms;
use agency_server::order::Entry;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::Request;
use agency_server::places::Ground;
use policy::job_review::Node;
use sea_orm::ConnectionTrait;
use store::{all, one, run};

// What a job waiting for a seat of its role is held for: the job that keeps the agent it names, where one does,
// else the role's slot.
pub(in crate::control) async fn seat_hold_words(
  ground: &Ground,
  id: i64,
  role: &str,
  agent: Option<&str>,
) -> String {
  if let Some(agent) = agent {
    match crate::job_rows::item_keeping(&ground.db, agent, id).await {
      Ok(Some(item)) => {
        return policy::fill_marks(
          &policy::job_notices::JOB_NOTICES.reasons.why.agent_at_job,
          &[("role", role), ("agent", agent), ("item", &item.to_string())],
        );
      }
      Ok(None) => {}
      Err(why) => eprintln!("job {id}: what keeps the agent {agent} was not read: {}", why.detail),
    }
  }

  format!("{role} slot")
}

/// The stage a job's own send waits at, and the seats the job keeps for its stages.
pub(in crate::control) struct WaitedStage {
  pub(in crate::control) node: Node,
  pub(in crate::control) config: StageSeats,
}

/// The stage whose seat names `agent`, which the job's send waits for. None at its final report, which stands at
/// no stage, and where the stage names another agent or none.
pub(in crate::control) async fn waited_stage(
  ground: &Ground,
  id: i64,
  agent: &str,
) -> Result<Option<WaitedStage>, String> {
  let row = one(
    &ground.db,
    r#"SELECT "review_stage", "review_stages", "review_nodes" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(None) };
  let under: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
  let plan: Vec<String> = row
    .try_get::<Option<String>>("", "review_stages")
    .map_err(|why| why.to_string())?
    .and_then(|text| serde_json::from_str(&text).ok())
    .unwrap_or_default();

  if under.is_none() && !plan.is_empty() {
    return Ok(None);
  }

  let pipeline =
    crate::job_review::pipeline_kept(row.try_get("", "review_nodes").map_err(|why| why.to_string())?)?;
  let total = plan.len().max(pipeline.node.len());
  let Some(node) = pipeline_graph::seat_node_at(&pipeline, under.unwrap_or(1), total) else {
    return Ok(None);
  };
  let Some(config) = stage_seats_of(ground, id).await? else { return Ok(None) };
  let named = config.stages.get(&node.key).and_then(|seat| seat.agent.as_deref());

  Ok((named == Some(agent)).then(|| WaitedStage {
    node: node.clone(),
    config,
  }))
}

// A job's own send that has waited for the agent its stage names past the policy's span, while another job keeps
// that agent, offers the stage to a free seat: the wait is kept as a `StageWait` naming the agent, and the orderer
// is told of it as the record is first written (docs/job-review.md, 「A stage moved to another seat」). True once
// that is settled, so the wait looks no further.
async fn offer_busy_stage(ground: &Ground, id: i64, role: &str, agent: &str) -> Result<bool, String> {
  let row = one(
    &ground.db,
    r#"SELECT "item_id", "worker_name", "held_for", "wait_since" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(true) };
  let since: Option<i64> = row.try_get("", "wait_since").map_err(|why| why.to_string())?;
  let span = policy::job_review::JOB_REVIEW.busy_seat_offer_seconds.saturating_mul(1000);

  if since.is_none_or(|since| now_ms() - since < span)
    || crate::job_rows::item_keeping(&ground.db, agent, id)
      .await
      .map_err(|why| why.detail)?
      .is_none()
  {
    return Ok(false);
  }

  let Some(WaitedStage { node, config }) = waited_stage(ground, id, agent).await? else {
    return Ok(true);
  };

  if stage_waits::read(&ground.db, id, &node.key).await?.is_some() {
    return Ok(true);
  }

  let seat_model = config.stages.get(&node.key).and_then(|seat| seat.model.clone());
  let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
  let node_name = worker_node(ground, &worker).await.map_err(|why| why.detail)?;
  let record = StageWait {
    job: id,
    item: row.try_get("", "item_id").map_err(|why| why.to_string())?,
    key: node.key,
    role: node.agent,
    model: seat_model,
    place: config.place,
    account: config.account,
    node: node_name,
    since: now_ms(),
    busy: Some(agent.to_owned()),
    ..Default::default()
  };

  stage_waits::write(&ground.db, &record).await?;

  let why = match row.try_get::<Option<String>>("", "held_for").map_err(|why| why.to_string())? {
    Some(held) => held,
    None => seat_hold_words(ground, id, role, Some(agent)).await,
  };
  let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, agent, why);

  hold_job(ground, id, Some(hold), true).await;

  Ok(true)
}

// The words a job is already held with for the seat it waits behind, none where it is held for another thing.
async fn seat_held_words(ground: &Ground, id: i64, behind: &str) -> Option<String> {
  one(
    &ground.db,
    r#"SELECT "held_for" FROM "jobs" WHERE "id" = $1 AND "held_kind" = $2 AND "held_of" = $3"#,
    vec![id.into(), agency_server::job_hold::SEAT.into(), behind.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<Option<String>>("", "held_for").ok().flatten())
}

// The seat a job's send asks for, as its wait and its log name it.
fn seat_words(role: &str, agent: Option<&str>) -> String {
  match agent {
    Some(agent) => format!("the agent {agent} of the {role} role"),
    None => format!("a slot of the {role} role"),
  }
}

// How often a job waiting for its role's slot asks for it again: the line counts asks, never time
// (docs/role-slots.md, 「The line」).
pub(in crate::control) const SLOT_ASK_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// The seat a send of a job goes out on (docs/role-slots.md, 「The line」). The seat the job already holds is
/// taken as it stands, asking nothing, so a later send of the job — a stage handed over, a question or a rework
/// of its review — runs before any other job waiting for its agent. A stage naming no agent keeps no seat on the
/// job: it asks for a free seat of its role, and the seat the line lets it in on is written on the job. A job
/// that holds none, at its first send or after its review paused it, asks for a slot of its role and asks again
/// until the line lets it in, however long that takes. None where the job was stopped while it waited, its ask
/// then cancelled.
///
/// The lease is bound to no run: the job's sends each start and end a session of their own and its review waits
/// with none, so a lease bound to a send's run would be given back as that send ended. Only the job's end, or
/// its review's pause, gives it back.
pub async fn job_seat(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let held = seat_of_job(ground, id, asked).await;

  // However the ask ended, the job waits in no busy agent's line any more.
  if let Err(why) = stage_waits::forget_busy(&ground.db, id).await {
    eprintln!("job {id}: its wait for a busy agent was not forgotten: {why}");
  }

  held
}

async fn seat_of_job(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);

  if let Some(kept) = kept_seat(ground, id).await? {
    let held = kept.seat.as_deref().or(kept.agent_wanted.as_deref());

    // A stage naming an agent keeps the seat the job holds on that agent alone; one naming none keeps the seat
    // it holds where it runs as the same role on the same road, and gives it back where the role or the road
    // differs, the next stage asking in its own role's line (docs/repositories.md, 「An agent an item names」).
    let continues = match asked.wanted.agent {
      Some(agent) => held == Some(agent),
      None => kept.role == asked.wanted.role && road_kept(&kept, asked.wanted.fixed.as_ref()),
    };

    if continues {
      // A stage naming no agent asks as a role, and the seat the line gives it is written on the job so its
      // next send, and everything that reads the job, names the agent it runs on.
      if asked.wanted.agent.is_none() {
        record_admitted_seat(ground, id, &kept).await;
      }

      return Ok(Some(kept));
    }

    // The job's next stage runs as another role or agent: the seat of the stage that passed is given back, and
    // the send asks for the stage's own (docs/repositories.md, 「An agent an item names」).
    println!("job {id}: its seat on {held:?} gives way to the stage's role or agent");
    seats
      .give_back(&kept.token, "released: its next stage runs as another role or agent")
      .await?;
  }

  if seat_left(ground, id, None, asked.wanted.agent).await? {
    return Ok(None);
  }

  let held = match waiting_seat(ground, id, asked).await? {
    Some(waiting) => waiting,
    None => seats.ask(asked).await?,
  };

  waited_in_line(ground, id, asked, held, None).await
}

// The seat a send of a branch goes out on: the one the branch holds where it runs as the same role on the same
// road, else one asked for it and kept on its node (docs/job-review.md, 「Stages」).
pub(super) async fn branch_seat(
  ground: &Ground,
  id: i64,
  branch: &Branch,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);

  if let Some(token) = crate::job_branches::seat_of(&ground.db, id, &branch.node).await?
    && let Some(kept) = seats.read(&token).await?
    && matches!(kept.state.as_str(), "active" | "waiting")
  {
    if kept.role == asked.wanted.role && road_kept(&kept, asked.wanted.fixed.as_ref()) {
      return waited_in_line(ground, id, asked, kept, Some(branch)).await;
    }

    seats.give_back(&kept.token, "released: its branch asks again on another road").await?;
  }

  if seat_left(ground, id, Some(branch), asked.wanted.agent).await? {
    return Err(SEAT_LEFT.to_owned());
  }

  let held = seats.ask(asked).await?;

  if !crate::job_branches::keep_seat(&ground.db, id, &branch.node, &held.token).await? {
    seats.give_back(&held.token, "cancelled: the job was called off").await?;

    return Ok(None);
  }

  waited_in_line(ground, id, asked, held, Some(branch)).await
}

// A request waited on in its role's line until it is let in; none where the job was called off while it waited.
async fn waited_in_line(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
  mut held: Request,
  branch: Option<&Branch>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);
  let mut told = false;
  let mut offer_settled = false;
  let mut move_refused = false;
  // A job written waiting for its seat (docs/api.md, 「assignments and jobs」) that the line lets in at its first
  // ask after all goes out with its hold cleared.
  let written_held = branch.is_none() && job_held(ground, id).await;
  let seat = seat_words(asked.wanted.role, asked.wanted.agent);

  loop {
    paused_seats_given_back(ground).await;

    if let Some(let_in) = seats.admit(&held).await? {
      // A stage naming no agent is let in on a seat the line picks, and the seat it was let in on — with the
      // provider and model it goes out on — is written on the job (docs/role-agents.md, 「Which agent a run
      // takes」).
      match branch {
        Some(branch) => crate::job_branches::seat_taken(&ground.db, id, branch, &let_in).await?,
        None if asked.wanted.agent.is_none() => record_admitted_seat(ground, id, &let_in).await,
        None => {}
      }

      if told || written_held {
        hold_job(ground, id, None, false).await;
      }

      if told {
        noted_line(ground, id, &format!("Let in on {seat}, going out")).await;
      }

      return Ok(Some(let_in));
    }

    // An agent the send waits on that went away is left: the job's stage is handed back to settle on another seat of
    // its role, a branch's send ends to ask again, and the ask is given back so it keeps no place in the line.
    if seat_left(ground, id, branch, asked.wanted.agent).await? {
      seats
        .give_back(&held.token, "cancelled: the agent the send waited on went away")
        .await?;

      return match branch {
        Some(_) => Err(SEAT_LEFT.to_owned()),
        None => Ok(None),
      };
    }

    // A job whose item named an agent that now stands under another role or account than its slot asks as is ended
    // failed with that reason, not left waiting in `starting` on a seat that can never open (docs/api.md,
    // 「assignments and jobs」). Its ask is given back so it keeps no place in the line.
    if let Some(wanted) = held.agent_wanted.as_deref()
      && let Some(why) = never_let_in(ground, &held, wanted).await
    {
      seats.give_back(&held.token, &format!("cancelled: {why}")).await?;

      return Err(why);
    }

    // An agent nobody chose for the stage that another job keeps is left at once for a free one of its model,
    // the job's stage handed back to settle there.
    if branch.is_none()
      && let Some(agent) = asked.wanted.agent
    {
      match busy_stage_left(ground, id, asked.wanted.role, agent, &mut move_refused).await {
        Ok(true) => {
          seats.give_back(&held.token, "cancelled: its stage moved to a free agent").await?;

          return Ok(None);
        }
        Ok(false) => {}
        Err(why) => eprintln!("job {id}: its stage was not moved to a free agent: {why}"),
      }
    }

    // Not let in at its first ask: the job names the wait as its hold until it is let in, the wait is told
    // to the item's orderer once, and the job's log says it.
    if !told {
      told = true;

      // The seat it waits behind is the agent its item named, or the role its send asks a seat of where none was
      // named; the same choice its sentence words, told as the fact it is (docs/api.md, 「item states」).
      let behind = asked.wanted.agent.unwrap_or(asked.wanted.role);

      // The words are settled as the wait begins: a wait already standing keeps its own, and with them the
      // moment it began, across a restart.
      let words = match asked.wanted.agent.filter(|_| branch.is_none()) {
        Some(agent) => match seat_held_words(ground, id, agent).await {
          Some(words) => words,
          None => seat_hold_words(ground, id, asked.wanted.role, Some(agent)).await,
        },
        None => seat_hold_words(ground, id, asked.wanted.role, None).await,
      };
      let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, behind, words);

      hold_job(ground, id, Some(hold), false).await;
      noted_line(ground, id, &format!("Waiting for {seat}")).await;
    }

    if send_off(ground, id, branch).await {
      seats.give_back(&held.token, "cancelled: the job was called off").await?;

      return Ok(None);
    }

    if !offer_settled
      && branch.is_none()
      && let Some(agent) = asked.wanted.agent
    {
      match offer_busy_stage(ground, id, asked.wanted.role, agent).await {
        Ok(settled) => offer_settled = settled,
        Err(why) => eprintln!("job {id}: its stage was not offered to a free seat: {why}"),
      }
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
    held = seats.read(&held.token).await?.ok_or("The job's slot request is gone")?;
  }
}

// Whether the road a send asks for is the road the seat the job holds goes out on: a stage naming a model keeps
// the seat only on that model, and one naming none keeps it on whatever road it holds.
fn road_kept(kept: &Request, asked: Option<&Entry>) -> bool {
  asked.is_none_or(|asked| kept.provider == asked.provider && kept.model == asked.model)
}

// The seat a job's send was let in on written on its row, with the provider and model it goes out on, so its next
// send and every read of the job name the agent the line gave it (docs/role-agents.md, 「Which agent a run takes」).
async fn record_admitted_seat(ground: &Ground, id: i64, let_in: &Request) {
  let Some(seat) = let_in.seat.as_deref() else { return };
  let provider = (!let_in.provider.is_empty()).then(|| let_in.provider.clone());
  let model = (!let_in.model.is_empty()).then(|| let_in.model.clone());

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = $2, "item_model" = $3 WHERE "id" = $4"#,
    vec![seat.into(), provider.into(), model.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the seat it was let in on was not kept: {}", why.detail);
  }
}

// Whether a job's row names a wait now.
pub(super) async fn job_held(ground: &Ground, id: i64) -> bool {
  one(&ground.db, r#"SELECT "held_for" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "held_for").ok().flatten())
    .is_some()
}

// The account a job's slot ask belongs to where its stage names no agent: the account its launch was for, kept on
// its stage seats, else its holder's, the supervisor or the seat that launched it (docs/role-slots.md, 「Accounts」).
pub(super) async fn item_account(ground: &Ground, id: i64, holder: &str) -> Result<Option<String>, String> {
  if let Some(account) = launch_account(ground, id).await? {
    return Ok(Some(account.to_string()));
  }

  if holder.is_empty() {
    return Ok(None);
  }

  let fault = |why: String| format!("the holder {holder}'s account could not be read: {why}");
  let owner = match agency_server::supervisors::named(&ground.db, holder)
    .await
    .map_err(|why| fault(why.detail))?
  {
    Some(supervisor) => supervisor.owner_account,
    None => agency_server::role_agents::named(&ground.db, holder)
      .await
      .map_err(|why| fault(why.detail))?
      .and_then(|seat| seat.owner_account),
  };

  Ok(owner.map(|account| account.to_string()))
}

// The account of the agent an item named, none where it named none or the register holds it as the
// deployment's own; a register that cannot be read is an error naming the agent.
pub(super) async fn named_agent_account<C: ConnectionTrait>(
  db: &C,
  agent: &str,
) -> Result<Option<String>, String> {
  let held = agency_server::role_agents::named(db, agent)
    .await
    .map_err(|why| format!("the agent {agent}'s account could not be read: {}", why.detail))?;

  Ok(held.and_then(|held| held.owner_account).map(|account| account.to_string()))
}

// Why a job waiting on the agent its item named can never be let in, if so: it stands under another role or another
// account than the one the request belongs to. An agent the register no longer holds, or one merely switched off,
// is not judged here: the caller leaves the wait for another seat of the role.
async fn never_let_in(ground: &Ground, held: &Request, wanted: &str) -> Option<String> {
  let agent = match agency_server::role_agents::named(&ground.db, wanted).await {
    Ok(Some(agent)) => agent,
    Ok(None) => return None,
    Err(why) => {
      eprintln!("the named agent {wanted} could not be read for the waiting job: {why}");
      return None;
    }
  };

  if agent.role != held.role {
    return Some(format!(
      "the agent {wanted} now stands under the {} role, not the {} role the job asks, so the job cannot go out",
      agent.role, held.role
    ));
  }

  let owner = agent.owner_account.map(|account| account.to_string());

  if owner != held.account {
    let stands = match owner.as_deref() {
      Some(account) => format!("account {account}"),
      None => "the deployment".to_owned(),
    };
    let asked_as = match held.account.as_deref() {
      Some(account) => format!("account {account}"),
      None => "the deployment's own".to_owned(),
    };

    return Some(format!(
      "the agent {wanted} now belongs to {stands}, not to {asked_as} the job's slot asks as, so the job cannot go out"
    ));
  }

  None
}

/// The seat a send waiting for a road or a supply held, given back as the wait begins: the job's own line's newest
/// request let in, or the request its branch keeps on its node. Nothing runs while the wait stands, so the agent is
/// free for another job, and the send asks its line again when the wait ends (docs/role-agents.md, 「When an agent
/// is busy」).
pub(super) async fn give_up_seat(ground: &Ground, job: &Carried<'_>, why: &str) {
  let seats = seats::of(ground);
  let held = match job.branch {
    Some(branch) => match crate::job_branches::seat_of(&ground.db, job.id, &branch.node).await {
      Ok(Some(token)) => seats
        .read(&token)
        .await
        .map(|request| request.filter(|request| matches!(request.state.as_str(), "active" | "waiting"))),
      Ok(None) => Ok(None),
      Err(why) => Err(why),
    },
    None => kept_seat(ground, job.id).await,
  };

  match held {
    Ok(Some(held)) => {
      if let Err(fault) = seats.give_back(&held.token, why).await {
        eprintln!("job {}: its seat was not given back for its wait: {fault}", job.id);
      }
    }
    Ok(None) => {}
    Err(fault) => eprintln!("job {}: its seat was not read for its wait: {fault}", job.id),
  }
}

/// The seat a job holds now, kept from an earlier send: its newest slot request still let in.
pub(in crate::control) async fn kept_seat(ground: &Ground, id: i64) -> Result<Option<Request>, String> {
  seats::of(ground).newest(&format!("{}{id}", dispatch::JOB_OWNER), "active").await
}

// The job's request still waiting in the line, left by a launch of the process before this one (docs/api.md,
// 「assignments and jobs」): taken up again where it asks for the road and the agent this send asks for, so the
// job keeps its place, and cancelled otherwise, so the job asks again.
async fn waiting_seat(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);
  let Some(waiting) = seats.newest(&format!("{}{id}", dispatch::JOB_OWNER), "waiting").await? else {
    return Ok(None);
  };
  let road = asked.wanted.fixed.as_ref().map(|fixed| (fixed.provider.as_str(), fixed.model.as_str()));
  let same = road.is_none_or(|(provider, model)| waiting.provider == provider && waiting.model == model)
    && waiting.agent_wanted.as_deref() == asked.wanted.agent
    && waiting.role == asked.wanted.role
    && waiting.account.as_deref() == asked.account;

  if same {
    println!("job {id}: its slot request {} waiting in the line is taken up again", waiting.token);

    return Ok(Some(waiting));
  }

  seats.give_back(&waiting.token, "cancelled: the job asks again on another road").await?;

  Ok(None)
}

/// The seats of jobs their review paused given back (docs/job-review.md, 「The owner's word」): a job whose owner's
/// question passed its due time gave its checkout up and answers for its agent no longer until it takes them
/// again, so a job waiting for that agent is let in on it.
pub async fn paused_seats_given_back(ground: &Ground) {
  let paused = all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "state" = 'reviewing' AND "review_parked""#,
    vec![],
  )
  .await;
  let seats = seats::of(ground);

  for row in paused.unwrap_or_default() {
    if let Ok(id) = row.try_get::<i64>("", "id")
      && matches!(seats.newest(&format!("{}{id}", dispatch::JOB_OWNER), "active").await, Ok(Some(_)))
    {
      seats.job_ended(id, "paused: its review waits on the owner").await;
    }
  }
}
