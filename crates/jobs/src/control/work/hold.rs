use super::carry::{Branch, Carried, fallback_for_job, peak_closures, room_of_job};
use super::identity::{job_account, job_carrying, job_taker, orderer_of_job};
use super::resume::{SEAT_LEFT, seat_left};
use super::row::{job, noted_line, publish};
use super::seats::give_up_seat;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::road;
use agency_server::road::{Closed, Road};
use serde_json::Value;
use store::run;

/// That a job waits, with what it waits for and the sentence that says it (`docs/api.md`, 「assignments and
/// jobs」), or no longer does: its `heldFor`, its kind and the one thing that kind names written, the moment its
/// wait begun marked where none stands, the job published, and its item's orderer told of the wait where `tell`
/// says this is where the wait begins.
pub async fn hold_job(ground: &Ground, id: i64, hold: Option<agency_server::job_hold::Hold>, tell: bool) {
  let (why, kind, of) = match &hold {
    Some(hold) => (Some(hold.why.clone()), Some(hold.kind), hold.of.clone()),
    None => (None, None, None),
  };
  let begins = why.is_some() && tell;

  // A wait told begins unowed until its notice's row is written, so the sender owes one a stop cut off. The
  // moment it began is marked as the hold is, and a hold of another kind or of other words is a new wait: its
  // moment and its notice clocks begin again, so neither a wait that ended is read on as standing nor a wait that
  // just began is told again at once. The read that tells what a job waits on answers that moment, and the pass
  // that tells a long wait again fills only what stands unmarked.
  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "held_for" = $1, "held_kind" = $2, "held_of" = $3,
         "wait_since" = CASE
           WHEN $1 IS NULL THEN NULL
           WHEN "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1 THEN $6
           ELSE COALESCE("wait_since", $6) END,
         "wait_told_at" = CASE
           WHEN $1 IS NULL OR "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1
             THEN NULL ELSE "wait_told_at" END,
         "wait_raised_at" = CASE
           WHEN $1 IS NULL OR "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1
             THEN NULL ELSE "wait_raised_at" END,
         "wait_unowed_at" = CASE WHEN $1 IS NULL THEN NULL WHEN $4 THEN $5 ELSE "wait_unowed_at" END
       WHERE "id" = $7"#,
    vec![
      why.into(),
      kind.into(),
      of.into(),
      begins.into(),
      now_ms().into(),
      now_ms().into(),
      id.into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its hold was not written: {why}");
  }

  if let Ok((member, _)) = job(&ground.db, id).await {
    if let (true, Some(hold)) = (tell, hold.as_ref()) {
      tell_waiting(ground, &member, &hold.why).await;
    }

    publish(ground, "job.changed", member);
  }
}

// A job's wait told to its item's orderer as it begins (docs/agent-control.md, 「An item's change is told to its
// orderer」); a test's ground tells no one.
async fn tell_waiting(ground: &Ground, member: &Value, why: &str) {
  if ground.testing() {
    return;
  }

  crate::job_notices::tell_waiting(&ground.db, ground.vars(), member, why).await;
}

// Whether a job was ended or stopped from outside while this process carried it.
pub(super) async fn ended_outside(ground: &Ground, id: i64) -> bool {
  job(&ground.db, id)
    .await
    .is_ok_and(|(member, _)| matches!(member["state"].as_str(), Some("ended" | "stopped")))
}

// Whether a job stopped from outside, asked to stop, or asked to move its stage to another seat is to go no
// further while it waits: a stop ends the job, a move hands its stage back on the new seat.
pub(crate) async fn called_off(ground: &Ground, id: i64) -> bool {
  stop_asked(ground, id).await || moved_away(ground, id).await
}

// Whether a job was stopped from outside or asked to stop.
pub(crate) async fn stop_asked(ground: &Ground, id: i64) -> bool {
  ended_outside(ground, id).await
    || agency_server::queue::stops::job_stop_reason(&ground.db, id)
      .await
      .ok()
      .flatten()
      .is_some()
}

// Whether a send is to go no further while it waits: the job's own where the job is called off; a branch's where the
// job is stopped or the branch was, a move being of the job's own sends.
pub(super) async fn send_off(ground: &Ground, id: i64, branch: Option<&Branch>) -> bool {
  match branch {
    Some(branch) => crate::job_branches::stopped(id, &branch.node) || stop_asked(ground, id).await,
    None => called_off(ground, id).await,
  }
}

// Whether the job's stage was asked to move to another seat, its send not yet handed back.
pub(super) async fn moved_away(ground: &Ground, id: i64) -> bool {
  agency_server::queue::stops::job_move_reason(&ground.db, id)
    .await
    .ok()
    .flatten()
    .is_some()
}

// A job waiting for a road: held with the closed road's sentence and asked again as quota or a road moves, and
// on the policy's clock, until a provider of its walk can answer. Where `blocked` names the road whose provider
// answered that it cannot serve now, the wait holds while that answer's block stands, since no other reading of
// the road sees the answer. False where the job was ended from outside, or asked to stop, while it waited.
pub(super) async fn wait_for_road(
  ground: &Ground,
  job: &Carried<'_>,
  resolution: &road::Resolution,
  blocked: Option<&Road>,
  standing: Option<&agency_server::order::Entry>,
  left: &[Closed],
) -> Result<bool, String> {
  // Asked again as each usage reading, account change, rest or road fact comes in, and on the policy's clock
  // where none does.
  let mut moved = crate::events::Watch::of(ground, &agency_server::order::QUOTA_MOVES).await;
  let sentence = resolution.no_road.clone().unwrap_or_else(|| resolution.sentence());

  hold_job(
    ground,
    job.id,
    Some(agency_server::job_hold::Hold::bare(agency_server::job_hold::ROAD, resolution.brief())),
    resolution.reopens_at().is_none(),
  )
  .await;
  give_up_seat(ground, job, "released: the job waits for a road").await;
  // A role with no road to follow has no walk to report: the sentence is the whole of it.
  if resolution.no_road.is_none() {
    road::went(ground, resolution, None, &[]).await;
  }
  noted_line(ground, job.id, &sentence).await;

  let every = ground.road_wait();
  // A fallback that reads open though the job waits was left for what no reading sees, so the wait passes over the
  // roads the job left; where none does, each of them is closed by its reading and wakes the job as it reopens.
  let role = job.role(ground).await?;
  let peaks = peak_closures(ground, job, Some(&role)).await?;
  let left =
    match fallback_for_job(ground, job, Some(&role), standing, standing, resolution, &peaks).await? {
      Some(_) => left,
      None => &[],
    };

  loop {
    if let Ok(false) = tokio::time::timeout(every, moved.changed()).await {
      tokio::time::sleep(every).await;
    }

    if send_off(ground, job.id, job.branch).await {
      hold_job(ground, job.id, None, false).await;

      return Ok(false);
    }

    if gone_seat(ground, job).await? {
      return Ok(false);
    }

    // The road a provider answered it cannot serve now stays closed while the block that answer wrote stands:
    // the road's own availability says it answers, so only its block holds the job. A road through agency's
    // gateway stays closed as long as the gateway cannot serve it, whatever the block's span.
    if let Some(road) = blocked
      && (road::block_until(ground, road).await.is_some() || road::gateway_down(ground, road).await)
    {
      continue;
    }

    let role = job.role(ground).await?;
    let item = job.model(ground, &role).await?;
    let orderer = orderer_of_job(ground, job.id).await?;
    let asked_by = Some(orderer.as_str())
      .filter(|name| !name.is_empty())
      .or(Some(job.holder))
      .filter(|name| !name.is_empty());

    // The road the job's next send asks first: the one it stands on, where it stands on one.
    let user = job_carrying(ground, job).await;
    let peaks = peak_closures(ground, job, Some(&role)).await?;
    let now = match standing {
      Some(standing) => road::for_job_on(ground, Some(&role), standing, &peaks, user).await?,
      None => {
        let taker = job_taker(ground, job).await?;

        road::for_job(ground, Some(&role), Some(job.worker), item.as_ref(), &peaks, asked_by, user, &taker)
          .await?
      }
    };

    if now.road().is_some()
      || (now.clear()
        && fallback_for_job(ground, job, Some(&role), standing, standing, &now, &[left, &peaks].concat())
          .await?
          .is_some())
    {
      hold_job(ground, job.id, None, false).await;
      noted_line(ground, job.id, "A road is open, going out").await;

      return Ok(true);
    }
  }
}

/// A job with no supply left held with the sentence that says so, holding no slot, for one beat of the supply's
/// wait, told once for the wait: answers whether it goes on to ask again, false where it was called off.
pub(super) async fn wait_for_supply(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  closed: &agency_server::supply::Closed,
  waits: &mut bool,
) -> Result<bool, String> {
  if !std::mem::replace(waits, true) {
    hold_job(
      ground,
      job.id,
      Some(agency_server::job_hold::Hold::bare(
        agency_server::job_hold::SUPPLY,
        closed.sentence.clone(),
      )),
      true,
    )
    .await;
    give_up_seat(ground, job, "released: the job waits for a supply").await;
    noted_line(ground, job.id, &closed.sentence).await;

    let account = job_account(ground, job.id, job.holder).await?;
    let told = agency_server::supply::told::Told {
      supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
      room: room_of_job(ground, job.id).await,
    };

    agency_server::supply::told::closed(
      ground,
      &agency_server::supply::job_key(job.id),
      account,
      Some(job.id),
      &taken.provider,
      &taken.model,
      &told,
      closed,
    )
    .await;
  }

  tokio::time::sleep(std::time::Duration::from_secs(policy::supply::SUPPLY.wait_seconds.max(1))).await;

  if send_off(ground, job.id, job.branch).await {
    hold_job(ground, job.id, None, false).await;

    return Ok(false);
  }

  if gone_seat(ground, job).await? {
    return Ok(false);
  }

  Ok(true)
}

// Whether the agent a waiting send asks a seat on went away, the wait then left: a job's own send is marked moved and
// a branch's ends with `SEAT_LEFT`.
async fn gone_seat(ground: &Ground, job: &Carried<'_>) -> Result<bool, String> {
  let agent = job.agent(ground).await;

  if !seat_left(ground, job.id, job.branch, agent.as_deref()).await? {
    return Ok(false);
  }

  hold_job(ground, job.id, None, false).await;

  match job.branch {
    Some(_) => Err(SEAT_LEFT.to_owned()),
    None => Ok(true),
  }
}
