//! The seat a job takes again once its owner's answer ends the pause its review put it in (docs/job-review.md,
//! 「The owner's word」). A parked job is promised no seat, so the agent it ran on may be at other work by then.

use agency_server::job_hold::{Hold, SEAT};
use agency_server::places::Ground;
use store::one;

use super::gone_seats::{free_seat, is_gone};
use super::job_moves::{Wanted, seat_moved};
use super::work::{
  SLOT_ASK_EVERY, StageSeats, hold_job, kept_seat, noted_line, promised_seats, seat_hold_words, stop_asked,
};
use crate::pipeline_graph;

/// Waits, however long it takes, until the job's next send has a seat to go out on: the agent it ran on where that
/// one is free, else a free agent of the same role. False where the job was ended or stopped meanwhile. A read or a
/// write that fails is logged and answers true, leaving the send to wait in its agent's line. `moved_to` keeps the
/// agent this moved the stage to across the looks of one wait.
pub(crate) async fn seat_regained(ground: &Ground, id: i64, moved_to: &mut Option<String>) -> bool {
  let mut waits = false;
  let regained = loop {
    if stop_asked(ground, id).await {
      break false;
    }

    match looked(ground, id, moved_to, &mut waits).await {
      Ok(true) => break true,
      Ok(false) => tokio::time::sleep(SLOT_ASK_EVERY).await,
      Err(why) => {
        eprintln!("job {id}: its seat was not taken again: {why}");
        break true;
      }
    }
  };

  if held_as(ground, id, SEAT).await {
    hold_job(ground, id, None, false).await;
  }

  regained
}

/// Whether the job's row is held for a wait of `kind`.
pub(crate) async fn held_as(ground: &Ground, id: i64, kind: &str) -> bool {
  one(&ground.db, r#"SELECT "held_kind" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "held_kind").ok().flatten())
    .is_some_and(|held| held == kind)
}

// One look for the job's seat, false while none is free. `moved_to` is the agent an earlier look moved the stage
// to, which the job's row does not name until its send settles the stage. A seat its supervisor named is left as
// it is, so the send waits in that agent's line.
async fn looked(
  ground: &Ground,
  id: i64,
  moved_to: &mut Option<String>,
  waits: &mut bool,
) -> Result<bool, String> {
  let Some(row) = one(
    &ground.db,
    r#"SELECT "review_stage", "review_stages", "review_nodes", "stage_seats", "item_agent", "role"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?
  else {
    return Ok(true);
  };
  let item_agent: Option<String> = row.try_get("", "item_agent").map_err(|why| why.to_string())?;
  let stage: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
  let kept: Option<String> = row.try_get("", "stage_seats").map_err(|why| why.to_string())?;
  let (Some(stage), Some(config)) = (stage, StageSeats::read(id, kept.as_deref())?) else {
    let Some(agent) = item_agent else { return Ok(true) };

    if !free(ground, &agent).await? {
      unpinned(ground, id, &agent).await?;
    }

    return Ok(true);
  };
  let count = match row.try_get::<Option<String>>("", "review_stages").map_err(|why| why.to_string())? {
    Some(text) => serde_json::from_str::<Vec<String>>(&text)
      .map_err(|why| format!("job {id}: its review_stages could not be read: {why}"))?
      .len(),
    None => 0,
  };
  let nodes = row.try_get("", "review_nodes").map_err(|why| why.to_string())?;
  let pipeline = crate::job_review::pipeline_kept(nodes).map_err(|why| format!("job {id}: {why}"))?;
  let Some(node) = pipeline_graph::seat_node_at(&pipeline, stage, count) else {
    return Ok(true);
  };
  let Some(seat) = config.stages.get(&node.key) else { return Ok(true) };
  let own = moved_to.clone().or(item_agent);
  let Some(agent) = seat.agent.clone().filter(|agent| own.as_ref() == Some(agent)) else {
    return Ok(true);
  };
  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);

  if is_gone(ground, &agent, config.account, &config.place, held.as_deref()).await?
    || free(ground, &agent).await?
  {
    return Ok(true);
  }

  let current_role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
  let role = Some(node.agent.as_str())
    .filter(|role| !role.is_empty())
    .or(seat.role.as_deref())
    .unwrap_or(&current_role);
  let key = node.key.as_str();

  if let Some(other) = free_seat(ground, id, key, role, &config, [None, None]).await? {
    match seat_moved(ground, id, key, &Wanted::Agent(other.name.clone())).await {
      Ok(_) => {
        noted_line(
          ground,
          id,
          &format!(
            "Stage {key}: its agent {agent} is at other work, so the stage moved to the agent {}",
            other.name
          ),
        )
        .await;
        *moved_to = Some(other.name);

        return Ok(true);
      }
      Err(refusal) => eprintln!(
        "job {id}: moving its stage {key} to the agent {} was refused: {}",
        other.name, refusal.error
      ),
    }
  }

  if !*waits {
    *waits = true;

    let why = seat_hold_words(ground, id, role, Some(&agent)).await;

    hold_job(ground, id, Some(Hold::naming(SEAT, agent.as_str(), why)), false).await;
    noted_line(ground, id, &format!("Waiting for a free seat of the {role} role")).await;
  }

  Ok(false)
}

// Whether the agent takes another run now and is promised to no job.
async fn free(ground: &Ground, agent: &str) -> Result<bool, String> {
  let carried = agency_server::agent_capacity::carried(&ground.db, Some(agent))
    .await
    .map_err(|why| why.detail)?;

  Ok(carried.takes_more(agent) && !promised_seats(ground).await?.contains(agent))
}

// The busy agent cleared from the row of a job at no stage, so the line gives its send a free seat of its role.
async fn unpinned(ground: &Ground, id: i64, agent: &str) -> Result<(), String> {
  store::run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1 AND "item_agent" = $2"#,
    vec![id.into(), agent.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  noted_line(
    ground,
    id,
    &format!("The agent {agent} is at other work, so the send asks for a free seat of its role"),
  )
  .await;

  Ok(())
}
