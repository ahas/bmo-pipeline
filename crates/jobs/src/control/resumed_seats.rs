//! The seat a job takes again once its owner's answer ends the pause its review put it in (docs/job-review.md,
//! 「The owner's word」). A parked job is promised no seat, so the agent it ran on may be at other work by then.

use agency_server::job_hold::SEAT;
use agency_server::places::Ground;
use store::one;

use super::gone_seats::{NO_STAGE, Seeking, free_seat, is_gone, reseated, sought_model, waiting_for_seat};
use super::job_moves::{Wanted, seat_moved};
use super::work::{
  SLOT_ASK_EVERY, StageSeats, WaitedStage, hold_job, kept_seat, noted_line, promised_seats, stop_asked,
  waited_stage,
};
use crate::pipeline_graph;

/// Waits, however long it takes, until the job's next send has a seat to go out on: the agent it ran on where that
/// one is free, else an agent of the same role that can work now, on the model the job ran on. False where the job
/// was ended or stopped meanwhile. A read or a write that fails is logged and answers true, leaving the send to
/// wait in its agent's line. `moved_to` keeps the agent this moved the stage to across the looks of one wait.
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

/// One look of a job's send waiting in `agent`'s line: where another job keeps that agent and nobody chose it for
/// the stage, the stage is moved to a free agent of the model it runs on and the job marked moved, so it is handed
/// back to settle there. True where it was; no move is made where that model is not known. `refused` keeps a
/// refused move from being said again.
pub(crate) async fn busy_stage_left(
  ground: &Ground,
  id: i64,
  role: &str,
  agent: &str,
  refused: &mut bool,
) -> Result<bool, String> {
  let busy = crate::job_rows::item_keeping(&ground.db, agent, id).await.map_err(|why| why.detail)?;

  if busy.is_none() {
    return Ok(false);
  }

  let Some(WaitedStage { node, config }) = waited_stage(ground, id, agent).await? else {
    return Ok(false);
  };
  let key = node.key.as_str();

  if config.named.contains(key) {
    return Ok(false);
  }

  let Some(model) = sought_model(ground, id, key, &config, agent).await? else {
    return Ok(false);
  };
  let seeking = Seeking {
    id,
    key,
    role,
    config: &config,
    mine: [None, None],
    model: Some(model),
    seat_gone: false,
  };
  let Ok(other) = free_seat(ground, seeking).await? else { return Ok(false) };

  if let Err(refusal) = seat_moved(ground, id, key, &Wanted::Agent(other.name.clone()), false).await {
    if !*refused {
      *refused = true;
      eprintln!(
        "job {id}: moving its stage {key} to the agent {} was refused: {}",
        other.name, refusal.error
      );
    }

    return Ok(false);
  }

  let why = format!(
    "Stage {key}: its agent {agent} is at other work, so the stage moves to the agent {}",
    other.name
  );

  agency_server::queue::stops::mark_job_moved(&ground.db, id, &why)
    .await
    .map_err(|why| why.detail)?;

  Ok(true)
}

// One look for the job's seat, false while none is free. `moved_to` is the agent an earlier look moved the stage
// to, which the job's row does not name until its send settles the stage. A stage whose agent a person or the
// supervisor chose is left as it is, so the send waits in that agent's line.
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
  let Some(config) = StageSeats::read(id, kept.as_deref())? else {
    let Some(agent) = item_agent else { return Ok(true) };

    if !free(ground, &agent).await? {
      unpinned(ground, id, &agent).await?;
    }

    return Ok(true);
  };
  let current_role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
  let Some(stage) = stage else {
    let Some(agent) = item_agent else { return Ok(true) };

    return at_no_stage(ground, id, &config, &current_role, &agent, waits).await;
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
  let own = moved_to.clone().or_else(|| item_agent.clone());
  let Some(agent) = seat.agent.clone().filter(|agent| own.as_ref() == Some(agent)) else {
    return Ok(true);
  };

  if config.named.contains(&node.key) {
    return Ok(true);
  }

  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);

  if is_gone(ground, &agent, config.account, &config.place, held.as_deref()).await?
    || free(ground, &agent).await?
  {
    return Ok(true);
  }

  let role = Some(node.agent.as_str())
    .filter(|role| !role.is_empty())
    .or(seat.role.as_deref())
    .unwrap_or(&current_role);
  let key = node.key.as_str();

  // The row's agent is the one the stage ran on, which `moved_to` is not until its send has gone out.
  let base = item_agent.as_deref().unwrap_or(&agent);
  let model = sought_model(ground, id, key, &config, base).await?;
  let seeking = Seeking {
    id,
    key,
    role,
    config: &config,
    mine: [None, None],
    model: model.clone(),
    seat_gone: false,
  };

  if let Ok(other) = free_seat(ground, seeking).await? {
    match seat_moved(ground, id, key, &Wanted::Agent(other.name.clone()), false).await {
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

    waiting_for_seat(ground, id, role, Some(&agent), model.as_deref()).await;
  }

  Ok(false)
}

// The look of a job at no stage, whose row alone names the agent it goes out on. An agent that is gone is left to
// the send's own settling.
async fn at_no_stage(
  ground: &Ground,
  id: i64,
  config: &StageSeats,
  role: &str,
  agent: &str,
  waits: &mut bool,
) -> Result<bool, String> {
  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);

  if is_gone(ground, agent, config.account, &config.place, held.as_deref()).await?
    || free(ground, agent).await?
  {
    return Ok(true);
  }

  let seeking = Seeking {
    id,
    key: NO_STAGE,
    role,
    config,
    mine: [None, None],
    model: sought_model(ground, id, NO_STAGE, config, agent).await?,
    seat_gone: false,
  };

  match free_seat(ground, seeking).await? {
    Ok(other) => {
      if reseated(ground, id, agent, &other).await? {
        noted_line(
          ground,
          id,
          &format!("The agent {agent} is at other work, so the send goes to the agent {}", other.name),
        )
        .await;
      }

      Ok(true)
    }
    Err(model) => {
      if !*waits {
        *waits = true;
        waiting_for_seat(ground, id, role, Some(agent), model.as_deref()).await;
      }

      Ok(false)
    }
  }
}

// Whether the agent takes another run now and is promised to no job.
async fn free(ground: &Ground, agent: &str) -> Result<bool, String> {
  let carried = agency_server::agent_capacity::carried(&ground.db, Some(agent))
    .await
    .map_err(|why| why.detail)?;

  Ok(carried.takes_more(agent) && !promised_seats(ground).await?.contains(agent))
}

// The busy agent cleared from the row of a job that kept no stage seats, so the line gives its send a free seat
// of its role.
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
