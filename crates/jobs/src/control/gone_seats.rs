//! A seat a running job's stage or branch names that is no longer there (docs/role-agents.md, 「Which agent a run
//! takes」): an agent the register no longer holds, or one switched off that the job holds no active request on. The
//! stage goes to a free seat of its role, or is left naming none and waits for its supervisor to give it one.

use agency_server::places::Ground;
use agency_server::role_agents::{ItemSeats, RoleAgent, Unseated};
use store::{one, run};

use super::job_moves::{Wanted, seat_moved};
use super::work::{
  Branch, SLOT_ASK_EVERY, StageSeats, called_off, kept_seat, noted_line, orderer_has_road, orderer_of_job,
  promised_seats, stage_seats_of, standing,
};
use crate::seats;

/// Where a seat that went away left the stage.
pub(crate) enum Relocated {
  /// The stage names this agent now: the one it moved to, or the one it names after another settled it.
  Moved(String),
  /// No seat of the role was free, so the stage names none and waits for its supervisor.
  Vacated,
  /// The job was called off while the move was tried.
  CalledOff,
}

/// The stage whose seat went away: the job, the stage's node key and role, the seat it names, and the agent the
/// job holds an active slot request on, if one.
pub(super) struct Gone<'a> {
  pub(super) id: i64,
  pub(super) key: &'a str,
  pub(super) role: &'a str,
  pub(super) name: &'a str,
  pub(super) held: Option<&'a str>,
}

/// Whether the seat `name` names is gone: no agent of the register reads so, or the agent is switched off and the job
/// holds no active request on it. A seat the launch may not take, or a name two agents read alike by, is not gone.
pub(super) async fn is_gone(
  ground: &Ground,
  name: &str,
  account: Option<i64>,
  place: &str,
  held: Option<&str>,
) -> Result<bool, String> {
  let seats = agency_server::role_agents::item_seats(ground, Some(name), None, "", account, place, false)
    .await
    .map_err(|why| why.detail)?;

  Ok(match seats {
    Err(Unseated::Unknown(_)) => true,
    Ok(ItemSeats::Named(agent)) => !agent.enabled && held != Some(agent.name.as_str()),
    _ => false,
  })
}

// Whether the register holds no agent `agent` names, or holds it switched off with no active request of the job on it.
async fn named_gone(ground: &Ground, agent: &str, held: Option<&str>) -> Result<bool, String> {
  Ok(
    match agency_server::role_agents::named(&ground.db, agent).await.map_err(|why| why.detail)? {
      None => true,
      Some(found) => !found.enabled && held != Some(found.name.as_str()),
    },
  )
}

/// Whether the agent a waiting send of the job, or of its branch, asks a seat on has gone away since the send was
/// settled. A branch holds no seat while it waits, so its own request, if still active, is the one it holds.
pub(super) async fn agent_gone(
  ground: &Ground,
  id: i64,
  branch: Option<&Branch>,
  agent: Option<&str>,
) -> Result<bool, String> {
  let Some(agent) = agent.filter(|agent| !agent.is_empty()) else {
    return Ok(false);
  };
  let held = match branch {
    Some(branch) => match crate::job_branches::seat_of(&ground.db, id, &branch.node).await? {
      Some(token) => seats::of(ground).read(&token).await?.filter(|kept| kept.state == "active"),
      None => None,
    },
    None => kept_seat(ground, id).await?,
  }
  .and_then(|kept| kept.seat);

  match stage_seats_of(ground, id).await? {
    Some(config) => is_gone(ground, agent, config.account, &config.place, held.as_deref()).await,
    None => named_gone(ground, agent, held.as_deref()).await,
  }
}

/// The agent a send that settles no stage runs on, cleared from the job's row where it is gone, so the line gives the
/// send a free seat of its role.
pub(super) async fn item_agent_left(ground: &Ground, id: i64, agent: Option<&str>) -> Result<(), String> {
  let Some(agent) = agent.filter(|agent| !agent.is_empty()) else {
    return Ok(());
  };
  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);
  let gone = named_gone(ground, agent, held.as_deref()).await?;

  if !gone {
    return Ok(());
  }

  let changed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1 AND "item_agent" = $2"#,
    vec![id.into(), agent.into()],
  )
  .await
  .map_err(|why| why.to_string())?;

  if changed > 0 {
    noted_line(
      ground,
      id,
      &format!("The agent {agent} is gone, so the send asks for a free seat of its role"),
    )
    .await;
  }

  Ok(())
}

/// The first free seat of the role the job's stage `key` may go to: one that takes another run, or is among
/// `mine`, the agents the job itself already stands on, and is promised to no job.
pub(super) async fn free_seat(
  ground: &Ground,
  id: i64,
  key: &str,
  role: &str,
  config: &StageSeats,
  mine: [Option<&str>; 2],
) -> Result<Option<RoleAgent>, String> {
  let worker = one(&ground.db, r#"SELECT "worker_name" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.to_string())?
    .ok_or_else(|| format!("job {id}: the store holds no such job"))?
    .try_get::<String>("", "worker_name")
    .map_err(|why| why.to_string())?;
  let node = agency_server::queue::workers::worker_row(&ground.db, &worker)
    .await
    .map_err(|why| why.detail)?
    .and_then(|worker| worker.node)
    .filter(|node| !node.trim().is_empty());
  let orderer = orderer_of_job(ground, id).await?;
  let follow = orderer_has_road(ground, Some(orderer.as_str())).await.map_err(|why| why.detail)?;
  let seats =
    agency_server::role_agents::item_seats(ground, None, None, role, config.account, &config.place, follow)
      .await
      .map_err(|why| why.detail)?;
  let candidates = match seats {
    Ok(ItemSeats::Role { candidates }) => standing(candidates, node.as_deref()),
    _ => Vec::new(),
  };
  let carried = agency_server::agent_capacity::carried(&ground.db, None)
    .await
    .map_err(|why| why.detail)?;
  let promised = promised_seats(ground).await?;
  let others: Vec<&str> = config
    .stages
    .iter()
    .filter(|(other, _)| other.as_str() != key)
    .filter_map(|(_, seat)| seat.agent.as_deref())
    .collect();
  let takes = |agent: &RoleAgent| {
    let own = mine.contains(&Some(agent.name.as_str()));

    (carried.takes_more(&agent.name) || own) && !promised.contains(&agent.name)
  };

  // A seat no other stage of the job names comes first, so the branches of a fork do not meet on one seat.
  Ok(
    candidates
      .iter()
      .find(|agent| takes(agent) && !others.contains(&agent.name.as_str()))
      .or_else(|| candidates.iter().find(|agent| takes(agent)))
      .cloned(),
  )
}

/// The stage's seat moved to the first free seat of its role, as a supervisor's move writes it. Where none is free the
/// stage's agent and model are cleared and the stage waits for its supervisor. A move that is refused is said once and
/// tried again until it is made, the stage names another seat, or the job is called off.
pub(super) async fn relocated(ground: &Ground, gone: Gone<'_>) -> Result<Relocated, String> {
  let Gone {
    id,
    key,
    role,
    name,
    held,
  } = gone;
  let row = one(&ground.db, r#"SELECT "item_agent" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(Relocated::CalledOff) };
  let own: Option<String> = row.try_get("", "item_agent").map_err(|why| why.to_string())?;
  let mut said = false;

  loop {
    if called_off(ground, id).await {
      return Ok(Relocated::CalledOff);
    }

    let Some(config) = stage_seats_of(ground, id).await? else {
      return Ok(Relocated::Vacated);
    };

    if let Some(seat) = config.stages.get(key) {
      match seat.agent.as_deref() {
        Some(now) if now != name => return Ok(Relocated::Moved(now.to_owned())),
        None => return Ok(Relocated::Vacated),
        Some(_) => {}
      }
    }

    if !is_gone(ground, name, config.account, &config.place, held).await? {
      return Ok(Relocated::Moved(name.to_owned()));
    }

    let free = free_seat(ground, id, key, role, &config, [own.as_deref(), held]).await?;

    match free {
      Some(agent) => match seat_moved(ground, id, key, &Wanted::Agent(agent.name.clone())).await {
        Ok(_) => {
          noted_line(
            ground,
            id,
            &format!(
              "Stage {key}: its seat {name} is gone, so the stage moved to the agent {}",
              agent.name
            ),
          )
          .await;

          return Ok(Relocated::Moved(agent.name));
        }
        Err(refusal) => {
          if !said {
            said = true;
            noted_line(
              ground,
              id,
              &format!(
                "Stage {key}: its seat {name} is gone, and moving the stage to the agent {} was refused: {}",
                agent.name, refusal.error
              ),
            )
            .await;
          }
        }
      },
      None => {
        if vacated(ground, id, key, role).await? {
          noted_line(
            ground,
            id,
            &format!("Stage {key}: its seat {name} is gone and no seat of the {role} role is free, so it waits for the supervisor to give it a seat"),
          )
          .await;

          return Ok(Relocated::Vacated);
        }
      }
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

// The stage's agent and model cleared from the job's stage seats where the row still holds what was read, as a move
// writes them. False where it changed meanwhile.
async fn vacated(ground: &Ground, id: i64, key: &str, role: &str) -> Result<bool, String> {
  let kept = one(&ground.db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.to_string())?
    .and_then(|row| row.try_get::<Option<String>>("", "stage_seats").ok().flatten());
  let Some(mut config) = StageSeats::read(id, kept.as_deref())? else {
    return Ok(false);
  };
  let seat =
    config
      .stages
      .entry(key.to_owned())
      .or_insert_with(|| agency_server::repositories::StageSeat {
        agent: None,
        model: None,
        role: Some(role.to_owned()),
      });

  seat.agent = None;
  seat.model = None;

  let written = serde_json::to_string(&config).map_err(|why| why.to_string())?;
  let changed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "stage_seats" = $1 WHERE "id" = $2 AND "stage_seats" IS NOT DISTINCT FROM $3"#,
    vec![written.into(), id.into(), kept.into()],
  )
  .await
  .map_err(|why| why.to_string())?;

  Ok(changed > 0)
}
