//! A seat a running job's stage or branch names that is no longer there (docs/role-agents.md, 「Which agent a run
//! takes」): an agent the register no longer holds, or one switched off that the job holds no active request on. The
//! stage goes to a free seat of its role, or is left naming none and waits for its supervisor to give it one.

use agency_server::job_hold::{Hold, SEAT};
use agency_server::places::Ground;
use agency_server::role_agents::{ItemSeats, RoleAgent, Unseated};
use store::{one, run};

use super::job_moves::{Wanted, seat_moved};
use super::resumed_seats::held_as;
use super::work::{
  Branch, SLOT_ASK_EVERY, StageSeats, called_off, hold_job, kept_seat, noted_line, orderer_has_road,
  orderer_of_job, promised_seats, seat_hold_words, stage_seats_of, standing,
};
use crate::job_review::TakenSeats;
use crate::watches::queue_idle::Standing;
use crate::{pipeline_graph, seats};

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

/// The stage key of a job at no stage: it names no node, so only the job's own row says what model it ran on.
pub(super) const NO_STAGE: &str = "";

/// The agent a send that settles no stage runs on, replaced where it is gone: by a seat picked as a stage's is, and
/// waited for where none is free, or cleared where the job kept no stage seats, so the line gives the send a free
/// seat of its role. False where the job was called off while it waited.
pub(super) async fn item_agent_left(ground: &Ground, id: i64, agent: Option<&str>) -> Result<bool, String> {
  let Some(agent) = agent.filter(|agent| !agent.is_empty()) else {
    return Ok(true);
  };
  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);

  if !named_gone(ground, agent, held.as_deref()).await? {
    return Ok(true);
  }

  if stage_seats_of(ground, id).await?.is_none() {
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

    return Ok(true);
  }

  let mut waits = false;
  let goes_on = loop {
    if called_off(ground, id).await {
      break false;
    }

    let row = one(
      &ground.db,
      r#"SELECT "item_agent", "role" FROM "jobs" WHERE "id" = $1"#,
      vec![id.into()],
    )
    .await
    .map_err(|why| why.to_string())?;
    let Some(row) = row else { break false };
    let now: Option<String> = row.try_get("", "item_agent").map_err(|why| why.to_string())?;

    if now.as_deref() != Some(agent) || !named_gone(ground, agent, held.as_deref()).await? {
      break true;
    }

    let role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
    let Some(config) = stage_seats_of(ground, id).await? else { break true };
    let seeking = Seeking {
      id,
      key: NO_STAGE,
      role: &role,
      config: &config,
      mine: [None, None],
      model: sought_model(ground, id, NO_STAGE, &config, agent).await?,
      seat_gone: true,
    };

    match free_seat(ground, seeking).await? {
      Ok(other) => {
        if reseated(ground, id, agent, &other).await? {
          noted_line(
            ground,
            id,
            &format!("The agent {agent} is gone, so the send goes to the agent {}", other.name),
          )
          .await;

          break true;
        }
      }
      Err(model) => {
        if !waits {
          waits = true;
          waiting_for_seat(ground, id, &role, None, model.as_deref()).await;
        }
      }
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  };

  if waits && held_as(ground, id, SEAT).await {
    hold_job(ground, id, None, false).await;
  }

  Ok(goes_on)
}

/// The row of a job at no stage moved from the agent `was` to `agent` and the road it runs on, where the row still
/// names `was`; false where it does not.
pub(super) async fn reseated(
  ground: &Ground,
  id: i64,
  was: &str,
  agent: &RoleAgent,
) -> Result<bool, String> {
  let road = agent.road();
  let changed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = $3, "item_provider" = COALESCE($4, "item_provider"),
         "item_model" = COALESCE($5, "item_model"), "standing_road" = NULL
       WHERE "id" = $1 AND "item_agent" = $2"#,
    vec![
      id.into(),
      was.into(),
      agent.name.clone().into(),
      road.as_ref().map(|road| road.provider.clone()).into(),
      road.as_ref().map(|road| road.model.clone()).into(),
    ],
  )
  .await
  .map_err(|why| why.to_string())?;

  Ok(changed > 0)
}

/// The job held at the seat it waits for, saying the model where one is sought: behind the agent it ran on where
/// that one still stands, else behind its role.
pub(super) async fn waiting_for_seat(
  ground: &Ground,
  id: i64,
  role: &str,
  agent: Option<&str>,
  model: Option<&str>,
) {
  let mut why = seat_hold_words(ground, id, role, agent).await;
  let mut line = format!("Waiting for a free seat of the {role} role");

  if let Some(model) = model {
    why.push_str(&format!("; waits for a free seat on the model {model}"));
    line.push_str(&format!(" on the model {model}"));
  }

  hold_job(ground, id, Some(Hold::naming(SEAT, agent.unwrap_or(role), why)), false).await;
  noted_line(ground, id, &line).await;
}

/// The model the seat of the job's stage `key` is picked on, none where the job names none: the one the stage's
/// seat names, else the one the stage ran on while the agent `base` held it, else the job's where its row names
/// `base`. A model of a spare road of `base` counts as the model of its first road, the one a seat is matched by.
pub(super) async fn sought_model(
  ground: &Ground,
  id: i64,
  key: &str,
  config: &StageSeats,
  base: &str,
) -> Result<Option<String>, String> {
  if let Some(model) = config.stages.get(key).and_then(|seat| seat.model.clone()) {
    return Ok(Some(model));
  }

  let row = one(
    &ground.db,
    r#"SELECT "review_stages", "review_nodes", "stage_taken", "item_agent", "item_model"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(None) };
  let text = |column: &str| row.try_get::<Option<String>>("", column).map_err(|why| why.to_string());
  let count = match text("review_stages")? {
    Some(plan) => serde_json::from_str::<Vec<String>>(&plan)
      .map_err(|why| format!("job {id}: its review_stages could not be read: {why}"))?
      .len(),
    None => 0,
  };
  let pipeline =
    crate::job_review::pipeline_kept(text("review_nodes")?).map_err(|why| format!("job {id}: {why}"))?;
  let taken: TakenSeats = agency_server::job_facts::kept(text("stage_taken")?, "stage_taken")
    .map_err(|why| format!("job {id}: {why}"))?;
  let ran = taken
    .into_iter()
    .rev()
    .filter(|(stage, seat)| {
      seat.begun
        && seat.agent.as_deref() == Some(base)
        // A branch's seat is kept under its own node, a stage of the main line's under the node whose seat it runs on.
        && [pipeline_graph::node_at, pipeline_graph::seat_node_at]
          .into_iter()
          .any(|at| at(&pipeline, *stage, count).is_some_and(|node| node.key == key))
    })
    .find_map(|(_, seat)| seat.model);
  let ran = match ran {
    Some(model) => Some(model),
    None if text("item_agent")?.as_deref() == Some(base) => text("item_model")?,
    None => None,
  };
  let Some(model) = ran else { return Ok(None) };
  let spare_of = agency_server::role_agents::named(&ground.db, base)
    .await
    .map_err(|why| why.detail)?
    .filter(|agent| agent.fallbacks.iter().any(|road| road.model == model));

  Ok(spare_of.and_then(|agent| agent.model).or(Some(model)))
}

/// What a stage's next seat is looked for by.
pub(super) struct Seeking<'a> {
  pub(super) id: i64,
  pub(super) key: &'a str,
  pub(super) role: &'a str,
  pub(super) config: &'a StageSeats,
  /// The agents the job itself already stands on, which its own work does not make busy.
  pub(super) mine: [Option<&'a str>; 2],
  pub(super) model: Option<String>,
  /// Whether the stage's seat is no longer there, so a model none of whose seats can be waited for is let go.
  pub(super) seat_gone: bool,
}

/// The first seat of the role the stage may go to: one that can work now, on the model sought where one is, and
/// promised to no job. Where there is none, the model the stage goes on looking for.
pub(super) async fn free_seat(
  ground: &Ground,
  seeking: Seeking<'_>,
) -> Result<Result<RoleAgent, Option<String>>, String> {
  let Seeking {
    id,
    key,
    role,
    config,
    mine,
    mut model,
    seat_gone,
  } = seeking;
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
  let seated = async |model: Option<&str>| {
    let seats = agency_server::role_agents::item_seats(
      ground,
      None,
      model,
      role,
      config.account,
      &config.place,
      follow,
    )
    .await
    .map_err(|why| why.detail)?;

    Ok::<_, String>(match seats {
      Ok(ItemSeats::Role { candidates } | ItemSeats::Model { candidates, .. }) => {
        standing(candidates, node.as_deref())
      }
      _ => Vec::new(),
    })
  };
  let mut candidates = seated(model.as_deref()).await?;

  if seat_gone && model.is_some() && !candidates.iter().any(|agent| agent.enabled && !agent.rest) {
    model = None;
    candidates = seated(None).await?;
  }

  let own: Vec<&str> = mine.into_iter().flatten().collect();
  let judged = Standing::of_seats(ground, candidates, &own).await.map_err(|why| why.detail)?;
  let promised = promised_seats(ground).await?;
  let others: Vec<&str> = config
    .stages
    .iter()
    .filter(|(other, _)| other.as_str() != key)
    .filter_map(|(_, seat)| seat.agent.as_deref())
    .collect();
  let takes = |agent: &RoleAgent| judged.takes_work(agent) && !promised.contains(&agent.name);

  // A seat no other stage of the job names comes first, so the branches of a fork do not meet on one seat.
  Ok(
    judged
      .agents
      .iter()
      .find(|agent| takes(agent) && !others.contains(&agent.name.as_str()))
      .or_else(|| judged.agents.iter().find(|agent| takes(agent)))
      .cloned()
      .ok_or(model),
  )
}

/// The stage's seat moved to the first free seat of its role and model, as a supervisor's move writes it. Where none
/// is free the stage's agent is cleared, the model sought is left on it, and it waits for its supervisor. A move that
/// is refused is said once and tried again until it is made, the stage names another seat, or the job is called off.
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

    let free = free_seat(
      ground,
      Seeking {
        id,
        key,
        role,
        config: &config,
        mine: [own.as_deref(), held],
        model: sought_model(ground, id, key, &config, name).await?,
        seat_gone: true,
      },
    )
    .await?;

    match free {
      Ok(agent) => match seat_moved(ground, id, key, &Wanted::Agent(agent.name.clone()), false).await {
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
      Err(model) => {
        if vacated(ground, id, key, role, model.as_deref()).await? {
          let on = model.map(|model| format!(" on the model {model}")).unwrap_or_default();

          noted_line(
            ground,
            id,
            &format!(
              "Stage {key}: its seat {name} is gone and no seat of the {role} role{on} is free, so it waits for \
               the supervisor to give it a seat"
            ),
          )
          .await;

          return Ok(Relocated::Vacated);
        }
      }
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

// The stage's agent cleared from the job's stage seats and `model` left on it where the row still holds what was
// read, as a move writes them. False where it changed meanwhile.
async fn vacated(
  ground: &Ground,
  id: i64,
  key: &str,
  role: &str,
  model: Option<&str>,
) -> Result<bool, String> {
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
  seat.model = model.map(str::to_owned);
  config.named.remove(key);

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
