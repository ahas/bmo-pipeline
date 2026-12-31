use super::identity::{orderer_has_road, orderer_of_job, seat_runs, worker_node};
use super::seats::kept_seat;
use super::stages::{
  Settled, StageSeats, WaitEnd, WaitFor, agent_unnamed, granted, role_seat_stood, same_files_waited,
  stage_standing,
};
use crate::control::gone_seats;
use crate::pipeline_graph;
use agency_server::places::Ground;
use agency_server::repositories::StageSeat;
use agency_server::role_agents::{ItemSeats, RoleAgent};
use policy::job_review::JOB_REVIEW;
use sea_orm::QueryResult;
use store::{one, run};

const IMPLEMENTATION: &str = "implementation";

fn stage_count(id: i64, row: &QueryResult) -> Result<usize, String> {
  match row.try_get::<Option<String>>("", "review_stages").map_err(|why| why.to_string())? {
    Some(text) => serde_json::from_str::<Vec<String>>(&text)
      .map(|stages| stages.len())
      .map_err(|why| format!("job {id}: its review_stages could not be read: {why}")),
    None => Ok(0),
  }
}

/// The first implementation waits for an earlier job changing the same files, before any seat is asked for.
async fn files_awaited(
  ground: &Ground,
  row: &QueryResult,
  id: i64,
  item: i64,
  key: &str,
  config: &StageSeats,
) -> Result<Option<Settled>, String> {
  if key != IMPLEMENTATION {
    return Ok(None);
  }

  let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
  let node = worker_node(ground, &worker).await.map_err(|why| why.detail)?;
  let role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
  let wait = WaitFor {
    id,
    item,
    key,
    role: &role,
    model: None,
    config,
    node: node.as_deref(),
  };

  same_files_waited(ground, wait).await
}

pub(super) async fn settle_stage_seat(ground: &Ground, id: i64) -> Result<Settled, String> {
  let row = one(
    &ground.db,
    r#"SELECT "review_stage", "review_stages", "stage_seats", "item_id", "item_agent", "item_model", "role",
         "worker_name", "review_nodes"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(Settled::Done(false)) };
  let current_agent: Option<String> = row.try_get("", "item_agent").map_err(|why| why.to_string())?;
  let stage: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
  let Some(stage) = stage else {
    return Ok(Settled::Done(gone_seats::item_agent_left(ground, id, current_agent.as_deref()).await?));
  };
  let item: i64 = row.try_get("", "item_id").map_err(|why| why.to_string())?;
  let kept: Option<String> = row.try_get("", "stage_seats").map_err(|why| why.to_string())?;
  let Some(config) = StageSeats::read(id, kept.as_deref())? else {
    return Ok(Settled::Done(gone_seats::item_agent_left(ground, id, current_agent.as_deref()).await?));
  };
  let count = stage_count(id, &row)?;
  let nodes = row.try_get("", "review_nodes").map_err(|why| why.to_string())?;
  let pipeline = crate::job_review::pipeline_kept(nodes).map_err(|why| format!("job {id}: {why}"))?;
  // A stage that runs no send of its own, a tool node, has no seat to settle; a review or an instruction node that
  // names no agent runs on the seat of the node before it.
  let Some(seat_node) = pipeline_graph::seat_node_at(&pipeline, stage, count) else {
    return Ok(Settled::Done(gone_seats::item_agent_left(ground, id, current_agent.as_deref()).await?));
  };
  let key = seat_node.key.as_str();

  if let Some(settled) = files_awaited(ground, &row, id, item, key, &config).await? {
    return Ok(settled);
  }

  // A stage the launch kept no seat for, a graph installed after it, takes the agent its node names and runs as
  // its node's role where it names none.
  let seat = match config.stages.get(key) {
    Some(seat) => seat.clone(),
    None => {
      let node = seat_node;
      let agent = crate::node_agents::seat_of(ground, &pipeline.name, node, config.account).await?;

      StageSeat {
        agent,
        model: None,
        role: Some(node.agent.clone()).filter(|role| !role.is_empty()),
      }
    }
  };
  let current_model: Option<String> = row.try_get("", "item_model").map_err(|why| why.to_string())?;
  let current_role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
  let role = seat.role.as_deref().unwrap_or(&current_role);

  // A seat the stage names that is gone, an agent deleted or switched off, is moved before anything is judged: the
  // stage goes to a free seat of its role, or waits for its supervisor to give it one (docs/role-agents.md,
  // 「Which agent a run takes」).
  if let Some(name) = seat.agent.as_deref()
    && let Some(settled) = gone_seat_moved(
      ground,
      id,
      key,
      Some(seat_node.agent.as_str()).filter(|role| !role.is_empty()).unwrap_or(role),
      name,
      &config,
    )
    .await?
  {
    return Ok(settled);
  }

  // A model the stage names whose seats of its role are all off is let go before anything is judged: the line would
  // never let a send waiting for it in, so the stage runs as its role, as a stage naming neither does
  // (docs/repositories.md, 「A model no seat runs」).
  let model = match seat.model.as_deref() {
    Some(model)
      if seat.agent.is_none() && !seat_runs(ground, role, config.account, None, model).await? =>
    {
      println!(
        "job {id}: no seat of the {role} role it may take runs {model}, so its stage {key} runs as its role"
      );

      None
    }
    model => model,
  };
  let same = match (&seat.agent, model) {
    (Some(agent), _) => current_agent.as_deref() == Some(agent.as_str()),
    (None, Some(model)) => {
      current_model.as_deref() == Some(model)
        && seat.role.as_deref().is_none_or(|role| role == current_role)
    }
    // A stage naming neither runs as its role: the same role keeps the seat it has, and another role asks for a
    // seat of its own (docs/repositories.md, 「An agent an item names」).
    (None, None) => seat.role.as_deref().is_none_or(|role| role == current_role),
  };

  let settling = Settling {
    id,
    item,
    stage,
    key,
    role,
    model,
    config: &config,
  };

  if same {
    return kept_on_its_seat(ground, &settling, &row, seat.agent.is_some(), current_agent.as_deref()).await;
  }

  // The node the job's checkout stands on, where it stands on one: a run works in that checkout, so a stage's
  // agent must stand where it does (docs/role-agents.md, 「What an agent is」).
  let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
  let node = worker_node(ground, &worker).await.map_err(|why| why.detail)?;
  let orderer = orderer_of_job(ground, id).await?;
  let follow = orderer_has_road(ground, Some(orderer.as_str())).await.map_err(|why| why.detail)?;

  if seat.agent.is_none()
    && role != current_role
    && !role_seat_stood(ground, id, role, &config, follow).await?
  {
    return Ok(Settled::Done(false));
  }

  let chosen = candidate(ground, &settling, seat.agent.as_deref(), node.as_deref(), follow).await?;
  let named = seat.agent.is_some();
  let Some(chosen) = chosen else {
    return match granted(ground, settling.wait(node.as_deref())).await? {
      WaitEnd::CalledOff => Ok(Settled::Done(false)),
      WaitEnd::Named => Ok(Settled::Granted),
    };
  };
  let chosen_role = chosen.role.clone();
  let entry = chosen.road();

  if entry.is_none() && !follow {
    return Err(format!(
      "the agent {} of the {chosen_role} role follows a supervisor's road, and the supervisor that ordered the \
       job names no road, so the job cannot go on at stage {stage} ({key})",
      chosen.name
    ));
  }

  if named
    && let (Some(home), Some(node)) = (chosen.home_node.as_deref(), node.as_deref())
    && home != node
  {
    return Err(format!(
      "the agent {} stands on node {home}, and the job's checkout stands on {node}, so it cannot carry stage \
       {stage} ({key}) in this checkout",
      chosen.name
    ));
  }

  let item_agent = named.then(|| chosen.name.clone());

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = $1, "role" = $2, "item_provider" = $3, "item_model" = $4,
         "standing_road" = NULL WHERE "id" = $5"#,
    vec![
      item_agent.clone().into(),
      chosen_role.clone().into(),
      entry.as_ref().map(|entry| entry.provider.clone()).into(),
      entry.as_ref().map(|entry| entry.model.clone()).into(),
      id.into(),
    ],
  )
  .await
  .map_err(|why| why.to_string())?;

  match item_agent {
    Some(agent) => println!("job {id}: stage {stage} ({key}) runs on the agent {agent}"),
    None => println!("job {id}: stage {stage} ({key}) asks for a free agent of the {chosen_role} role"),
  }

  Ok(Settled::Done(true))
}

// The stage being settled, as the wait for its supervisor reads it.
struct Settling<'a> {
  id: i64,
  item: i64,
  stage: i64,
  key: &'a str,
  role: &'a str,
  model: Option<&'a str>,
  config: &'a StageSeats,
}

impl<'a> Settling<'a> {
  fn wait(&self, node: Option<&'a str>) -> WaitFor<'a> {
    let Self {
      id,
      item,
      key,
      role,
      model,
      config,
      ..
    } = *self;

    WaitFor {
      id,
      item,
      key,
      role,
      model,
      config,
      node,
    }
  }
}

// The stage's named seat moved off where it is gone: what the settling came to, none where the seat stands.
async fn gone_seat_moved(
  ground: &Ground,
  id: i64,
  key: &str,
  role: &str,
  name: &str,
  config: &StageSeats,
) -> Result<Option<Settled>, String> {
  let held = kept_seat(ground, id).await?.and_then(|kept| kept.seat);

  if !gone_seats::is_gone(ground, name, config.account, &config.place, held.as_deref()).await? {
    return Ok(None);
  }

  let gone = gone_seats::Gone {
    id,
    key,
    role,
    name,
    held: held.as_deref(),
  };

  Ok(Some(match gone_seats::relocated(ground, gone).await? {
    gone_seats::Relocated::CalledOff => Settled::Done(false),
    gone_seats::Relocated::Moved(_) | gone_seats::Relocated::Vacated => Settled::Granted,
  }))
}

// A stage whose seat is the one the job's row already names, `named` where the stage names an agent.
async fn kept_on_its_seat(
  ground: &Ground,
  settling: &Settling<'_>,
  row: &QueryResult,
  named: bool,
  current_agent: Option<&str>,
) -> Result<Settled, String> {
  let id = settling.id;

  // A stage naming no agent and holding no seat the line let it in on waits for its supervisor to give it one:
  // the line is never asked for a seat by role or model alone (docs/job-review.md, 「Stages」).
  if !named && kept_seat(ground, id).await?.is_none() {
    let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
    let node = worker_node(ground, &worker).await.map_err(|why| why.detail)?;

    return match granted(ground, settling.wait(node.as_deref())).await? {
      WaitEnd::CalledOff => Ok(Settled::Done(false)),
      WaitEnd::Named => Ok(Settled::Granted),
    };
  }

  // A stage naming no agent keeps no agent on the row between sends: the seat it held is taken up again by the
  // line, never pinned on the row, and one given back while the job waited is the line's to give again.
  if !named && current_agent.is_some() {
    agent_unnamed(&ground.db, id).await?;
  }

  Ok(Settled::Done(true))
}

// The one agent the stage may be pinned to, none where it waits for its supervisor to name one.
async fn candidate(
  ground: &Ground,
  settling: &Settling<'_>,
  named: Option<&str>,
  node: Option<&str>,
  follow: bool,
) -> Result<Option<RoleAgent>, String> {
  let &Settling {
    id,
    stage,
    key,
    role,
    model,
    config,
    ..
  } = settling;
  let seats = agency_server::role_agents::item_seats(
    ground,
    named,
    model,
    role,
    config.account,
    &config.place,
    follow,
  )
  .await
  .map_err(|why| why.detail)?;
  // A stage that names no agent is not pinned to one here: the candidates only show that a seat of its role and
  // road stands, and the stage waits for its supervisor to name its agent (docs/job-review.md, 「Stages」).
  Ok(match seats {
    Ok(ItemSeats::Named(agent)) => Some((*agent).into_agent()),
    Ok(ItemSeats::Model { candidates, .. }) if !candidates.is_empty() => {
      stage_standing(candidates, node, role, follow, stage, key)?;

      None
    }
    Ok(ItemSeats::Model { model, .. }) => {
      let agents = agency_server::role_agents::listing(&ground.db, role).await.map_err(|why| why.detail)?;
      let called = format!("Job#{id}");

      return Err(policy::fill_marks(
        &JOB_REVIEW.no_candidate,
        &[("item", &called), ("model", &model), ("role", role), ("agents", &agents)],
      ));
    }
    // A stage naming neither agent nor model shows the seats of its role, and waits for its supervisor.
    Ok(ItemSeats::Role { candidates }) if !candidates.is_empty() => {
      stage_standing(candidates, node, role, follow, stage, key)?;

      None
    }
    Ok(ItemSeats::Role { .. }) => {
      let agents = agency_server::role_agents::listing(&ground.db, role).await.map_err(|why| why.detail)?;
      let called = format!("Job#{id}");

      return Err(policy::fill_marks(
        &JOB_REVIEW.agent_unnamed,
        &[("item", &called), ("role", role), ("agents", &agents)],
      ));
    }
    Err(unseated) => {
      let called = format!("Job#{id}");

      return Err(unseated.refusal(&called).map(|(_, sentence)| sentence).unwrap_or_else(|| {
        format!("the stage {stage} ({key}) names no agent and no model, so the job cannot go on")
      }));
    }
  })
}
