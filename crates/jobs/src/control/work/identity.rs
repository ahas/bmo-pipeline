use super::carry::Carried;
use super::seats::{item_account, named_agent_account};
use super::stages::stage_seats_of;
use crate::watches::queue_idle::account_of;
use agency_server::agent_roles::AgentRole;
use agency_server::places::Ground;
use agency_server::repositories::Pin;
use agency_server::role_agents::{RoleAgent, Taker};
use serde_json::Value;
use store::one;

// The roads of the seats the line may let a stage naming no agent in on, every seat's first before any's second:
// those of the job's account, standing where its checkout does and open to its place, so no other owner's login
// is walked (docs/role-agents.md, 「An agent's roads」).
pub(super) async fn unnamed_roads(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<Vec<agency_server::order::Entry>, String> {
  let (held, seats) = unnamed_seats(ground, job, role).await?;

  Ok(held.map(|held| held.seated(seats, &[]).order.entries).unwrap_or_default())
}

// The role a stage naming no agent runs as, with the seats of it the line may let the job in on.
pub(super) async fn unnamed_seats(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<(Option<AgentRole>, Vec<RoleAgent>), String> {
  let role = role.unwrap_or_else(|| agency_server::agent_roles::job_role());
  let Some(held) = agency_server::agent_roles::named(&ground.db, role).await.map_err(|why| why.detail)?
  else {
    return Ok((None, vec![]));
  };
  let seats = held.seats_for(&job_taker(ground, job).await?);

  Ok((Some(held), seats))
}

/// Whom a job is taken for, which says the seats of its role it may be let in on: the owner of the seat it runs on,
/// else its launch's account or its holder's, the node its checkout stands on and the place its stages serve
/// (docs/role-agents.md, 「Which agent a run takes」).
pub(super) async fn job_taker(ground: &Ground, job: &Carried<'_>) -> Result<Taker, String> {
  let place = stage_seats_of(ground, job.id).await?.map(|config| config.place);
  let account = match job.agent(ground).await {
    Some(name) => named_agent_account(&ground.db, &name).await?,
    None => None,
  };
  let account = match account {
    Some(account) => Some(account),
    None => item_account(ground, job.id, job.holder).await?,
  };

  Ok(Taker {
    account,
    node: worker_node(ground, job.worker).await.map_err(|why| why.detail)?,
    place: place.unwrap_or_else(|| agency_server::queue::GLOBAL_PLACE.to_owned()),
  })
}

/// The node a checkout stands on, none where it stands on this machine.
pub(super) async fn worker_node(
  ground: &Ground,
  worker: &str,
) -> Result<Option<String>, agency_server::Refusal> {
  Ok(
    agency_server::queue::workers::worker_row(&ground.db, worker)
      .await?
      .and_then(|worker| worker.node)
      .filter(|node| !node.trim().is_empty()),
  )
}

/// Whom a job's runs are for, whose logins alone its roads walk (docs/supply.md, 「Who owns a login」): the owner of the
/// seat it runs on, else the account its launch was for, else the account or the unit its holder, the supervisor or
/// the seat that holds it, acts for; nobody's where none names an owner. A person's job walks the logins their supply reaches as the run's own start
/// walks them: their own, or their organisation's where their own carry none and their order takes the organisation's
/// (docs/supply.md, 「Organisation supply」).
pub(super) async fn job_carrying(
  ground: &Ground,
  send: &Carried<'_>,
) -> agency_server::control::claude_accounts::Carrying {
  use agency_server::control::claude_accounts::Carrying;

  let (job, holder) = (send.id, send.holder);
  let seat = match send.agent(ground).await {
    Some(name) => agency_server::role_agents::carrying_of(&ground.db, &name).await,
    None => Carrying::Nobody,
  };
  let seat = match seat {
    Carrying::Nobody => Carrying::from(launch_account(ground, job).await.ok().flatten()),
    owned => owned,
  };

  match carrying_or_holder(ground, seat, holder).await {
    Carrying::Own(account) => {
      let agent = send.agent(ground).await.unwrap_or_default();

      agency_server::supply::judged_logins(ground, account, &agent, agency_server::supply::Kind::Job, job)
        .await
        .unwrap_or(Carrying::Own(account))
    }
    other => other,
  }
}

/// A seat's owner's logins, or its holder's where the seat names no owner.
pub(super) async fn carrying_or_holder(
  ground: &Ground,
  seat: agency_server::control::claude_accounts::Carrying,
  holder: &str,
) -> agency_server::control::claude_accounts::Carrying {
  match seat {
    agency_server::control::claude_accounts::Carrying::Nobody => {
      agency_server::role_agents::carrying_of(&ground.db, holder).await
    }
    owned => owned,
  }
}

/// The agent a job's item names, as its row keeps it from the launch (docs/repositories.md, 「An agent an item
/// names」); none where its item named none.
pub async fn item_agent_of_job(ground: &Ground, id: i64) -> Option<String> {
  one(&ground.db, r#"SELECT "item_agent" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<String>>("", "item_agent")
    .ok()
    .flatten()
    .filter(|name| !name.is_empty())
}

/// The supervisor a launch keeps as its job's orderer: the one `item`'s `ordered-by` label names, else the
/// supervisor of the account the item is for, its `requesterName` where that one is the account's. The account
/// and the name are read from the job service's `held` item, from `item` only where there is none.
pub(super) async fn launch_orderer(
  ground: &Ground,
  item: &Value,
  held: Option<&Value>,
) -> Result<Option<String>, store::Fault> {
  if let Some(named) = agency_server::queue::orderer::ordered_by_of(item) {
    return Ok(Some(named));
  }

  let read = held.unwrap_or(item);
  let Some(account) = account_of(read) else {
    return Ok(None);
  };
  let requester = read["requesterName"].as_str().map(str::trim).filter(|name| !name.is_empty());

  Ok(
    agency_server::supervisors::of_account(&ground.db, account, requester)
      .await?
      .map(|supervisor| supervisor.name),
  )
}

/// The supervisor a job works for: the one its launch kept as its orderer, or its launcher where it kept none
/// (docs/agent-ownership.md, 「What the supervisor's row carries」). The launcher is not the orderer: a
/// launch the ordered take carried out names the seat it ran on as its holder
/// (docs/agent-control.md, 「A free seat asks for the top item of its place」).
pub async fn orderer_of_job(ground: &Ground, id: i64) -> Result<String, String> {
  let orderer = agency_server::job_facts::ORDERER_SQL;
  let row = one(
    &ground.db,
    &format!(r#"SELECT {orderer} AS "orderer" FROM "jobs" j WHERE j."id" = $1"#),
    vec![id.into()],
  )
  .await
  .map_err(|why| format!("job {id}: its orderer could not be read: {why}"))?
  .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let orderer = row
    .try_get::<Option<String>>("", "orderer")
    .map_err(|why| format!("job {id}: its orderer could not be read: {why}"))?;

  Ok(orderer.map(|orderer| orderer.trim().to_owned()).unwrap_or_default())
}

/// Whether the supervisor that ordered a job names a road of its own: a stage's agent that names no road follows
/// the road of the supervisor that asks the job (docs/role-agents.md, 「An agent that follows its asker」).
pub(crate) async fn orderer_has_road(ground: &Ground, orderer: Option<&str>) -> Result<bool, store::Fault> {
  let Some(orderer) = orderer.map(str::trim).filter(|orderer| !orderer.is_empty()) else {
    return Ok(false);
  };

  Ok(
    agency_server::supervisors::named(&ground.db, orderer)
      .await?
      .and_then(|supervisor| supervisor.road())
      .is_some(),
  )
}

/// The model a job's send goes out on as its row keeps it — its item's, or the one a stage of it was let in on —
/// where a seat the job may take runs it; none where it names none, or where no such seat does, the send then
/// going out as its role on the roads of the role's seats (docs/repositories.md, 「A model no seat runs」).
pub(super) async fn taken_model(ground: &Ground, id: i64, role: &str) -> Result<Option<Pin>, String> {
  let Some(pin) = item_model_of_job(ground, id).await? else {
    return Ok(None);
  };
  let account = launch_account(ground, id).await?;

  if seat_runs(ground, role, account, Some(&pin.provider), &pin.model).await? {
    return Ok(Some(pin));
  }

  println!(
    "job {id}: no seat of the {role} role it may take runs {} {}, so its send goes out as its role",
    pin.provider, pin.model
  );

  Ok(None)
}

/// Whether the role's seats still run this model for a job: true where no agent of the role stands on it at all,
/// the model then walked as it is named, and otherwise only where one the job may take does — switched on, at
/// work rather than at rest, of the account the job's launch was for — or one that follows its asker. A role the
/// register holds none of is taken to run it (docs/repositories.md, 「A model no seat runs」); a role that cannot
/// be read is an error naming it.
pub(super) async fn seat_runs(
  ground: &Ground,
  role: &str,
  account: Option<i64>,
  provider: Option<&str>,
  model: &str,
) -> Result<bool, String> {
  let Some(held) = agency_server::agent_roles::named(&ground.db, role)
    .await
    .map_err(|why| format!("the {role} role could not be read: {}", why.detail))?
  else {
    return Ok(true);
  };
  let on_it = |agent: &agency_server::role_agents::RoleAgent| {
    agent
      .roads()
      .iter()
      .any(|road| road.model == model && provider.is_none_or(|provider| road.provider == provider))
  };

  if !held.agents.iter().any(on_it) {
    return Ok(true);
  }

  Ok(held.agents.iter().any(|agent| {
    agent.enabled
      && !agent.rest
      && account.is_none_or(|account| agent.owner_account.is_none_or(|owner| owner == account))
      && (agent.entry().is_none() || on_it(agent))
  }))
}

/// The account a job's launch was for, as its stage seats keep it; none where they keep none, an error where the
/// job or its stage seats cannot be read.
pub(super) async fn launch_account(ground: &Ground, id: i64) -> Result<Option<i64>, String> {
  Ok(stage_seats_of(ground, id).await?.and_then(|config| config.account))
}

/// The account a job's runs are paid for: the one its launch was for, which stays with the job after the seat that
/// started it is deleted, and only where its stage seats keep none, the one its holder acts for.
pub(crate) async fn job_account(ground: &Ground, id: i64, holder: &str) -> Result<Option<i64>, String> {
  if let Some(account) = launch_account(ground, id).await? {
    return Ok(Some(account));
  }

  agency_server::supply::payer_of(ground, holder).await.map_err(|why| why.detail)
}

/// The model a job's item names, as its row keeps it from the launch (docs/repositories.md, 「A model an item
/// names」); none where its item named none, an error where the row cannot be read.
pub async fn item_model_of_job(ground: &Ground, id: i64) -> Result<Option<Pin>, String> {
  let fault = |why: &dyn std::fmt::Display| format!("job {id}: its item's model could not be read: {why}");
  let row = one(
    &ground.db,
    r#"SELECT "item_provider", "item_model" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| fault(&why))?
  .ok_or_else(|| format!("job {id}: the store holds no such job"))?;

  Ok(Pin::of_parts(
    row.try_get::<Option<String>>("", "item_provider").map_err(|why| fault(&why))?,
    row.try_get::<Option<String>>("", "item_model").map_err(|why| fault(&why))?,
  ))
}
