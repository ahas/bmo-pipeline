use super::hold::{called_off, hold_job, stop_asked};
use super::identity::worker_node;
use super::row::noted_line;
use super::seats::{SLOT_ASK_EVERY, job_held, kept_seat};
use super::settle::settle_stage_seat;
use crate::control::gone_seats;
use crate::pipeline_graph;
use crate::queue::stage_waits::{self, StageWait};
use crate::seats;
use agency_server::control::Refused;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::repositories::{AGENT_LABEL, StageSeat, named_by, stage_agent_label};
use agency_server::role_agents::ItemSeats;
use policy::job_handoff::JOB_HANDOFF;
use policy::job_review::{Node, Pipeline};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use store::{all, one, run};

pub(in crate::control) async fn stage_seats_of(
  ground: &Ground,
  id: i64,
) -> Result<Option<StageSeats>, String> {
  let row = one(&ground.db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| format!("job {id}: its stage seats could not be read: {why}"))?
    .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let kept = row
    .try_get::<Option<String>>("", "stage_seats")
    .map_err(|why| format!("job {id}: its stage seats could not be read: {why}"))?;

  StageSeats::read(id, kept.as_deref())
}

/// The agents live jobs are promised by the seat their current stage names: each live job whose current stage's
/// seat names an agent the job holds no active slot request on. The queue's take asks neither an item nor a stage
/// of any seat promised here, so a seat a supervisor gave a job by moving its stage goes to that job across a
/// restart (docs/job-review.md, 「A stage moved to another seat」). A job held waiting for a road or a supply,
/// and a job parked on its owner's question, gave its seat back and is promised none.
pub(crate) async fn promised_seats(ground: &Ground) -> Result<BTreeSet<String>, String> {
  let rows = all(
    &ground.db,
    &format!(
      r#"SELECT "id", "review_stage", "review_stages", "review_nodes", "stage_seats"
         FROM "jobs" WHERE "state" IN {}
           AND NOT ("state" = 'reviewing' AND "review_parked")
           AND "held_kind" IS DISTINCT FROM '{}' AND "held_kind" IS DISTINCT FROM '{}'"#,
      agency_server::job_facts::LIVE,
      agency_server::job_hold::ROAD,
      agency_server::job_hold::SUPPLY
    ),
    vec![],
  )
  .await
  .map_err(|why| format!("the promised seats could not be read: {}", why.detail))?;
  let mut promised = BTreeSet::new();
  let waiting_for_files: BTreeSet<i64> = stage_waits::every(&ground.db)
    .await?
    .into_iter()
    .filter(|wait| wait.files.is_some())
    .map(|wait| wait.job)
    .collect();

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;

    if waiting_for_files.contains(&id) {
      continue;
    }

    let kept: Option<String> = row.try_get("", "stage_seats").map_err(|why| why.to_string())?;
    let Some(config) = StageSeats::read(id, kept.as_deref())? else { continue };
    let under: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
    let plan: Vec<String> = row
      .try_get::<Option<String>>("", "review_stages")
      .ok()
      .flatten()
      .and_then(|text| serde_json::from_str(&text).ok())
      .unwrap_or_default();
    let pipeline =
      crate::job_review::pipeline_kept(row.try_get("", "review_nodes").map_err(|why| why.to_string())?)
        .map_err(|why| format!("job {id}: {why}"))?;
    let total = i64::try_from(plan.len().max(pipeline.node.len())).unwrap_or_default();
    let at_report = under.is_none() && !plan.is_empty();

    if at_report {
      continue;
    }

    let current = under.unwrap_or(1);
    let Some(node) =
      pipeline_graph::seat_node_at(&pipeline, current, usize::try_from(total).unwrap_or_default())
    else {
      continue;
    };
    let Some(agent) = config.stages.get(&node.key).and_then(|seat| seat.agent.clone()) else {
      continue;
    };
    let on = kept_seat(ground, id).await?.and_then(|held| held.seat.or(held.agent_wanted));

    if on.as_deref() != Some(agent.as_str()) {
      promised.insert(agent);
    }
  }

  Ok(promised)
}

/// What every stage of a job's plan names for its seat, and the place and account its launch was for: kept on the
/// job as its launch read the item, so a stage's send resolves the same seat after a restart
/// (docs/repositories.md, 「An agent an item names」).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(in crate::control) struct StageSeats {
  /// The place the item stood in, whose seats a candidate taken for a model belongs to.
  pub(in crate::control) place: String,
  /// The account the launch was for, none for the deployment's own.
  pub(in crate::control) account: Option<i64>,
  /// Each stage's seat by its key.
  pub(in crate::control) stages: BTreeMap<String, StageSeat>,
  /// The keys of the stages whose agent a person or the supervisor chose.
  #[serde(default)]
  pub(in crate::control) named: BTreeSet<String>,
}

/// What tells an agent chosen for a stage from one the system wrote: who holds the launch, the item as the job
/// service holds it, and what the item's job before this one kept.
pub(super) struct Naming<'a> {
  pub(super) holder: &'a str,
  pub(super) held: Option<&'a Value>,
  pub(super) before: Option<StageSeats>,
}

impl<'a> Naming<'a> {
  /// With what the item's latest job kept of its stages' seats, none where the item had no job or that one kept
  /// none.
  pub(super) async fn read(
    db: &sea_orm::DatabaseConnection,
    item_id: i64,
    holder: &'a str,
    held: Option<&'a Value>,
  ) -> Result<Self, Refused> {
    let row = one(
      db,
      r#"SELECT "id", "stage_seats" FROM "jobs" WHERE "item_id" = $1 ORDER BY "id" DESC LIMIT 1"#,
      vec![item_id.into()],
    )
    .await?;
    let before = match row {
      Some(row) => {
        let kept: Option<String> = row.try_get("", "stage_seats")?;

        StageSeats::read(row.try_get("", "id")?, kept.as_deref()).map_err(Refused::failed)?
      }
      None => None,
    };

    Ok(Self {
      holder,
      held,
      before,
    })
  }

  // Whether `agent`, which the launch's item or the node `node_agent` names for the stage `key`, was chosen. A
  // stage's label repeating what the job before held unchosen is that job's own writing, and an `agent` label
  // naming the holder that the item itself does not carry is the queue's.
  fn chose(&self, labels: &Value, key: &str, agent: &str, node_agent: Option<&String>) -> bool {
    if named_by(labels, &stage_agent_label(key)).is_some() {
      return !self.before.as_ref().is_some_and(|before| {
        let held = before.stages.get(key).and_then(|seat| seat.agent.as_deref());

        held == Some(agent) && !before.named.contains(key)
      });
    }

    node_agent.is_some_and(|named| named == agent)
      || agent != self.holder
      || self.held.is_none_or(|item| named_by(&item["labels"], AGENT_LABEL) == Some(agent))
  }
}

impl StageSeats {
  /// What the item's labels name for every stage of the plan, the stage's own labels over the item's own: the
  /// item's own `agent` and `model` name the stage the job starts at alone, the first, or the stage `takes` names
  /// of a plan so long, and every other stage runs as its role. A stage whose labels name neither an agent nor a
  /// model takes the agent its node names, from `agents` by node key (docs/job-review.md, 「Stages」).
  pub(super) fn of(
    pipeline: &Pipeline,
    item: &Value,
    account: Option<i64>,
    agents: &BTreeMap<String, String>,
    takes: Option<(i64, usize)>,
    naming: &Naming<'_>,
  ) -> Self {
    let labels = &item["labels"];
    let place = item["queueName"]
      .as_str()
      .filter(|place| !place.is_empty())
      .unwrap_or(agency_server::queue::GLOBAL_PLACE)
      .to_owned();
    let (stage, count) = takes.unwrap_or((1, 1));
    let first = pipeline_graph::node_at(pipeline, stage, count).map(|node| node.key.as_str());
    let mut named = BTreeSet::new();
    let stages = pipeline
      .node
      .iter()
      .map(|node| {
        let mut seat = agency_server::repositories::stage_seat(
          labels,
          &node.key,
          &node.agent,
          first == Some(node.key.as_str()),
        );

        if seat.agent.is_none() && seat.model.is_none() {
          seat.agent = agents.get(&node.key).cloned();
        }

        if let Some(agent) = &seat.agent
          && naming.chose(labels, &node.key, agent, agents.get(&node.key))
        {
          named.insert(node.key.clone());
        }

        (node.key.clone(), seat)
      })
      .collect();

    Self {
      place,
      account,
      stages,
      named,
    }
  }

  /// The seat the plan's first stage names; the item's own where the plan names no stage.
  pub(super) fn first(&self, pipeline: &Pipeline, item: &Value, role: &str) -> StageSeat {
    pipeline_graph::seat_node_at(pipeline, 1, 1)
      .and_then(|node| self.stages.get(&node.key).cloned())
      .unwrap_or_else(|| agency_server::repositories::stage_seat(&item["labels"], "", role, true))
  }

  /// What the stage at `stage`, counted from 1, of a plan of `count` stages names for its seat: the seat of the node
  /// whose seat its sends run on, so every part's implementation runs as the implementation's seat, a review as the
  /// seat of the node it examines and the verification as the verification's (docs/job-review.md, 「Parts」).
  pub(super) fn at<'a>(
    &'a self,
    pipeline: &'a Pipeline,
    stage: i64,
    count: usize,
  ) -> Option<(&'a str, &'a StageSeat)> {
    let key = pipeline_graph::seat_node_at(pipeline, stage, count)?.key.as_str();

    self.stages.get(key).map(|seat| (key, seat))
  }

  /// What the job's row keeps, none where it keeps none; text that cannot be read is an error naming the job and
  /// the column.
  pub(in crate::control) fn read(id: i64, text: Option<&str>) -> Result<Option<Self>, String> {
    text
      .map(|text| {
        serde_json::from_str(text)
          .map_err(|why| format!("job {id}: its stage_seats could not be read: {why}"))
      })
      .transpose()
  }
}

/// The seat the stage under way names, settled before its send goes out: an agent it names is written on the row
/// where the row does not already run on it, and a model it names settles the road (docs/repositories.md,
/// 「An agent an item names」). A stage naming no agent does not ask the line for one by its role or model alone:
/// it waits for the supervisor to give it a seat (`granted`), and once an agent stands named on its seat the stage
/// is settled again from the start. The seat of the stage before is given back as the send asks for this one. A
/// stage the row keeps no seats for, or one whose role or road the row already holds, changes nothing. False where
/// the job should not go on; the reason it cannot is its error.
pub(super) async fn stage_seat(ground: &Ground, id: i64) -> Result<bool, String> {
  loop {
    match settle_stage_seat(ground, id).await? {
      Settled::Done(go_on) => return Ok(go_on),
      Settled::Granted => {}
    }
  }
}

// What one settling of a stage's seat came to: the job goes on (`true`) or stops (`false`), or the supervisor gave
// the stage an agent and the stage is settled again from the start.
pub(super) enum Settled {
  Done(bool),
  Granted,
}

// What a stage waited for its supervisor came to: the job went no further, or the stage now names an agent.
pub(super) enum WaitEnd {
  CalledOff,
  Named,
}

// The stage waiting for its supervisor to give it a seat.
pub(super) struct WaitFor<'a> {
  pub(super) id: i64,
  pub(super) item: i64,
  pub(super) key: &'a str,
  pub(super) role: &'a str,
  pub(super) model: Option<&'a str>,
  pub(super) config: &'a StageSeats,
  pub(super) node: Option<&'a str>,
}

// The job's row naming no agent for the stage it stands at.
pub(super) async fn agent_unnamed(db: &sea_orm::DatabaseConnection, id: i64) -> Result<(), String> {
  run(db, r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1"#, vec![id.into()])
    .await
    .map(drop)
    .map_err(|why| why.to_string())
}

// A wait for the supervisor to name a seat written, and the job held at that seat with its note.
async fn held_for_a_named_seat(ground: &Ground, record: &StageWait) -> Result<(), String> {
  stage_waits::write_again(&ground.db, record).await?;

  let why = format!("stage {} waits for the supervisor to give it a seat", record.key);
  let hold =
    agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, &record.role, why.clone());

  hold_job(ground, record.job, Some(hold), false).await;
  noted_line(ground, record.job, &format!("Waiting: {why}")).await;

  Ok(())
}

// A stage naming no agent waits for its supervisor to give it a seat rather than asking the line for one by its
// role or model alone (docs/job-review.md, 「Stages」): the seat the stage before held is given back, no agent
// stands on the row, the wait is kept as a `StageWait` and the job is held at its seat, and the job looks again
// until the stage's seat names an agent, the job was called off, or the job ended while it waited. `Named` where
// the stage now names an agent, whose seat the caller settles again from the start; `CalledOff` where the job
// goes no further.
pub(super) async fn granted(ground: &Ground, wait: WaitFor<'_>) -> Result<WaitEnd, String> {
  let WaitFor {
    id,
    item,
    key,
    role,
    model,
    config,
    node,
  } = wait;
  let mut waits = false;

  loop {
    if !waits {
      waits = true;

      if let Some(kept) = kept_seat(ground, id).await? {
        seats::of(ground)
          .give_back(&kept.token, "released: its stage waits for the supervisor to name its seat")
          .await?;
      }

      agent_unnamed(&ground.db, id).await?;

      let record = StageWait {
        job: id,
        item,
        key: key.to_owned(),
        role: role.to_owned(),
        model: model.map(str::to_owned),
        place: config.place.clone(),
        account: config.account,
        node: node.map(str::to_owned),
        since: now_ms(),
        ..Default::default()
      };
      held_for_a_named_seat(ground, &record).await?;
    }

    if called_off(ground, id).await {
      stage_waits::forget(&ground.db, id, key).await?;

      return Ok(WaitEnd::CalledOff);
    }

    if stage_seats_of(ground, id)
      .await?
      .and_then(|config| config.stages.get(key).cloned())
      .and_then(|seat| seat.agent)
      .is_some()
    {
      stage_waits::forget(&ground.db, id, key).await?;

      // A wait written before agency restarted ends here too.
      if job_held(ground, id).await {
        hold_job(ground, id, None, false).await;
      }

      return Ok(WaitEnd::Named);
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

// A first implementation waiting for an earlier job that changes the same files to be merged: the seat the stage
// before held is given back and the job is held at its seat with what it waits for, until the queue's minute pass
// finds the files free. The job's checkouts are then brought forward to their remote's main, and the stage is
// settled from the start. None where it waits for nothing.
pub(super) async fn same_files_waited(
  ground: &Ground,
  wait: WaitFor<'_>,
) -> Result<Option<Settled>, String> {
  let WaitFor {
    id,
    item,
    key,
    role,
    model,
    config,
    node,
  } = wait;

  if stage_waits::read(&ground.db, id, key).await?.is_none_or(|kept| kept.files.is_none()) {
    let record = StageWait {
      job: id,
      item,
      key: key.to_owned(),
      role: role.to_owned(),
      model: model.map(str::to_owned),
      place: config.place.clone(),
      account: config.account,
      node: node.map(str::to_owned),
      since: now_ms(),
      ..Default::default()
    };

    if !crate::same_files::stage_gate(ground, record).await? {
      return Ok(None);
    }
  }

  if let Some(kept) = kept_seat(ground, id).await? {
    seats::of(ground)
      .give_back(&kept.token, "released: its stage waits for an earlier job to merge the same files")
      .await?;
  }

  agent_unnamed(&ground.db, id).await?;

  let mut said = String::new();

  loop {
    if called_off(ground, id).await {
      stage_waits::forget(&ground.db, id, key).await?;

      return Ok(Some(Settled::Done(false)));
    }

    let Some(files) = stage_waits::read(&ground.db, id, key).await?.and_then(|kept| kept.files) else {
      break;
    };

    if files.is_empty() {
      brought_up(ground, id).await?;
      stage_waits::forget(&ground.db, id, key).await?;

      break;
    }

    let words = crate::same_files::words(&files);

    if words != said {
      let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, role, words.clone());

      hold_job(ground, id, Some(hold), false).await;
      noted_line(ground, id, &format!("Waiting: stage {key} {words}")).await;
      said = words;
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }

  if job_held(ground, id).await {
    hold_job(ground, id, None, false).await;
  }

  Ok(Some(Settled::Granted))
}

// The job's checkouts brought to their remote's main, which holds what it waited for; one that cannot be is said
// on the job, which starts where it stands.
async fn brought_up(ground: &Ground, id: i64) -> Result<(), String> {
  let row = one(&ground.db, r#"SELECT "assignment_id" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(()) };
  let assignment: i64 = row.try_get("", "assignment_id").map_err(|why| why.to_string())?;

  for (repository, why) in crate::job_review::brought_to_main(&ground.db, id, assignment).await {
    let line = format!("{repository} was not brought forward to main, and starts where it stands: {why}");

    eprintln!("job {id}: {line}");
    noted_line(ground, id, &line).await;
  }

  Ok(())
}

// The agent each node of `pipeline` runs on for `account`, by node key: the one its reference names or the seat given
// of the declaration it holds. A node that names none is left out.
pub(super) async fn node_seats_of(
  ground: &Ground,
  pipeline: &Pipeline,
  account: Option<i64>,
) -> Result<BTreeMap<String, String>, String> {
  let mut agents = BTreeMap::new();

  for node in &pipeline.node {
    if let Some(agent) = crate::node_agents::seat_of(ground, &pipeline.name, node, account).await? {
      agents.insert(node.key.clone(), agent);
    }
  }

  Ok(agents)
}

// The agent a branch's node runs on: the seat the launch kept for it, else the one its node names now.
pub(crate) async fn branch_agent(
  ground: &Ground,
  id: i64,
  pipeline: &Pipeline,
  node: &policy::job_review::Node,
) -> Result<Option<String>, String> {
  let config = stage_seats_of(ground, id).await?;

  match config
    .as_ref()
    .and_then(|config| config.stages.get(&node.key).map(|seat| (config, seat)))
  {
    Some((config, seat)) => {
      let Some(name) = seat.agent.as_deref() else { return Ok(None) };
      let held = match crate::job_branches::seat_of(&ground.db, id, &node.key).await? {
        Some(token) => seats::of(ground).read(&token).await?.filter(|kept| kept.state == "active"),
        None => None,
      }
      .and_then(|kept| kept.seat);

      if !gone_seats::is_gone(ground, name, config.account, &config.place, held.as_deref()).await? {
        return Ok(Some(name.to_owned()));
      }

      let gone = gone_seats::Gone {
        id,
        key: &node.key,
        role: &node.agent,
        name,
        held: held.as_deref(),
      };

      Ok(match gone_seats::relocated(ground, gone).await? {
        gone_seats::Relocated::Moved(agent) => Some(agent),
        gone_seats::Relocated::Vacated | gone_seats::Relocated::CalledOff => None,
      })
    }
    None => {
      crate::node_agents::seat_of(ground, &pipeline.name, node, config.and_then(|config| config.account))
        .await
    }
  }
}

/// A branch naming no agent waits for its supervisor to give it a seat, as a stage does: its wait is kept under the
/// job and the branch's node key, the job is held at its seat, and the wait looks until the branch's seat names
/// an agent, the job was stopped, or the branch was stopped (docs/job-review.md, 「Stages」). `Some` is the agent
/// the branch then goes out on; none where the branch goes no further.
pub(crate) async fn wait_for_branch_seat(
  ground: &Ground,
  id: i64,
  node: &Node,
) -> Result<Option<String>, String> {
  let key = node.key.as_str();
  let mut waits = false;

  loop {
    if !waits {
      waits = true;

      let row = one(
        &ground.db,
        r#"SELECT "item_id", "worker_name" FROM "jobs" WHERE "id" = $1"#,
        vec![id.into()],
      )
      .await
      .map_err(|why| why.to_string())?;
      let Some(row) = row else { return Ok(None) };
      let item: i64 = row.try_get("", "item_id").map_err(|why| why.to_string())?;
      let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
      let node_name = worker_node(ground, &worker).await.map_err(|why| why.detail)?;
      let config = stage_seats_of(ground, id).await?;
      let place = config
        .as_ref()
        .map(|config| config.place.clone())
        .unwrap_or_else(|| agency_server::queue::GLOBAL_PLACE.to_owned());
      let account = config.as_ref().and_then(|config| config.account);
      let model = config
        .as_ref()
        .and_then(|config| config.stages.get(key))
        .and_then(|seat| seat.model.clone());
      let record = StageWait {
        job: id,
        item,
        key: key.to_owned(),
        role: node.agent.clone(),
        model,
        place,
        account,
        node: node_name,
        since: now_ms(),
        ..Default::default()
      };

      held_for_a_named_seat(ground, &record).await?;
    }

    if stop_asked(ground, id).await || crate::job_branches::stopped(id, key) {
      stage_waits::forget(&ground.db, id, key).await?;
      release_branch_hold(ground, id, key).await;

      return Ok(None);
    }

    if let Some(agent) = stage_seats_of(ground, id)
      .await?
      .and_then(|config| config.stages.get(key).cloned())
      .and_then(|seat| seat.agent)
    {
      stage_waits::forget(&ground.db, id, key).await?;
      release_branch_hold(ground, id, key).await;

      return Ok(Some(agent));
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

// A branch's seat hold let go once no other stage of the job still waits: another branch of the fork keeps the
// job held until it too has its seat or stops.
async fn release_branch_hold(ground: &Ground, id: i64, key: &str) {
  let others = stage_waits::every(&ground.db)
    .await
    .map(|waits| waits.into_iter().any(|wait| wait.job == id && wait.key != key))
    .unwrap_or(false);

  if !others && job_held(ground, id).await {
    hold_job(ground, id, None, false).await;
  }
}

// The wait of a stage that names no agent and runs as another role while the job's place holds no seat of that
// role its launch may take (docs/role-slots.md, 「A stage with no seat」): the job gives back the seat of the stage
// before, holds as a seat wait naming the role, and looks again until such a seat stands. False where the job was
// called off while it waited.
pub(super) async fn role_seat_stood(
  ground: &Ground,
  id: i64,
  role: &str,
  config: &StageSeats,
  follow: bool,
) -> Result<bool, String> {
  let mut waits = false;

  loop {
    let seats = agency_server::role_agents::item_seats(
      ground,
      None,
      None,
      role,
      config.account,
      &config.place,
      follow,
    )
    .await
    .map_err(|why| why.detail)?;

    if matches!(seats, Ok(ItemSeats::Role { candidates }) if !candidates.is_empty()) {
      break;
    }

    if !waits {
      waits = true;

      if let Some(kept) = kept_seat(ground, id).await? {
        seats::of(ground)
          .give_back(&kept.token, "released: its next stage runs as another role or agent")
          .await?;
      }

      agent_unnamed(&ground.db, id).await?;

      let why = policy::fill_marks(
        &policy::job_notices::JOB_NOTICES.reasons.why.no_seat,
        &[("queue", &config.place), ("role", role)],
      );
      let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, role, why.clone());

      hold_job(ground, id, Some(hold), true).await;
      noted_line(ground, id, &format!("Waiting: {why}")).await;
    }

    if called_off(ground, id).await {
      return Ok(false);
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }

  // A wait written before agency restarted ends here too.
  if job_held(ground, id).await {
    hold_job(ground, id, None, false).await;
  }

  Ok(true)
}

/// The candidates that stand where the job's checkout does, the rest left to a stage on another node: an agent
/// that names no home stands wherever its run is placed (docs/role-agents.md, 「What an agent is」).
pub(in crate::control) fn standing(
  candidates: Vec<agency_server::role_agents::Seated>,
  node: Option<&str>,
) -> Vec<agency_server::role_agents::RoleAgent> {
  candidates
    .into_iter()
    .filter(|agent| agent.stands_on(node))
    .map(agency_server::role_agents::Seated::into_agent)
    .collect()
}

// The candidates of an unnamed stage that stand where the job's checkout does, or why none of them can carry it.
pub(super) fn stage_standing(
  candidates: Vec<agency_server::role_agents::Seated>,
  node: Option<&str>,
  role: &str,
  follow: bool,
  stage: i64,
  key: &str,
) -> Result<(), String> {
  let standing = standing(candidates, node);

  if standing.is_empty() {
    return Err(no_one_standing(role, node, stage, key));
  }

  if !follow && standing.iter().all(|agent| agent.entry().is_none()) {
    return Err(format!(
      "the agent {} of the {role} role follows a supervisor's road, and the supervisor that ordered the job \
       names no road, so the job cannot go on at stage {stage} ({key})",
      standing[0].name
    ));
  }

  Ok(())
}

// Why a stage naming no agent cannot run: no candidate of its role stands on the node the job's checkout does.
fn no_one_standing(role: &str, node: Option<&str>, stage: i64, key: &str) -> String {
  match node {
    Some(node) => format!(
      "no agent of the {role} role stands on node {node}, where the job's checkout stands, so it cannot carry \
       stage {stage} ({key}) in this checkout"
    ),
    None => format!("the {role} role holds no agent for stage {stage} ({key})"),
  }
}

/// The seat the stage under way runs on, kept on the job under its own number as its send goes out, so a read of
/// the job answers each stage with the seat it ran on rather than with the last seat the job took
/// (docs/job-review.md, 「Stages」). The row already holds that seat: `stage_seat` wrote it, or the launch wrote
/// the first stage's. A job standing at no stage — its final report — keeps nothing new. Answers whether the stage
/// had taken no seat before, which is so for the first send of the stage.
pub(super) async fn stage_taken_of(ground: &Ground, id: i64) -> Result<bool, String> {
  let Some(row) = one(
    &ground.db,
    r#"SELECT "review_stage", "stage_taken", "role", "item_agent", "item_provider", "item_model"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?
  else {
    return Ok(false);
  };
  let Some(stage) = row.try_get::<Option<i64>>("", "review_stage").map_err(|why| why.to_string())? else {
    return Ok(false);
  };
  let kept: Option<String> = row.try_get("", "stage_taken").map_err(|why| why.to_string())?;
  let mut taken: crate::job_review::TakenSeats = match kept.as_deref() {
    Some(text) => serde_json::from_str(text)
      .map_err(|why| format!("job {id}: its stage_taken could not be read: {why}"))?,
    None => crate::job_review::TakenSeats::default(),
  };

  let begun = taken.get(&stage).is_some_and(|seat| seat.begun);
  let session = taken.get(&stage).and_then(|seat| seat.session.clone());
  let first = taken
    .insert(
      stage,
      crate::job_review::TakenSeat {
        begun,
        session,
        role: row.try_get("", "role").map_err(|why| why.to_string())?,
        agent: row.try_get("", "item_agent").map_err(|why| why.to_string())?,
        provider: row.try_get("", "item_provider").map_err(|why| why.to_string())?,
        model: row.try_get("", "item_model").map_err(|why| why.to_string())?,
      },
    )
    .is_none();

  let text = serde_json::to_string(&taken).map_err(|why| why.to_string())?;

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = $2"#,
    vec![text.into(), id.into()],
  )
  .await
  .map(|_| first)
  .map_err(|why| why.to_string())
}

/// How the part the stage under way works stands to the part directly before it (docs/job-review.md, 「Parts」):
/// `moves` where the two work different repositories or ran on different seats, so the session of the part before
/// is not the one to go on in. None where the stage is no part after another with only reviews and tools between.
pub(super) struct Parted {
  pub(super) moves: bool,
}

pub(super) async fn parted(ground: &Ground, id: i64) -> Result<Option<Parted>, String> {
  let standing = crate::job_review::standing(&ground.db, id).await.map_err(|why| why.error)?;
  let Some(stage) = standing.stage else { return Ok(None) };
  let count = standing.stages.len();
  let pipeline = standing.pipeline();
  let Some((before, true)) = pipeline_graph::part_before(&pipeline, stage, count) else {
    return Ok(None);
  };
  let repository = |stage: i64| {
    let part = pipeline_graph::slot_at(&pipeline, stage, count)?.part;

    standing.part_repositories.get(part.checked_sub(1)?)
  };
  let elsewhere = matches!((repository(before), repository(stage)), (Some(was), Some(is)) if was != is);
  let kept = one(&ground.db, r#"SELECT "stage_taken" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.to_string())?
    .and_then(|row| row.try_get::<Option<String>>("", "stage_taken").ok().flatten());
  let taken: crate::job_review::TakenSeats =
    agency_server::job_facts::kept(kept, "stage_taken").map_err(|why| format!("job {id}: {why}"))?;
  let apart = matches!(
    (taken.get(&before), taken.get(&stage)),
    (Some(was), Some(is)) if was.role != is.role || was.agent != is.agent
  );

  Ok(Some(Parted {
    moves: elsewhere || apart,
  }))
}

// The handoff the job's run log composes, noted on the item and put ahead of the words of a part that opens a
// session where the part before left none to ask.
pub(super) async fn log_handoff_ahead(ground: &Ground, id: i64, member: &Value, words: &str) -> String {
  let handoff = crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.no_session).await;

  if let Some(item) = member["itemId"].as_i64() {
    crate::job_handoff::noted(ground, id, item, &handoff).await;
  }

  crate::job_handoff::ahead(&handoff.text, words)
}
