use super::assignments::{assignment, held_item};
use super::carry::peaks_of;
use super::carrying::launch;
use super::identity::{carrying_or_holder, launch_orderer, orderer_has_road, worker_node};
use super::job_routes::{carry_waiting, stop_job};
use super::prompt::{instruction_of, prompt_of};
use super::row::{body, job, number, publish, text};
use super::seats::{named_agent_account, seat_hold_words};
use super::stages::{Naming, StageSeats, node_seats_of};
use crate::agency::RunStops;
use crate::control::refused;
use crate::given_plan::Unplanned;
use crate::pipeline_graph;
use crate::queue::take::CODE_SAME_FILES;
use crate::same_files::Cleared;
use crate::seats;
use crate::sessions::{self};
use crate::watches::queue_idle::Standing;
use agency_server::control::{Call, Refused, Route, answer, bad};
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::queue::holds::release_ended;
use agency_server::road;
use agency_server::role_agents::{ItemSeats, RoleAgent, Taker};
use axum::http::{Method, StatusCode};
use axum::response::Response;
use policy::job_review::Pipeline;
use sea_orm::{DatabaseTransaction, TransactionTrait, Value as DbValue};
use serde_json::Value;
use server_base::now_ms;
use server_base::repositories::{AGENT_LABEL, MODEL_LABEL, Pin, ROLE_LABEL, StageSeat};
use std::sync::Arc;
use store::{all, one, run};

// The account a launch is its holder's: a supervisor's owner's, else the owner's of the seat the holder names.
async fn launch_account(db: &sea_orm::DatabaseConnection, holder: &str) -> Result<Option<i64>, Refused> {
  Ok(match agency_server::supervisors::named(db, holder).await? {
    Some(supervisor) => supervisor.owner_account,
    None => agency_server::role_agents::named(db, holder).await?.and_then(|seat| seat.owner_account),
  })
}

/// The job of an item a resume takes up, and the stage it goes on from: the newest job that ended short past its first
/// stage, or that is past its verification without its close, which keeps no stage and goes on from the last one,
/// with no job that ended with an answer after it (docs/job-review.md, 「A stopped job resumed」). Refused 409
/// `nothing-to-resume` where the item has none, since a job launched from the first stage is no resume.
async fn resumable(
  db: &sea_orm::DatabaseConnection,
  item_id: i64,
) -> Result<(i64, i64, usize, Arc<Pipeline>), Refused> {
  let row = one(
    db,
    r#"SELECT "id", "review_stage", "review_stages", "review_nodes" FROM "jobs"
       WHERE "item_id" = $1 AND "state" IN ('stopped', 'ended')
         AND (("review_stage" > 1 AND ("state" = 'stopped' OR "outcome" IS NOT NULL))
           OR ("review_stage" IS NULL AND "review_stages" IS NOT NULL))
         AND "id" >= COALESCE(
           (SELECT MAX("id") FROM "jobs" WHERE "item_id" = $1 AND "state" = 'ended' AND "outcome" IS NULL), 0)
       ORDER BY "id" DESC LIMIT 1"#,
    vec![item_id.into()],
  )
  .await?;

  if let Some(row) = row {
    // The plan's length, so the stage resumed reads its seat as that plan lays its stages out
    // (docs/job-review.md, 「Parts」).
    let count = row
      .try_get::<Option<String>>("", "review_stages")?
      .and_then(|text| serde_json::from_str::<Vec<String>>(&text).ok())
      .map_or(0, |stages| stages.len());
    let stage = row.try_get::<Option<i64>>("", "review_stage")?.unwrap_or(count as i64);

    if stage > 1 {
      let id: i64 = row.try_get("", "id")?;
      let pipeline = crate::job_review::pipeline_kept(row.try_get("", "review_nodes")?)
        .map_err(|why| Refused::failed(format!("job {id}: {why}")))?;

      return Ok((id, stage, count, pipeline));
    }
  }

  Err(
    Refused::new(
      StatusCode::CONFLICT,
      format!("item #{item_id} has no job past its first stage to resume; run it without `resume`"),
    )
    .with_code("nothing-to-resume"),
  )
}

/// The label that names the pipeline an item's job runs.
pub const PIPELINE_LABEL: &str = "pipeline";

/// The line a new job runs, at its latest version: the pipeline the item's `pipeline` label names, else the default
/// one, the pipelines of the owner the item's `scope` labels standing before the shared ones. Refused 409
/// `no-pipeline` where it is removed or was never written, and never replaced by another.
pub(in crate::control) async fn launched_pipeline(
  db: &sea_orm::DatabaseConnection,
  item: &Value,
) -> Result<Arc<Pipeline>, Refused> {
  let label = item["labels"][PIPELINE_LABEL].as_str();
  let owner = item["scope"].as_str().and_then(crate::pipeline_store::owner_label);
  let found = crate::pipeline_store::chosen(db, owner, label).await.map_err(|why| match why {
    crate::pipeline_store::Failure::Invalid(why) => {
      Refused::new(StatusCode::CONFLICT, why).with_code("pipeline-invalid")
    }
    crate::pipeline_store::Failure::Store(why) => Refused::failed(why),
  })?;
  let Some(pipeline) = found else {
    let named = match label.map(str::trim).filter(|label| !label.is_empty()) {
      Some(label) => format!("the pipeline {label}, which {PIPELINE_LABEL} names,"),
      None => "the default pipeline".to_owned(),
    };

    return Err(
      Refused::new(StatusCode::CONFLICT, format!("{named} is not defined or was removed"))
        .with_code("no-pipeline"),
    );
  };

  Ok(pipeline_graph::of(Some(&pipeline_graph::Progress {
    pipeline: pipeline.name,
    version: pipeline.version,
    nodes: Default::default(),
  })))
}

/// A plan given from another item starts at the implementation, which waits for an earlier job's files.
async fn files_cleared(
  ground: &Ground,
  given: bool,
  item: Option<&Value>,
) -> Result<Option<Cleared>, Refused> {
  let Some(item) = item.filter(|_| given) else { return Ok(None) };

  crate::same_files::launch_gate(ground, item)
    .await
    .map_err(Refused::failed)?
    .map(Some)
    .map_err(|shared| refused(StatusCode::CONFLICT, CODE_SAME_FILES, crate::same_files::words(&shared)))
}

/// The launch written, the files it was cleared over marked begun and the item's stale notices taken back.
async fn committed(
  written: DatabaseTransaction,
  cleared: Option<Cleared>,
  ground: &Ground,
  item: i64,
) -> Result<(), Refused> {
  written.commit().await.map_err(|why| Refused::failed(why.to_string()))?;

  if let Some(cleared) = cleared {
    cleared.begun(&ground.db).await.map_err(Refused::failed)?;
  }

  notices_let_go(ground, item).await;

  Ok(())
}

/// The stage and the plan of a launch whose item takes another's investigation; none for an item naming none. A
/// plan that cannot be made is refused `no-plan` with `status`.
pub(in crate::control) async fn given_plan_of(
  ground: &Ground,
  item: &Value,
  pipeline: &Pipeline,
  status: StatusCode,
) -> Result<Option<(i64, String)>, Refused> {
  let Some(from) = crate::given_plan::pointed(item) else {
    return Ok(None);
  };
  let service = agency_server::queue::orderer::JobService::of(ground.vars());
  let plan = crate::given_plan::plan(&ground.db, service.as_ref(), item, from, pipeline)
    .await
    .map_err(|why| match why {
      Unplanned::NoPlan(why) => Refused::new(status, why).with_code("no-plan"),
      Unplanned::Unread(why) => {
        Refused::new(StatusCode::BAD_GATEWAY, format!("item #{from} could not be read: {why}"))
          .with_code("upstream-failed")
      }
      Unplanned::Failed(why) => Refused::failed(why),
    })?;

  Ok(crate::given_plan::implementation_stage(pipeline).map(|stage| (stage, plan)))
}

/// Run an item on its assigned worker.
pub struct CreateJob;

impl Route for CreateJob {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/jobs";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let asked = body(&mut call).await?;
    let assignment_id =
      number(&asked, "assignmentId").ok_or_else(|| bad("assignmentId (a number) is required"))?;
    let item_id = number(&asked, "itemId").ok_or_else(|| bad("itemId (a number) is required"))?;
    let lease_id = number(&asked, "leaseId").ok_or_else(|| bad("leaseId (a number) is required"))?;
    let holder = text(&asked, "holderName")?.trim().to_owned();
    let mut item = asked.get("item").cloned().ok_or_else(|| bad("item is required"))?;
    let instruction = instruction_of(asked.get("instruction").or_else(|| item.get("instruction")))?;
    let resume = asked.get("resume").and_then(Value::as_bool).unwrap_or(false);
    crate::control::room_bound::launch(call.ground(), &holder, item_id).await?;

    let db = &call.ground().db;
    let now = now_ms();

    release_ended(db).await?;
    let held = assignment(db, assignment_id).await?;
    let state = held["state"].as_str().unwrap_or_default();
    if state != "held" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("assignment {assignment_id} is {state}")));
    }
    if held["itemId"].as_i64() != Some(item_id) || held["holderName"].as_str() != Some(holder.as_str()) {
      return Err(Refused::new(
        StatusCode::CONFLICT,
        "the assignment holds another item or another holder",
      ));
    }
    let worker_name: String = held["workerName"].as_str().unwrap_or_default().to_owned();
    // The run's place is the queue the item stands in, which the caller's copy of the item may not name.
    let held_by_service = held_item(call.ground(), item_id).await?;

    if let Some(queue) = held_by_service
      .as_ref()
      .and_then(|held| held["queueName"].as_str().filter(|queue| !queue.is_empty()).map(str::to_owned))
      && let Some(fields) = item.as_object_mut()
    {
      fields.insert("queueName".to_owned(), queue.into());
    }

    let lent_named = to_lend(call.ground(), &item, &worker_name).await?;

    holder_works_on(call.ground(), &holder, &worker_name, &lent_named).await?;
    // The item's own `role` label is still read and checked, though the plan's stage roles choose the run's role
    // (docs/repositories.md, 「An agent an item names」).
    let _ = item_role(&call.shared_ground(), item_id, &item).await?;
    // The launch is its holder's account's: a supervisor's owner's, or, for the queue's own take, which names the seat
    // it launches on as the holder, that seat's owner's, the account of the item it offered the seat to.
    let account = launch_account(db, &holder).await?;
    // What every stage of the plan names for its seat, kept on the job as this launch read the item: the first
    // stage's seat is taken now, and each later stage's is taken as its send goes out
    // (docs/repositories.md, 「An agent an item names」).
    let resumed = if resume { Some(resumable(db, item_id).await?) } else { None };
    let pipeline = match &resumed {
      Some((.., pipeline)) => pipeline.clone(),
      // Whose pipelines the item may run is the job service's to say, over the caller's copy of the item.
      None => {
        let mut owned = item.clone();

        if let Some(held) = &held_by_service {
          owned["scope"] = held["scope"].clone();
        }

        launched_pipeline(db, &owned).await?
      }
    };
    // The job keeps the name and version of the pipeline it begins on, so an edit of the pipeline made while it
    // runs never reaches it (docs/api.md, 「Pipelines」).
    let pinned = crate::job_review::written_nodes(&pipeline_graph::Progress {
      pipeline: pipeline.name.clone(),
      version: pipeline.version,
      nodes: Default::default(),
    });
    let node_seats = node_seats_of(call.ground(), &pipeline, account)
      .await
      .map_err(|why| Refused::new(StatusCode::BAD_GATEWAY, why))?;
    // The plan the item takes from another's investigation, read from the job service's own item, which the
    // queue's copy does not carry whole; a launch it cannot be made for is refused before anything is written.
    let given = match held_by_service.as_ref().filter(|_| resumed.is_none()) {
      Some(held) => given_plan_of(call.ground(), held, &pipeline, StatusCode::CONFLICT).await?,
      None => None,
    };
    let cleared = files_cleared(call.ground(), given.is_some(), held_by_service.as_ref()).await?;
    // Where the job starts: the stage it resumes, or the one its given plan starts it at, of a plan so long.
    let starts = match (&resumed, &given) {
      (Some((_, stage, count, _)), _) => Some((*stage, *count)),
      (None, Some((stage, _))) => Some((*stage, pipeline_graph::steps(&pipeline, &[]).len())),
      (None, None) => None,
    };
    // The item's own `agent` and `model` name the stage a new job starts at.
    let takes = given.as_ref().and(starts);
    let naming = Naming::read(db, item_id, &holder, held_by_service.as_ref()).await?;
    let stage_seats = StageSeats::of(&pipeline, &item, account, &node_seats, takes, &naming);
    let first_stage = starts.map_or(1, |(stage, _)| stage);
    let fallback_role = crate::job_review::first_stage_role(&pipeline);
    let stage_seat = starts
      .and_then(|(stage, count)| stage_seats.at(&pipeline, stage, count))
      .map(|(_, seat)| seat.clone());
    let first_role = stage_seat.as_ref().and_then(|seat| seat.role.clone()).unwrap_or(fallback_role);
    let first_seat = stage_seat.unwrap_or_else(|| stage_seats.first(&pipeline, &item, &first_role));
    let orderer = launch_orderer(call.ground(), &item, held_by_service.as_ref()).await?;
    let follow = orderer_has_road(&call.shared_ground(), orderer.as_deref()).await?
      || orderer_has_road(&call.shared_ground(), Some(holder.as_str())).await?;
    let seat =
      item_seat(&call.shared_ground(), item_id, &item, &first_seat, &first_role, account, follow).await?;
    // A launch of the item opens where the last session that worked on it left off (docs/sessions.md, 「The
    // handoff a job's session leaves」).
    let prompt = match crate::job_handoff::of_item(&call.shared_ground(), item_id).await {
      Some(handoff) => crate::job_handoff::ahead(&handoff, &prompt_of(&item, instruction.as_ref())),
      None => prompt_of(&item, instruction.as_ref()),
    };
    // The room bound to the item's scope, its `roomId`, outranks the room the launcher stood in.
    let room_id = number(&item, "roomId")
      .or_else(|| number(&asked, "roomId"))
      .or_else(|| item.get("scope").and_then(Value::as_str).and_then(|scope| scope.trim().parse().ok()))
      .or_else(|| number(&item, "scope"));
    // Agency starts no job by itself (docs/role-agents.md, 「Which agent a run takes」): a launch onto an agent
    // that carries a run is refused now rather than queued to start once the agent frees. The agent is chosen
    // and the job written in one transaction holding every candidate's row, so two launches never take one
    // free agent.
    let standing = seat.standing(call.ground()).await?;
    let written = db.begin().await.map_err(|why| Refused::failed(why.to_string()))?;
    let item_agent = seat.take(&written, item_id, standing).await?;
    let role = item_agent.role.clone();
    // The job starts on the road its agent runs on now; where the item names a model alone, the road that model
    // picked the agent by is the first one (`RoleAgent::runs`).
    let started_on = if first_seat.agent.is_none() && first_seat.model.is_some() {
      item_agent.entry()
    } else {
      item_agent.road()
    };
    let item_model = started_on.map(|entry| Pin {
      provider: entry.provider,
      model: entry.model,
    });
    // The first stage runs on the seat this launch took, so its number is kept with it from the first read of
    // the job; each later stage's seat is kept as its send settles it (`stage_taken_of`).
    let taken = crate::job_review::TakenSeats::from([(
      first_stage,
      crate::job_review::TakenSeat {
        role: Some(role.clone()),
        agent: Some(item_agent.name.clone()),
        provider: item_model.as_ref().map(|named| named.provider.clone()),
        model: item_model.as_ref().map(|named| named.model.clone()),
        begun: false,
        session: None,
      },
    )]);
    let taken = serde_json::to_string(&taken).ok();
    // A job is never refused for quota (docs/api.md, 「assignments and jobs」): where nothing in its walk can
    // answer now, it is taken and waits `starting`, held with the reason, until a road can. The walk read
    // here only says which chose the job's road: its agent's road is always one to follow.
    let taker = Taker {
      account: account.map(|owner| owner.to_string()),
      node: worker_node(call.ground(), &worker_name)
        .await
        .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why.detail))?,
      place: stage_seats.place.clone(),
    };
    let resolution = road::for_job(
      call.ground(),
      Some(&role),
      Some(&worker_name),
      item_model.as_ref(),
      // A launch is new work, so the agent's peak hours close its roads to it (docs/peak-hours.md).
      &peaks_of(call.ground(), std::slice::from_ref(&*item_agent), true)
        .await
        .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why))?,
      orderer.as_deref().filter(|name| !name.is_empty()).or(Some(holder.as_str())),
      carrying_or_holder(call.ground(), item_agent.carrying(), &holder).await,
      &taker,
    )
    .await
    .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why))?;

    let id = written_job(
      call.ground(),
      &written,
      &NewJob {
        item_id,
        lease_id,
        holder: &holder,
        assignment_id,
        worker: &worker_name,
        room_id,
        now,
        prompt: &prompt,
        instruction: instruction.as_ref(),
        agent: &item_agent,
        model: item_model.as_ref(),
        resolution: &resolution,
        item: &item,
        lent: &lent_named,
        orderer: orderer.as_deref(),
        stage_seats: &stage_seats,
        taken: taken.as_deref(),
        resumed_from: resumed.as_ref().map(|&(from, ..)| from),
        pinned: &pinned,
        plan: given.map(|(_, plan)| plan),
      },
    )
    .await?;

    committed(written, cleared, call.ground(), item_id).await?;

    stop_superseded(call.ground(), &RunStops::of_call(&call), item_id, id).await?;

    run(
      db,
      r#"UPDATE "assignments" SET "state" = 'running', "changed_at" = $1 WHERE "id" = $2"#,
      vec![now.into(), assignment_id.into()],
    )
    .await?;
    let (mut member, _) = job(db, id).await?;

    carry_waiting(call.ground(), std::slice::from_mut(&mut member)).await;
    publish(call.ground(), "job.created", member.clone());

    // What the launch read of the item stands fixed while the job runs (docs/repositories.md, 「An agent an item
    // names」).
    let fixing = call.shared_ground();
    let agent = item_agent.name.clone();
    tokio::spawn(async move {
      crate::job_leases::hold_launch(fixing.vars(), id, lease_id, Some(&agent), &pipeline).await
    });

    let ground = call.shared_ground();
    let sessions = sessions::of_call(&call);
    tokio::spawn(async move { launch(ground, sessions, id).await });

    Ok(answer(StatusCode::CREATED, member))
  }
}

agency_server::moved!(CreateJob {
  id: "createJobs",
  summary: "Run an item on its assigned worker: the harness hands over the item's content and the lease it holds, and the agency launches the worker's session on it; as the job ends the agency gives the lease back and queues the report in the room.",
  body: RunJob,
  answers: [201: Job],
  codes: [
    "bad-request",
    "forbidden",
    "conflict",
    "gone",
    "agent-unnamed",
    "unknown-agent",
    "agent-names-no-road",
    "seat-refused",
    "agent-ambiguous",
    "agent-busy",
    "no-candidate",
    "unknown-role",
    "nothing-to-resume",
    "same-files",
  ],
});

/// Whether a holder's work may stand on the repository of a checkout and on each repository lent beside it
/// (docs/api.md, 「assignments and jobs」): the holder's account, the supervisor's or the seat's it is, against each
/// repository's owner, refused 403 `foreign-repository` where they stand on different sides.
pub(super) async fn holder_works_on(
  ground: &Ground,
  holder: &str,
  worker: &str,
  lent: &[String],
) -> Result<(), Refused> {
  let account = agency_server::supply::account_of(ground, holder).await?;
  let known = agency_server::queue::workers::workers(&ground.db).await?;
  let own = known
    .iter()
    .find(|checkout| checkout.name == worker)
    .map_or(worker, |checkout| checkout.repository());

  for name in std::iter::once(own).chain(lent.iter().map(String::as_str)) {
    agency_server::access::works_on(ground, account, name).await?;
  }

  Ok(())
}

/// The repositories an item's label names to be lent to its job, the job's own left out, each judged
/// (docs/api.md, 「assignments and jobs」): a repository the store holds, with a checkout on the machine the job's
/// own checkout stands on, and no more than the bound of checkouts one job holds, its own among them.
async fn to_lend(ground: &Ground, item: &Value, worker: &str) -> Result<Vec<String>, Refused> {
  let named = server_base::repositories::named_repositories(&item["labels"]);

  if named.is_empty() {
    return Ok(named);
  }

  let known = agency_server::queue::workers::workers(&ground.db).await?;
  let own = known.iter().find(|checkout| checkout.name == worker);
  let own_repository = own.map_or(worker, |checkout| checkout.repository());
  let node = own.and_then(|checkout| checkout.node.as_deref());
  let mut lent: Vec<String> = vec![];

  // Each by the name its row holds now, so a name it stood under before a rename lends it as well.
  for asked in named {
    let Some(repository) = server_base::repositories::named(&ground.db, &asked).await? else {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no repository is named {asked}"))
          .with_code("unknown-repository"),
      );
    };
    let makes_here = node.is_none() && repository.grows();
    let name = repository.name;

    if name == own_repository || lent.contains(&name) {
      continue;
    }

    // A repository whose base stands here makes a support checkout for the loan (docs/worker-slots.md, 「A
    // checkout for every launch」); any other lends one it keeps on the job's machine.
    if !makes_here && crate::control::loans::candidates(&known, &name, node).is_empty() {
      return Err(
        Refused::new(
          StatusCode::UNPROCESSABLE_ENTITY,
          format!("{name} is no repository with a checkout on this job's machine"),
        )
        .with_code("no-checkout-here"),
      );
    }

    lent.push(name);
  }

  if lent.len() + 1 > policy::workers::WORKERS.job_checkouts_most {
    return Err(crate::control::loans::too_many(policy::workers::WORKERS.job_checkouts_most));
  }

  Ok(lent)
}

/// The wait a job's first send will begin with, judged as the job is written (docs/api.md, 「assignments and
/// jobs」): the closed road's sentence where no road of its walk answers, as its send will wait for a road, else
/// the seat it waits for where the line would not let its first ask in. None where it would go straight out, or
/// where the line could not be read, its send then telling the wait as it begins.
async fn first_wait(
  ground: &Ground,
  id: i64,
  resolution: &road::Resolution,
  role: &str,
  agent: &str,
  worker: &str,
) -> Option<server_base::job_hold::Hold> {
  let Some((taken, entry)) = resolution.going() else {
    return Some(server_base::job_hold::Hold::bare(server_base::job_hold::ROAD, resolution.brief()));
  };
  // The ask its first send makes (`OnSession::slot`), judged without being made: the same owner, road, agent
  // and checkout, and the same account: that of the agent its item named.
  let agent_account = match named_agent_account(&ground.db, agent).await {
    Ok(account) => account,
    Err(why) => {
      eprintln!("job {id}: whether its first ask would wait was not judged: {why}");
      return None;
    }
  };
  let asked = dispatch::Asked {
    request_key: format!("job-{id}-first"),
    owner: format!("{}{id}", dispatch::JOB_OWNER),
    wanted: dispatch::Wanted {
      role,
      path: None,
      fixed: Some(agency_server::order::Entry {
        provider: taken.provider.clone(),
        account: taken.account.clone(),
        model: taken.model.clone(),
        effort: entry.effort.clone(),
        thinking: None,
        thinking_budget: None,
        answer_tokens: None,
        advisor: None,
        subagent_model: None,
      }),
      agent: Some(agent),
    },
    place_key: Some(worker),
    account: agent_account.as_deref(),
    ..dispatch::Asked::default()
  };

  match seats::of(ground).first_waits(&asked).await {
    Ok(false) => None,
    Ok(true) => Some(server_base::job_hold::Hold::naming(
      server_base::job_hold::SEAT,
      agent,
      seat_hold_words(ground, id, role, Some(agent)).await,
    )),
    Err(why) => {
      eprintln!("job {id}: whether its first ask would wait was not judged: {why}");
      None
    }
  }
}

/// What the item `POST /jobs` is handed names its job's agent by (docs/repositories.md, 「An agent an item
/// names」), before the launch takes one: the agent its `agent` label names alone, or the candidates of its role,
/// on the model its `model` label names where it names one.
struct Seat {
  candidates: Vec<agency_server::role_agents::Seated>,
  asked: Asked,
}

/// What the launch takes its agent by.
enum Asked {
  /// The agent by name, which is taken whenever it is free, at rest or not.
  Named,
  Model {
    role: String,
    model: String,
  },
  Role(String),
}

impl Seat {
  /// Which of the candidates can work, as read ahead of the transaction; none for an agent asked by name.
  async fn standing(&self, ground: &Ground) -> Result<Option<Standing>, Refused> {
    if matches!(self.asked, Asked::Named) {
      return Ok(None);
    }

    let agents = self.candidates.iter().map(|agent| RoleAgent::clone(agent)).collect();

    Ok(Some(Standing::of_seats(ground, agents, &[]).await?))
  }

  /// The agent the job is launched on, taken inside the transaction that writes the job: every candidate's row
  /// held in name order, so a launch at once with this one waits and then finds the agent this one took busy;
  /// then the first candidate free, and able to work where it was not asked by name (docs/role-agents.md, 「When
  /// an agent is busy」). 409 `agent-busy` where none is, naming the rule, its limit and why each was passed.
  async fn take<C: sea_orm::ConnectionTrait>(
    self,
    db: &C,
    item_id: i64,
    mut standing: Option<Standing>,
  ) -> Result<agency_server::role_agents::Seated, Refused> {
    let Seat { candidates, asked } = self;

    for agent in &candidates {
      agency_server::role_agents::lock(db, &agent.name).await?;
    }

    let carried = agency_server::agent_capacity::carried(db, None).await?;
    // A seat busy at the earlier reading was not judged, so it stays busy though it has freed since.
    if let Some(standing) = standing.as_mut() {
      standing.carrying.extend(carried.full());
    }

    let mut passed: Vec<String> = vec![];

    for agent in candidates {
      let free = carried.takes_more(&agent.name);

      if free && standing.as_ref().is_none_or(|standing| standing.takes_work(&agent)) {
        return Ok(agent);
      }

      passed.push(match free {
        true => format!("{}, which rests or cannot be used now", agent.name),
        false => carried.told(&agent.name),
      });
    }

    let passed = passed.join("; ");
    let rule = agency_server::agent_capacity::rule();
    let sentence = match asked {
      Asked::Named => {
        format!("Job#{item_id} names the agent {passed}, and {rule}; launch it once the agent is free")
      }
      Asked::Model { role, model } => format!(
        "Job#{item_id} names {MODEL_LABEL}={model} for the {role} role, and no agent of that role on it takes it \
         now: {passed}, and {rule}; launch it once one of them can"
      ),
      Asked::Role(role) => format!(
        "Job#{item_id} runs as the {role} role, and no agent of that role takes it now: {passed}, and {rule}; \
         launch it once one of them can"
      ),
    };

    Err(Refused::new(StatusCode::CONFLICT, sentence).with_code("agent-busy"))
  }
}

// The refusal of an item naming no agent where no free seat of `role` takes it: the answer lists every agent of
// the role, the orderer's notice those the launch may take.
async fn unnamed(
  db: &sea_orm::DatabaseConnection,
  called: &str,
  role: &str,
  place: &str,
  account: Option<i64>,
) -> Result<(String, &'static str, Option<String>), Refused> {
  let said = |agents: &str| {
    policy::fill_marks(
      &policy::job_review::JOB_REVIEW.agent_unnamed,
      &[("item", called), ("role", role), ("agents", agents)],
    )
  };
  let listed = agency_server::role_agents::listing(db, role).await?;
  let seats = agency_server::role_agents::of_role(db, role).await?;
  let taken = crate::watches::queue_idle::roads_of_queue(role, place, account, &seats);

  Ok((said(&listed), "agent-unnamed", Some(said(&taken))))
}

/// What the item `POST /jobs` is handed names its job's agent by (docs/repositories.md, 「An agent an item
/// names」): the agent its `agent` label names, which stands over a `model` label; else the candidates of `role`
/// for the model its `model` label names, of the launching supervisor's `account`. 422 `no-seat-in-place` for
/// neither where the item stands in a project's queue that holds no seat of the role to take it, and 422
/// `agent-unnamed` for neither elsewhere, listing the agents of the role it would run as so its supervisor names
/// one; 422 `unknown-agent` for
/// an agent the agency does not register; 422 `agent-names-no-road` for one that follows a supervisor's road,
/// since no supervisor asks a job; and 422 `no-candidate` for a model with no candidate the launch may take. A
/// refusal is told to the item's orderer once for that label, or for that role and model.
async fn item_seat(
  ground: &Arc<Ground>,
  item_id: i64,
  item: &Value,
  seat: &StageSeat,
  role: &str,
  account: Option<i64>,
  follow: bool,
) -> Result<Seat, Refused> {
  let db = &ground.db;
  let label = seat.agent.as_deref();
  let role = seat.role.as_deref().unwrap_or(role);
  let called = format!("Job#{item_id}");
  // The place the item stands in, whose seats a candidate taken for its model alone belongs to
  // (docs/role-agents.md, 「The place a seat belongs to」).
  let place = item["queueName"]
    .as_str()
    .filter(|place| !place.is_empty())
    .unwrap_or(agency_server::queue::GLOBAL_PLACE);
  let seats = agency_server::role_agents::item_seats(
    ground,
    label,
    seat.model.as_deref(),
    role,
    account,
    place,
    follow,
  )
  .await?;

  // `told` is the orderer's notice where it may not say what the answer does: a notice names no seat the launch
  // may not take.
  let (sentence, code, told) = match seats {
    Ok(ItemSeats::Model { model, candidates }) if !candidates.is_empty() => {
      return Ok(Seat {
        candidates,
        asked: Asked::Model {
          role: role.to_owned(),
          model,
        },
      });
    }
    Ok(ItemSeats::Model { model, .. }) => {
      let sentence =
        crate::control::item_filings::no_candidate(ground, &called, role, &model, account, place).await?;

      if !ground.testing() {
        let ground = ground.clone();
        let item = item.clone();
        let role = role.to_owned();
        let roads = crate::watches::queue_idle::roads_of_queue(
          &role,
          place,
          account,
          &agency_server::role_agents::of_role(db, &role).await?,
        );

        tokio::spawn(async move {
          if let Err(fault) = crate::watches::queue_idle::tell_no_candidate(
            &ground.db,
            ground.vars(),
            item_id,
            &item,
            &role,
            &model,
            &roads,
          )
          .await
          {
            eprintln!("job of item #{item_id}: its model with no candidate was not told: {fault}");
          }
        });
      }

      return Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, sentence).with_code("no-candidate"));
    }
    // A named agent with no road of its own follows the road of the supervisor that ordered the job, which asks
    // it; where that supervisor names no road, the launch cannot take it.
    Ok(ItemSeats::Named(agent)) if agent.entry().is_some() || follow => {
      return Ok(Seat {
        candidates: vec![*agent],
        asked: Asked::Named,
      });
    }
    Ok(ItemSeats::Named(agent)) => (
      format!(
        "{called} names {AGENT_LABEL}={}, which follows a supervisor's road, and the supervisor that ordered the \
         job names no road",
        agent.name
      ),
      "agent-names-no-road",
      None,
    ),
    // A stage whose item names neither an agent nor a model runs on a free agent of its role.
    Ok(ItemSeats::Role { candidates }) if !candidates.is_empty() => {
      return Ok(Seat {
        candidates,
        asked: Asked::Role(role.to_owned()),
      });
    }
    // A project's item takes no seat of another queue, so listing the role's agents would only mislead.
    Ok(ItemSeats::Role { .. }) if place != agency_server::queue::GLOBAL_PLACE => {
      let why = policy::fill_marks(
        &policy::job_notices::JOB_NOTICES.reasons.why.no_seat,
        &[("queue", place), ("role", role)],
      );

      (format!("{called}: {why}"), "no-seat-in-place", None)
    }
    Ok(ItemSeats::Role { .. }) => unnamed(db, &called, role, place, account).await?,
    Err(unseated) => match unseated.refusal(&called) {
      Some((code, sentence)) => (sentence, code, None),
      None => unnamed(db, &called, role, place, account).await?,
    },
  };

  if !ground.testing() {
    let ground = ground.clone();
    let item = item.clone();
    let why = told.unwrap_or_else(|| sentence.clone());
    let told = label.unwrap_or(server_base::repositories::AUTO).to_owned();

    tokio::spawn(async move {
      if let Err(fault) = crate::watches::queue_idle::tell_agent_refused(
        &ground.db,
        ground.vars(),
        item_id,
        &item,
        &told,
        &why,
      )
      .await
      {
        eprintln!("job of item #{item_id}: its refused agent was not told: {fault}");
      }
    });
  }

  Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, sentence).with_code(code))
}

/// The role the item `POST /jobs` is handed names with its `role` label (docs/repositories.md, 「A role an item
/// names」): none for `auto` or no label, and 422 `unknown-role` with the label's text for one the store does not
/// hold.
async fn item_role(ground: &Arc<Ground>, item_id: i64, item: &Value) -> Result<Option<String>, Refused> {
  let db = &ground.db;
  let label = item["labels"][ROLE_LABEL].as_str().map(str::trim).unwrap_or_default();

  if label.is_empty() || label == server_base::repositories::AUTO {
    return Ok(None);
  }

  match agency_server::agent_roles::named(db, label).await {
    Ok(Some(_)) => Ok(Some(label.to_owned())),
    Ok(None) => {
      if !ground.testing() {
        let ground = ground.clone();
        let item = item.clone();
        let label = label.to_owned();
        let roles = agency_server::agent_roles::names(db).await?;

        tokio::spawn(async move {
          let told = crate::watches::queue_idle::tell_role_unknown(
            &ground.db,
            ground.vars(),
            item_id,
            &item,
            &label,
            &roles,
          );

          if let Err(fault) = told.await {
            eprintln!("job of item #{item_id}: its unknown role was not told: {fault}");
          }
        });
      }

      Err(
        Refused::new(
          StatusCode::UNPROCESSABLE_ENTITY,
          format!("Job#{item_id} names {ROLE_LABEL}={label}, which is no role the store holds"),
        )
        .with_code("unknown-role"),
      )
    }
    Err(why) => Err(Refused::new(StatusCode::INTERNAL_SERVER_ERROR, why.to_string())),
  }
}

// What a new job's row is written from.
struct NewJob<'a> {
  item_id: i64,
  lease_id: i64,
  holder: &'a str,
  assignment_id: i64,
  worker: &'a str,
  room_id: Option<i64>,
  now: i64,
  prompt: &'a str,
  instruction: Option<&'a Value>,
  agent: &'a RoleAgent,
  model: Option<&'a Pin>,
  resolution: &'a road::Resolution,
  item: &'a Value,
  lent: &'a [String],
  orderer: Option<&'a str>,
  stage_seats: &'a StageSeats,
  taken: Option<&'a str>,
  resumed_from: Option<i64>,
  pinned: &'a str,
  plan: Option<String>,
}

// The new job's row written in the launch's transaction, waiting where its first send would wait; its id.
async fn written_job(
  ground: &Ground,
  written: &DatabaseTransaction,
  job: &NewJob<'_>,
) -> Result<i64, Refused> {
  let row = one(
    written,
    r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
            "room_id", "state", "token_count", "started_at", "prompt", "instruction", "role", "item_provider",
            "item_model", "chosen_by", "item_agent", "notes_through", "named_repositories", "ordered_by",
            "stage_seats", "stage_taken", "resumed_from", "review_nodes", "review_finding")
       VALUES ($1, $2, $3, $4, $5, $6, 'starting', 0, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18,
               $19, $20, $21, $22)
       RETURNING "id""#,
    vec![
      job.item_id.into(),
      job.lease_id.into(),
      job.holder.into(),
      job.assignment_id.into(),
      job.worker.into(),
      job.room_id.map(Into::into).unwrap_or(DbValue::BigInt(None)),
      job.now.into(),
      job.prompt.into(),
      job.instruction.map(Value::to_string).into(),
      job.agent.role.clone().into(),
      job.model.map(|named| named.provider.clone()).into(),
      job.model.map(|named| named.model.clone()).into(),
      job.resolution.chosen_by.map(|chosen| chosen.word().to_owned()).into(),
      Some(job.agent.name.clone()).into(),
      crate::job_words::notes_through(job.item).into(),
      Some(job.lent.join(",")).filter(|named| !named.is_empty()).into(),
      // The launch keeps the supervisor the item names as the one that ordered it, which is who the job works
      // for from here: the seat the queue launched it on names itself as the holder and ordered nothing.
      job.orderer.map(str::to_owned).into(),
      serde_json::to_string(job.stage_seats).ok().into(),
      job.taken.map(str::to_owned).into(),
      job.resumed_from.into(),
      job.pinned.into(),
      job.plan.clone().into(),
    ],
  )
  .await?
  .ok_or_else(|| Refused::failed("the job was written but not answered"))?;
  let id: i64 = row.try_get("", "id")?;

  // A job that will wait is written waiting (docs/api.md, 「assignments and jobs」), so no answer or event
  // reads it as going out before its first send has asked. Its kind and the seat or road it waits behind are
  // written with the sentence, in the same write.
  if let Some(waits) =
    first_wait(ground, id, job.resolution, &job.agent.role, &job.agent.name, job.worker).await
  {
    run(
      written,
      r#"UPDATE "jobs" SET "held_for" = $1, "held_kind" = $2, "held_of" = $3 WHERE "id" = $4"#,
      vec![waits.why.into(), waits.kind.into(), waits.of.into(), id.into()],
    )
    .await?;
  }

  Ok(id)
}

// The notices a job of the item makes stale, taken back as it is written.
async fn notices_let_go(ground: &Ground, item_id: i64) {
  crate::watches::queue_idle::agent_told_let_go(&ground.db, item_id).await;
  crate::watches::queue_idle::no_candidate_told_let_go(&ground.db, item_id).await;

  let key = format!("{}{item_id}", crate::job_leases::CLOSE_OWED);

  if let Err(why) = agency_server::outbox::let_go(&ground.db, ground.vars(), &key).await {
    eprintln!("job of item #{item_id}: the notice {key} was not let go: {why}");
  }
}

// A new job of the item ends every job of it still live (docs/api.md, 「assignments and jobs」): one
// job of an item works at a time, so a loop or a stalled job is never left running beside its
// replacement, and its item and checkout move to the job that launched.
async fn stop_superseded(ground: &Ground, stops: &RunStops, item_id: i64, id: i64) -> Result<(), Refused> {
  let earlier = all(
    &ground.db,
    r#"SELECT "id" FROM "jobs"
       WHERE "item_id" = $1 AND "id" <> $2 AND "state" IN ('starting', 'running', 'reviewing')"#,
    vec![item_id.into(), id.into()],
  )
  .await?;

  for row in earlier {
    let Ok(old) = row.try_get::<i64>("", "id") else { continue };
    let why = policy::fill_marks(
      &policy::queue_words::QUEUE_WORDS.stops.superseded,
      &[("item", &item_id.to_string())],
    );

    if let Err(refused) = stop_job(ground, stops, old, &why).await {
      eprintln!(
        "job of item #{item_id}: the job {old} it launched over was not stopped: {}",
        refused.error
      );
    }
  }

  Ok(())
}
