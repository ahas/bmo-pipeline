use super::plan::stage_key;
use crate::pipeline_graph::{self, Progress};
use agency_server::control::Refused;
use agency_server::job_facts::kept;
use agency_server::job_listener::Resumed;
use axum::http::StatusCode;
use policy::job_review::Pipeline;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use store::{one, run};

/// A send the review asks for: its words, and the session it continues. `fresh` is a send that opens a new session
/// on words already carrying the job's prompt, the stage's content and its step, as a stage handed over is; no
/// record of the review and no earlier stage's words are added to it.
pub struct ReviewSend {
  pub words: String,
  pub resume: Option<Resumed>,
  pub fresh: bool,
}

/// Where a job's review stands, as its row keeps it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Standing {
  pub(crate) item: i64,
  pub(crate) worker: String,
  pub(crate) state: String,
  pub(crate) stages: Vec<String>,
  pub(crate) stage: Option<i64>,
  /// Where each node of the job's pipeline stands, as the row keeps it; read through `nodes_in`.
  pub(crate) nodes: Option<Progress>,
  pub(crate) round: i64,
  pub(crate) check: Option<String>,
  pub(crate) rejections: i64,
  pub(crate) question: Option<i64>,
  pub(crate) parked: bool,
  pub(crate) words: Option<String>,
  /// What the check under way is told of, as the row keeps it.
  pub(super) told: Option<String>,
  pub(crate) session: Option<Resumed>,
  pub(crate) step: Option<String>,
  pub(crate) waits: Option<String>,
  pub(crate) assignment: i64,
  /// The job's own prompt: the title, its item's number and the words of its item that every stage opens on.
  pub(crate) prompt: Option<String>,
  /// The parts the investigation divided the work into, each in its own implementation and verification
  /// (docs/job-review.md, 「Parts」). Fewer than two is the work as one line.
  pub(crate) parts: Vec<String>,
  /// The repository each part works in, in the order of `parts`; empty where the investigation named none, which
  /// takes every part for the same target (docs/job-review.md, 「Parts」).
  pub(crate) part_repositories: Vec<String>,
  /// The investigation's report, handed to every part's implementation after the stage that named the parts.
  pub(crate) finding: Option<String>,
  /// What was found where a stage that was to run on came short, told with the check its report owes.
  pub(crate) found: Vec<String>,
  /// The job this one took up again at the stage it stopped at, whose plan, parts and finding its review opened on
  /// (docs/job-review.md, 「A stopped job resumed」).
  pub(crate) resumed_from: Option<i64>,
  /// The checks owed once the change is live that the words running stages on named, by the stage whose word
  /// named them, kept on the job so the final report carries them to the orderer
  /// (docs/job-review.md, 「The worker's word that the work is done」).
  pub(crate) live_checks: BTreeMap<i64, Vec<String>>,
}

impl Standing {
  // The pipeline the job runs.
  pub(crate) fn pipeline(&self) -> Arc<Pipeline> {
    pipeline_graph::of(self.nodes.as_ref())
  }

  // Where the job's nodes stand in a plan of `count` stages; none for a job that keeps no plan.
  pub(super) fn nodes_in(&self, count: usize) -> Option<Progress> {
    Progress::of_row(&self.pipeline(), self.nodes.clone(), self.stage, count)
  }

  // What `review_nodes` is written with beside the stage and the plan this standing holds.
  pub(super) fn kept_nodes(&self) -> Option<String> {
    self.nodes_in(self.stages.len()).map(|nodes| written_nodes(&nodes))
  }
}

pub(crate) fn written_nodes(nodes: &Progress) -> String {
  serde_json::to_string(nodes).unwrap_or_default()
}

/// The pipeline a job runs, as the `review_nodes` its row keeps name it; an error where that column cannot be read.
pub fn pipeline_kept(review_nodes: Option<String>) -> Result<Arc<Pipeline>, String> {
  let nodes: Option<Progress> = kept(review_nodes, "review_nodes")?;

  Ok(pipeline_graph::of(nodes.as_ref()))
}

const STANDING: &str = r#"SELECT "item_id", "worker_name", "state", "review_stages", "review_stage",
  "review_nodes", "review_round", "review_check", "rejections", "review_question", "review_parked",
  "review_words", "review_told", "review_session", "review_step", "review_waits", "assignment_id", "prompt", "review_parts",
  "review_part_repositories", "review_finding", "resumed_from", "review_live_checks"
  FROM "jobs" WHERE "id" = $1"#;

pub(crate) async fn standing(db: &DatabaseConnection, id: i64) -> Result<Standing, Refused> {
  let Some(row) = one(db, STANDING, vec![id.into()]).await? else {
    return Err(Refused::new(StatusCode::NOT_FOUND, format!("no job {id} stands")).with_code("no-job"));
  };
  let text = |column: &str| row.try_get::<Option<String>>("", column).ok().flatten();
  let fail = |why: String| Refused::failed(format!("job {id}: {why}"));
  let stages = kept(text("review_stages"), "review_stages").map_err(fail)?;
  let session = text("review_session")
    .map(|text| {
      serde_json::from_str(&text)
        .map_err(|why| fail(format!("its review_session could not be read: {why}")))
    })
    .transpose()?;
  let parts = kept(text("review_parts"), "review_parts").map_err(fail)?;
  let part_repositories =
    kept(text("review_part_repositories"), "review_part_repositories").map_err(fail)?;
  let live_checks = kept(text("review_live_checks"), "review_live_checks").map_err(fail)?;
  let nodes = text("review_nodes")
    .map(|text| {
      serde_json::from_str(&text).map_err(|why| fail(format!("its review_nodes could not be read: {why}")))
    })
    .transpose()?;

  Ok(Standing {
    item: row.try_get("", "item_id")?,
    worker: row.try_get("", "worker_name")?,
    state: row.try_get("", "state")?,
    stages,
    stage: row.try_get("", "review_stage")?,
    nodes,
    round: row.try_get("", "review_round")?,
    check: text("review_check"),
    rejections: row.try_get("", "rejections")?,
    question: row.try_get("", "review_question")?,
    parked: row.try_get("", "review_parked")?,
    words: text("review_words"),
    told: text("review_told"),
    session,
    step: text("review_step"),
    waits: text("review_waits"),
    assignment: row.try_get::<Option<i64>>("", "assignment_id")?.unwrap_or_default(),
    prompt: text("prompt"),
    parts,
    part_repositories,
    finding: text("review_finding"),
    found: Vec::new(),
    resumed_from: row.try_get("", "resumed_from")?,
    live_checks,
  })
}

/// What one stage of a job's plan actually ran on: the agent its send went out on, the role it ran as, and the
/// road its sends went out on. Kept on the job under the stage's number as that stage settles its seat, so each
/// stage answers with its own seat and not with the one the job last took
/// (docs/job-review.md, 「Stages」, `docs/api.md`, 「assignments and jobs」).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakenSeat {
  /// The role the stage ran as.
  pub role: Option<String>,
  /// The agent the stage's send went out on.
  pub agent: Option<String>,
  /// The provider of the road the stage's sends went out on.
  pub provider: Option<String>,
  /// The model the stage's sends went out on.
  pub model: Option<String>,
  /// Whether a send of the stage has been let in on a seat: its work is under way from then on, which peak hours
  /// do not hold back (docs/job-review.md, 「Stages」).
  #[serde(default, skip_serializing_if = "std::ops::Not::not")]
  pub begun: bool,
  /// The session the stage's last send answered on, which work sent back to the stage goes on in.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub session: Option<Resumed>,
}

/// Every stage's taken seat by its number, counted from 1; a stage the job never reached holds no row.
pub type TakenSeats = BTreeMap<i64, TakenSeat>;

// The stage a job's own line stands at, with whether it is the final report, which stands at none; a job with no
// plan stands at the one stage its launch kept a seat for.
async fn stage_taken_now(
  db: &DatabaseConnection,
  id: i64,
) -> Result<(Option<i64>, bool, TakenSeats), String> {
  let Some(row) = one(
    db,
    r#"SELECT "review_stage", "review_stages", "stage_taken" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.detail)?
  else {
    return Ok((None, false, TakenSeats::default()));
  };
  let fault = |why: sea_orm::DbErr| why.to_string();
  let stages: Vec<String> =
    kept(row.try_get::<Option<String>>("", "review_stages").map_err(fault)?, "review_stages")?;
  let taken: TakenSeats =
    kept(row.try_get::<Option<String>>("", "stage_taken").map_err(fault)?, "stage_taken")?;
  let under: Option<i64> = row.try_get("", "review_stage").map_err(fault)?;
  let report = under.is_none() && !stages.is_empty();
  let stage = under.or_else(|| taken.keys().next().copied().filter(|_| !report));

  Ok((stage, report, taken))
}

/// Whether the work a send carries is already under way: its stage, a branch's own, has been let in on a seat
/// before, or it is the job's final report.
pub(crate) async fn stage_begun(
  db: &DatabaseConnection,
  id: i64,
  branch: Option<i64>,
) -> Result<bool, String> {
  let (stage, report, taken) = stage_taken_now(db, id).await?;

  Ok(match branch.or(stage) {
    Some(stage) => taken.get(&stage).is_some_and(|seat| seat.begun),
    None => report,
  })
}

/// The stage of the job's own line marked as under way, as its send is let in on a seat.
pub(crate) async fn stage_let_in(db: &DatabaseConnection, id: i64) -> Result<(), String> {
  let (Some(stage), _, mut taken) = stage_taken_now(db, id).await? else {
    return Ok(());
  };
  let seat = taken.entry(stage).or_insert(TakenSeat {
    role: None,
    agent: None,
    provider: None,
    model: None,
    begun: false,
    session: None,
  });

  if seat.begun {
    return Ok(());
  }

  seat.begun = true;

  stages_written(db, id, &taken).await
}

/// The session a send of the job's own line answered on, kept on the stage under way.
pub(super) async fn stage_session_kept(
  db: &DatabaseConnection,
  id: i64,
  session: &Resumed,
) -> Result<(), String> {
  let (Some(stage), _, mut taken) = stage_taken_now(db, id).await? else {
    return Ok(());
  };
  let Some(seat) = taken.get_mut(&stage) else { return Ok(()) };

  seat.session = Some(session.clone());
  stages_written(db, id, &taken).await
}

/// The session the stage numbered `stage` last answered on; none where it kept none or it cannot be read.
pub(super) async fn stage_session(db: &DatabaseConnection, id: i64, stage: i64) -> Option<Resumed> {
  match stage_taken_now(db, id).await {
    Ok((_, _, mut taken)) => taken.remove(&stage)?.session,
    Err(why) => {
      eprintln!("job {id}: the session of its stage {stage} was not read: {why}");
      None
    }
  }
}

async fn stages_written(db: &DatabaseConnection, id: i64, taken: &TakenSeats) -> Result<(), String> {
  let text = serde_json::to_string(taken).map_err(|why| why.to_string())?;

  run(
    db,
    r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = $2"#,
    vec![text.into(), id.into()],
  )
  .await
  .map(drop)
  .map_err(|why| why.detail)
}

// The role the pipeline names for a stage of the plan, which the stage runs as where nothing names it another: the
// role of the node whose seat its sends run on, none for a stage that runs no send.
fn role_of(pipeline: &Pipeline, key: &str) -> Option<String> {
  pipeline_graph::seat_node(pipeline, key).map(|node| node.agent.clone())
}

// Each stage of the plan as a read of the job answers it, in the plan's own order: what its send runs as, and
// what it took as its seat once its send opened. The array is as long as the plan, so a stage the job has not
// reached is answered too, with its role alone and `taken` false (docs/api.md, 「assignments and jobs」).
fn stage_seats(pipeline: &Pipeline, stages: &[String], parts: &[String], taken: &TakenSeats) -> Vec<Value> {
  // The parts are named where the plan runs its repeated nodes by them: the slot of a repeated node says which of
  // its runs it is, and that run works the part of that number (docs/job-review.md, 「Parts」).
  let divided = parts.len() > 1 && pipeline.node.iter().any(|node| node.repeat.is_some());
  let part_of = |number: i64| {
    let slot = pipeline_graph::slot_at(pipeline, number, stages.len())?;

    (divided && slot.node.repeat.is_some())
      .then(|| parts.get(slot.part.checked_sub(1)?).map(|part| (slot.part, part)))
      .flatten()
  };

  (1..=i64::try_from(stages.len()).unwrap_or_default())
    .map(|number| {
      let seat = taken.get(&number);
      let key = stage_key(pipeline, number, stages.len()).unwrap_or_default();
      let part = part_of(number);

      json!({
        "key": key,
        "role": seat.and_then(|seat| seat.role.clone()).or_else(|| role_of(pipeline, key)),
        "agent": seat.and_then(|seat| seat.agent.clone()),
        "provider": seat.and_then(|seat| seat.provider.clone()),
        "model": seat.and_then(|seat| seat.model.clone()),
        "taken": seat.is_some(),
        "part": part.map(|(_, part)| part.clone()),
        "partIndex": part.and_then(|(index, _)| i64::try_from(index).ok()),
        "parts": divided.then_some(i64::try_from(parts.len()).unwrap_or_default()),
      })
    })
    .collect()
}

/// Where a job's review stands, as every read of the job answers it (docs/api.md, 「assignments and jobs」).
pub fn value(row: &sea_orm::QueryResult) -> Result<Value, sea_orm::DbErr> {
  let fault = sea_orm::DbErr::Custom;
  let stages: Vec<String> =
    kept(row.try_get::<Option<String>>("", "review_stages")?, "review_stages").map_err(fault)?;
  let parts: Vec<String> =
    kept(row.try_get::<Option<String>>("", "review_parts")?, "review_parts").map_err(fault)?;
  let stage = row.try_get::<Option<i64>>("", "review_stage")?;
  let pipeline = pipeline_kept(row.try_get("", "review_nodes")?).map_err(fault)?;
  let mut taken: TakenSeats =
    kept(row.try_get::<Option<String>>("", "stage_taken")?, "stage_taken").map_err(fault)?;

  // The row holds the seat of the stage under way, written as that stage settled it and never written back, so
  // a stage that settled its seat before the job kept them one by one is answered from the row.
  if let Some(stage) = stage.filter(|stage| !taken.contains_key(stage)) {
    taken.insert(
      stage,
      TakenSeat {
        role: row.try_get::<Option<String>>("", "role")?,
        agent: row.try_get::<Option<String>>("", "item_agent")?,
        provider: row.try_get::<Option<String>>("", "item_provider")?,
        model: row.try_get::<Option<String>>("", "item_model")?,
        begun: false,
        session: None,
      },
    );
  }

  Ok(json!({
    "stages": stages,
    "stageSeats": stage_seats(&pipeline, &stages, &parts, &taken),
    "stage": stage,
    "round": row.try_get::<i64>("", "review_round")?,
    "check": row.try_get::<Option<String>>("", "review_check")?,
    "rejections": row.try_get::<i64>("", "rejections")?,
    "question": row.try_get::<Option<i64>>("", "review_question")?,
    "parked": row.try_get::<bool>("", "review_parked")?,
    "waits": row.try_get::<Option<String>>("", "review_waits")?,
  }))
}
