use super::WORK;
use super::plan::worked;
use super::record::{entry, plan_of};
use super::standing::{Standing, standing, written_nodes};
use super::words::opening;
use crate::pipeline_graph::{self, Progress};
use agency_server::job_facts::kept;
use agency_server::places::Ground;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use sea_orm::DatabaseConnection;
use serde_json::json;
use store::{one, run};

/// The review opened as a job is launched: its stages read from the item's work order and kept on the job, the
/// first stage's task made current, the `opened` entry written, and the words the first prompt closes with. A
/// review already opened, by the launch of a process before this one, is opened no second time: the words are
/// those of the stages it kept. An error where the job's row or its work order cannot be read.
pub async fn opened(ground: &Ground, id: i64) -> Result<String, String> {
  let standing = standing(&ground.db, id).await.map_err(|why| why.error)?;

  if standing.stage.is_some() || standing.step.is_some() {
    let examiner = standing
      .stage
      .and_then(|stage| worked(&standing.pipeline(), stage, standing.stages.len()))
      .map(|step| step.examiner);

    return opening(ground, id, &standing, examiner).await;
  }

  // A permission the item still holds is no permission of this review: the job that held it ended, or was
  // stopped, before it merged, and only this review's own close permits a commit now.
  crate::job_end::permission_withdrawn(ground.vars(), id, standing.item, "as its review opened").await;

  // A job resumed opens where the job it took up stood, with the plan, the parts, the finding and the live checks
  // that job kept; a job that took none up opens on the first stage of the fixed plan, and one whose job cannot be
  // read is an error.
  let stopped = match standing.resumed_from {
    Some(from) => stopped_review(&ground.db, from).await?,
    None => None,
  };
  let kept_before = stopped.as_ref().and_then(|stopped| stopped.nodes.as_ref());
  let pipeline = pipeline_graph::of(kept_before.or(standing.nodes.as_ref()));
  // A new job that holds a finding as it opens was given its plan, and starts past the investigation.
  let given = standing.resumed_from.is_none() && standing.finding.is_some();
  let (stages, seed, parts, part_repositories, finding, live_checks, looped) = match stopped {
    Some(stopped) => (
      stopped.stages,
      stopped.stage,
      stopped.parts,
      stopped.part_repositories,
      stopped.finding,
      stopped.live_checks,
      stopped.nodes,
    ),
    None => {
      let seed = given.then(|| crate::given_plan::implementation_stage(&pipeline)).flatten().unwrap_or(1);

      (pipeline_graph::steps(&pipeline, &[]), seed, None, None, None, None, None)
    }
  };

  // A new job runs its pipeline's first node, and a resumed one the node at the stage it goes on from.
  let mut nodes = Progress::from_stage(&pipeline, Some(seed), stages.len());

  // The loops of the job taken up count against the same most.
  if let (Some(nodes), Some(looped)) = (&mut nodes, &looped) {
    nodes.keep_loops(looped);
  }

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $4, "review_round" = 1, "review_step" = $2,
         "review_parts" = COALESCE($5, "review_parts"), "review_finding" = COALESCE($6, "review_finding"),
         "review_live_checks" = COALESCE($7, "review_live_checks"), "review_nodes" = $8,
         "review_part_repositories" = COALESCE($9, "review_part_repositories")
       WHERE "id" = $3"#,
    vec![
      serde_json::to_string(&stages).unwrap_or_default().into(),
      WORK.into(),
      id.into(),
      seed.into(),
      parts.clone().into(),
      finding.clone().into(),
      live_checks.into(),
      nodes.as_ref().map(written_nodes).into(),
      part_repositories.clone().into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: where its review stands was not written: {}", why.detail);
  }

  let standing = Standing {
    stages: stages.clone(),
    stage: Some(seed),
    nodes,
    round: 1,
    parts: parts
      .as_deref()
      .and_then(|text| serde_json::from_str(text).ok())
      .unwrap_or(standing.parts),
    part_repositories: part_repositories
      .as_deref()
      .and_then(|text| serde_json::from_str(text).ok())
      .unwrap_or(standing.part_repositories),
    finding: finding.or(standing.finding),
    ..standing
  };
  let shown = if stages.is_empty() {
    plan_of(std::slice::from_ref(&JOB_REVIEW.stage_one))
  } else {
    plan_of(&stages)
  };
  let said = match standing.resumed_from.filter(|_| seed > 1) {
    Some(from) => fill_marks(
      &JOB_REVIEW.resumed,
      &[("job", &from.to_string()), ("stage", &seed.to_string()), ("plan", &shown)],
    ),
    None if given => {
      fill_marks(&JOB_REVIEW.opened_on_plan, &[("stage", &seed.to_string()), ("plan", &shown)])
    }
    None => {
      fill_marks(&JOB_REVIEW.opened, &[("stages", &stages.len().max(1).to_string()), ("plan", &shown)])
    }
  };

  entry(ground.vars(), id, &standing, "opened", &said, &JOB_REVIEW.actor, json!({})).await;

  let examiner = worked(&pipeline, seed, stages.len()).map(|step| step.examiner);

  opening(ground, id, &standing, examiner).await
}

/// What the review of a job resumed from kept: the plan it ran, the stage it goes on from, the parts and the
/// finding the investigation left, the checks owed once the change is live, as the row writes them, and its nodes,
/// whose counts of loops go on.
struct Stopped {
  stages: Vec<String>,
  stage: i64,
  parts: Option<String>,
  part_repositories: Option<String>,
  finding: Option<String>,
  live_checks: Option<String>,
  nodes: Option<Progress>,
}

// The review a job resumed from kept, where it stood past its first stage; none where it did not. A job past its
// verification keeps no stage and goes on from the last one. A row that cannot be read is an error naming the job.
async fn stopped_review(db: &DatabaseConnection, id: i64) -> Result<Option<Stopped>, String> {
  let fault = |why: &dyn std::fmt::Display| {
    format!("job {id}: the review it is resumed from could not be read: {why}")
  };
  let Some(row) = one(
    db,
    r#"SELECT "review_stages", "review_stage", "review_parts", "review_part_repositories", "review_finding",
         "review_live_checks", "review_nodes"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| fault(&why))?
  else {
    return Err(format!("job {id}: the review it is resumed from stands in no job"));
  };
  let text = |column: &str| row.try_get::<Option<String>>("", column).map_err(|why| fault(&why));
  let stages: Vec<String> =
    kept(text("review_stages")?, "review_stages").map_err(|why| format!("job {id}: {why}"))?;
  let stage = row
    .try_get::<Option<i64>>("", "review_stage")
    .map_err(|why| fault(&why))?
    .unwrap_or(stages.len() as i64);
  let nodes: Option<Progress> =
    kept(text("review_nodes")?, "review_nodes").map_err(|why| format!("job {id}: {why}"))?;
  // A job stopped within a fork goes on from the node that forked it, whose send forks it again.
  let pipeline = pipeline_graph::of(nodes.as_ref());
  let stage = pipeline_graph::fork_stage(&pipeline, stage, stages.len()).unwrap_or(stage);

  if stage <= 1 || stage > stages.len() as i64 {
    return Ok(None);
  }

  Ok(Some(Stopped {
    stages,
    stage,
    parts: text("review_parts")?,
    part_repositories: text("review_part_repositories")?,
    finding: text("review_finding")?,
    live_checks: text("review_live_checks")?,
    nodes,
  }))
}
