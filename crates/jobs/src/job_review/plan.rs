use super::record::step_of;
use super::standing::{Standing, standing};
use super::words::follows_investigation;
use crate::pipeline_graph::{self};
use crate::words::before_said;
use policy::fill_marks;
use policy::job_review::{Examiner, JOB_REVIEW, NodeKind, Pipeline};
use regex::Regex;
use sea_orm::DatabaseConnection;
use std::sync::LazyLock;

static STEP_LINE: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(&JOB_REVIEW.plan_step_line).expect("the policy's step line pattern is valid")
});

/// What a stage's task says of the work it stands for: who rules on its report as it ends
/// (the job service's `docs/api.md`, 「Work orders and tasks」).
pub(super) struct Worked {
  pub(super) examiner: Examiner,
}

/// The key of the pipeline's node a numbered stage of a plan of `count` stages works (docs/job-review.md,
/// 「Parts」). `None` for a number no stage stands at.
pub fn stage_key(pipeline: &Pipeline, stage: i64, count: usize) -> Option<&str> {
  pipeline_graph::node_at(pipeline, stage, count).map(|node| node.key.as_str())
}

// The task of one stage, as the policy names the stage its number stands at: no item carries steps of its own.
// A stage the policy does not name is examined, as every part after the investigation is.
pub(super) fn worked(pipeline: &Pipeline, stage: i64, count: usize) -> Option<Worked> {
  let node = pipeline_graph::node_at(pipeline, stage, count)?;

  Some(Worked {
    examiner: node.examiner(),
  })
}

/// Whether the job's send works now the step that settles the plan, the plan settled before any work, read from
/// where its review stands; not where the job's standing cannot be read. The investigation alone settles a plan: a
/// later stage that is not examined works a step already written, so a note carried to it asks work of it.
pub async fn plans_now(db: &DatabaseConnection, job: i64) -> bool {
  let Ok(standing) = standing(db, job).await else {
    return false;
  };
  let Some(stage) = standing.stage else {
    return false;
  };
  let pipeline = standing.pipeline();
  let count = standing.stages.len();

  stage_key(&pipeline, stage, count) == Some("investigation") && asks_mark(&pipeline, stage, count)
}

/// Whether the send of a stage works a step whose work is not examined, so that it runs on once the send said its
/// step is done.
pub fn asks_mark(pipeline: &Pipeline, stage: i64, count: usize) -> bool {
  worked(pipeline, stage, count).is_some_and(|step| step.examiner == Examiner::None)
}

// The words a stage is handed with, closed with what its send says once the step is done: a step that is not
// examined runs on on that word, an examined one passes on it with no question, and a step the verifier rules on
// says with it that the result passes.
pub(super) fn asked_on(pipeline: &Pipeline, stage: i64, count: usize, words: String) -> String {
  match worked(pipeline, stage, count).map(|step| step.examiner) {
    Some(Examiner::None) => format!("{words}{}", JOB_REVIEW.run_on_ask),
    Some(Examiner::Verifier) => format!("{words}{}", JOB_REVIEW.verifier_ask),
    _ => format!("{words}{}", JOB_REVIEW.done_ask),
  }
}

// The words a rework goes out with, closed with the word its own send is asked for where the stage it works is not
// examined: a rework that ends whole then runs on to the stage behind it, as the stage's first send does, instead of
// coming back to the orderer with a second report of that stage. A rework of an examined stage, and one of the final
// report, is closed with nothing of its own.
pub(super) fn rework_on(pipeline: &Pipeline, stage: Option<i64>, count: usize, words: String) -> String {
  match stage {
    Some(stage) if asks_mark(pipeline, stage, count) => asked_on(pipeline, stage, count, words),
    _ => words,
  }
}

/// The part a send of stage `stage` is handed: its number counted from 1, how many parts the work has, and its
/// words. A send is a part's where the work is divided into two or more parts, its stage is a run of a repeated work
/// node, and no verification has sent the work back: that rework goes to the last part's stage but may mend any part,
/// so it is handed none (docs/job-review.md, 「Parts」).
pub(crate) fn part_handed(standing: &Standing, stage: i64) -> Option<(usize, usize, String)> {
  if standing.parts.len() < 2 {
    return None;
  }

  let pipeline = standing.pipeline();
  let slot = pipeline_graph::slot_at(&pipeline, stage, standing.stages.len())?;

  if slot.node.kind != NodeKind::Work || slot.node.repeat.is_none() {
    return None;
  }

  let sent_back = standing.nodes.as_ref().is_some_and(|progress| {
    pipeline
      .node
      .iter()
      .filter(|node| node.kind == NodeKind::Check)
      .any(|node| progress.nodes.get(&node.key).is_some_and(|at| at.loops > 0))
  });

  if sent_back {
    return None;
  }

  let part = standing.parts.get(slot.part.checked_sub(1)?)?;

  Some((slot.part, standing.parts.len(), part.clone()))
}

// The words of the step a stage handed over is told: where the stage is a part's, which part is its own and that the
// rest of the plan is other sends' work, else that the stage before it is done.
pub(super) fn handed_step(standing: &Standing, stage: i64) -> String {
  match part_handed(standing, stage) {
    Some((index, count, part)) => fill_marks(
      &JOB_REVIEW.next_part,
      &[("index", &index.to_string()), ("count", &count.to_string()), ("part", &part)],
    ),
    None => fill_marks(&JOB_REVIEW.next_stage, &[("step", step_of(standing, stage))]),
  }
}

// The words closed with what a part's send is asked to name when it says its step is done, its part again and the
// number of the part it carried out; words of a stage that is no part's stand as they are.
pub(super) fn part_asked(standing: &Standing, stage: i64, words: String) -> String {
  match part_handed(standing, stage) {
    Some((_, _, part)) => format!("{words}{}", fill_marks(&JOB_REVIEW.part_done_ask, &[("part", &part)])),
    None => words,
  }
}

// Words sent to `stage`, closed where it is the investigation's with what has it write the whole plan again where
// the plan changed.
pub(super) fn plan_asked(standing: &Standing, stage: Option<i64>, words: String) -> String {
  match stage.is_some_and(|stage| settled_at(standing, stage)) {
    true => format!("{words}{}", JOB_REVIEW.plan_again),
    false => words,
  }
}

// A rework of the supervisor's, with the whole plan asked of the investigation and a part's word asked for where the
// stage it works is a part's.
pub(super) fn rework_asked(standing: &Standing, stage: Option<i64>, words: String) -> String {
  let words = plan_asked(standing, stage, words);
  let words = rework_on(&standing.pipeline(), stage, standing.stages.len(), words);

  match stage {
    Some(stage) => part_asked(standing, stage, words),
    None => words,
  }
}

// The stage a word that the work is done leads to, where it is a check's: the one the job's running node reaches by
// ending its step, a review or a tool in between passed over. None where another kind of node stands there.
pub(super) fn check_stage_after(standing: &Standing) -> Option<i64> {
  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let mut progress = standing.nodes_in(count)?;

  for _ in 0..=pipeline.node.len() {
    let pipeline_graph::Next::Run { stage } =
      pipeline_graph::next(&pipeline, &mut progress, count, pipeline_graph::Outcome::Done)
    else {
      return None;
    };

    match pipeline_graph::node_at(&pipeline, stage, count)?.kind {
      NodeKind::Check => return Some(stage),
      NodeKind::Review | NodeKind::Tool => {}
      _ => return None,
    }
  }

  None
}

/// The role the plan's first stage runs as; the role a job runs as where the plan names no stage
/// (docs/job-review.md, 「Stages」).
pub fn first_stage_role(pipeline: &Pipeline) -> String {
  pipeline_graph::seat_node_at(pipeline, 1, 1)
    .map(|node| node.agent.clone())
    .unwrap_or_else(|| agency_server::agent_roles::job_role().to_owned())
}

// The plan a job runs in as the parts its investigation named leave it (docs/job-review.md, 「Parts」): the
// investigation, then one implementation for each part in the order they were named, so a coder is handed a part
// of the work at a time, and one verification of the whole work after the last; the fixed plan where fewer than
// two parts were named, since one part is the work as one line.
pub(super) fn plan_of_job(standing: &Standing) -> Vec<String> {
  pipeline_graph::steps(&standing.pipeline(), &standing.parts)
}

// Whether the send's words are the investigation's: of its own stage, or of a review of it.
pub(super) fn settles_plan(standing: &Standing) -> bool {
  standing.stage.is_some_and(|stage| settled_at(standing, stage))
}

// Whether the sends of `stage` are the investigation's.
fn settled_at(standing: &Standing, stage: i64) -> bool {
  let count = standing.stages.len();

  count > 0 && follows_investigation(&standing.pipeline(), stage + 1, count)
}

// What the investigation itself wrote of a text: without the words said into its send and what was found beside
// it. A heading of its own that reads as the found one and has steps under it is not that.
fn own_words(text: &str) -> &str {
  let text = before_said(text);

  match text.rsplit_once(&JOB_REVIEW.run_on_heading) {
    Some((own, found)) if !STEP_LINE.is_match(found) => own,
    _ => text,
  }
}

// Whether a text holds the body of a plan's steps: a numbered line, and more than the titles of its parts.
pub(super) fn holds_steps(text: &str, parts: &[String]) -> bool {
  let own = own_words(text);

  if !STEP_LINE.is_match(own) {
    return false;
  }

  if parts.is_empty() {
    return true;
  }

  let body = parts.iter().fold(own.to_owned(), |body, part| body.replace(part.as_str(), ""));

  body.trim().chars().count() > parts.iter().map(|part| part.chars().count()).sum()
}

// The plan as the investigation's later `words` leave it (docs/job-review.md, 「Parts」). The plan before them is
// the words under review, or the finding once those are let go.
pub(super) fn settled_plan(standing: &Standing, words: &str) -> String {
  let parts = &standing.parts;
  let before = standing.words.as_deref().or(standing.finding.as_deref());
  let Some(before) = before.filter(|before| holds_steps(before, parts)) else {
    return words.to_owned();
  };

  if !holds_steps(words, parts) {
    return before.to_owned();
  }

  let length = |text: &str| own_words(text).trim().chars().count() as f64;

  if length(words) >= JOB_REVIEW.plan_whole_share * length(before) {
    return words.to_owned();
  }

  fill_marks(&JOB_REVIEW.plan_amended, &[("plan", before), ("later", words)])
}
