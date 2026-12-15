//! The branches of a job's fork (docs/job-review.md, 「Stages」): the job's row put under them, a seat, a session and
//! a run for each, and the join that gathers their reports once every one of them ended.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use agent_session::Sessions;
use policy::fill_marks;
use policy::job_review::{Condition, JOB_REVIEW, NodeKind, Pipeline};
use sea_orm::{DatabaseConnection, DatabaseTransaction, TransactionTrait};
use store::{one, run};

use crate::control::work::{self, Branch, SPENT_ADDED};
use crate::job_review::{self, Said, Standing, TakenSeat, TakenSeats, WAIT_BRANCHES};
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, NodeProgress, Outcome, Progress, State};
use crate::seats;
use agency_server::order_run::dispatch::{self, Request};
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;

// The branches this process carries a turn of, or has sent out to: a branch is marked from before its seat is asked
// until its turn's end is taken.
static CARRIED: LazyLock<Mutex<BTreeSet<(i64, String)>>> = LazyLock::new(Default::default);

fn carried() -> MutexGuard<'static, BTreeSet<(i64, String)>> {
  CARRIED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether this process carries a turn of a branch of the job now.
pub(crate) fn carries(id: i64) -> bool {
  carried().iter().any(|(job, _)| *job == id)
}

struct Mark(i64, String);

impl Drop for Mark {
  fn drop(&mut self) {
    carried().remove(&(self.0, std::mem::take(&mut self.1)));
  }
}

/// Why a job on `worker` does not fork, where it does not: `carries` says whether places stand to carry its turns.
pub(crate) async fn cannot_fork(ground: &Ground, worker: &str, carries: bool) -> Option<String> {
  if !carries {
    return Some(JOB_REVIEW.run_on_unplaced.clone());
  }

  // A branch's seat names no checkout to stand beside, so the line could not pick one on the checkout's node.
  match agency_server::queue::workers::worker_row(&ground.db, worker).await {
    Ok(row) => row.and_then(|row| row.node).filter(|node| !node.trim().is_empty()).map(|node| {
      format!(
        "The job's checkout stands on node {node}, where no branch can take a seat of its own, so its pipeline does \
         not fork."
      )
    }),
    Err(why) => Some(format!("The job's checkout could not be read, so its pipeline does not fork: {}", why.detail)),
  }
}

/// The job's row put under the branches `nodes` has under way, in a plan of `stages`, the fork node's `report` kept
/// as what the head of each is handed and `checks` as what its word owed once the change is live; the seat the job
/// held given back. False where the job no longer stood to be written.
pub(crate) async fn fork(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  (stages, nodes): (Vec<String>, Progress),
  report: &str,
  spent: Option<Spent>,
  checks: Option<&[String]>,
) -> Result<bool, String> {
  let pipeline = pipeline_graph::of(Some(&nodes));
  let from = standing.stage.unwrap_or_default();

  // The join's next stage is handed the finding as every stage after the investigation is.
  if job_review::stage_key(&pipeline, from, standing.stages.len()) == Some("investigation") {
    standing.finding = Some(report.to_owned());
  }

  if let Some(checks) = checks {
    standing.live_checks.insert(from, checks.to_vec());
  }

  standing.stage = nodes.stage(&pipeline, stages.len());
  standing.stages = stages;
  standing.nodes = Some(nodes);
  standing.round = 1;
  standing.waits = Some(WAIT_BRANCHES.to_owned());
  standing.check = None;

  let written = run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = 1, "review_waits" = $3,
           "review_turn" = NULL, "review_check" = NULL, "review_words" = NULL, "review_told" = NULL,
           "review_since" = NULL, "turn_words" = NULL, "report" = $5, "state" = 'reviewing',
           "review_session" = NULL, "review_finding" = $11, "review_nodes" = $12, "review_live_checks" = $13,
           {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running', 'reviewing')"#
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      standing.stage.into(),
      WAIT_BRANCHES.into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      report.to_owned().into(),
      id.into(),
      spent.as_ref().and_then(|spent| spent.input_tokens).into(),
      spent.as_ref().and_then(|spent| spent.output_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_read_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_write_tokens).into(),
      standing.finding.clone().into(),
      standing.nodes.as_ref().map(job_review::written_nodes).into(),
      serde_json::to_string(&standing.live_checks).ok().into(),
    ],
  )
  .await
  .map_err(|why| why.detail)?;

  if written == 0 {
    return Ok(false);
  }

  // The row stands forked, so a seat that would not be given back is left to the job's end rather than stopping
  // its branches.
  let seats = seats::of(ground);
  let given = match seats.newest(&format!("{}{id}", dispatch::JOB_OWNER), "active").await {
    Ok(Some(held)) => seats.give_back(&held.token, "released: its pipeline forks").await,
    Ok(None) => Ok(()),
    Err(why) => Err(why),
  };

  if let Err(why) = given {
    eprintln!("job {id}: its seat was not given back as its pipeline forked: {why}");
  }

  println!("job {id}: its pipeline forked at stage {from}");

  Ok(true)
}

// What a job that waits on its branches keeps of them, read in a transaction that holds the job's row; none where
// the job waits on no branch.
async fn under_branches(
  db: &DatabaseConnection,
  id: i64,
) -> Result<Option<(DatabaseTransaction, Progress, TakenSeats)>, String> {
  let fault = |why: &dyn std::fmt::Display| format!("job {id}: its branches could not be read: {why}");
  let held = db.begin().await.map_err(|why| fault(&why))?;
  let Some(row) = one(
    &held,
    r#"SELECT "review_nodes", "stage_taken" FROM "jobs"
       WHERE "id" = $1 AND "state" = 'reviewing' AND "review_waits" = $2 FOR UPDATE"#,
    vec![id.into(), WAIT_BRANCHES.into()],
  )
  .await
  .map_err(|why| fault(&why.detail))?
  else {
    return Ok(None);
  };
  let text = |column: &str| row.try_get::<Option<String>>("", column).map_err(|why| fault(&why));
  let Some(nodes) = text("review_nodes")? else {
    return Ok(None);
  };
  let nodes = serde_json::from_str(&nodes).map_err(|why| fault(&why))?;
  let taken = match text("stage_taken")? {
    Some(taken) => serde_json::from_str(&taken).map_err(|why| fault(&why))?,
    None => TakenSeats::default(),
  };

  Ok(Some((held, nodes, taken)))
}

async fn keep_nodes(held: DatabaseTransaction, id: i64, nodes: &Progress) -> Result<(), String> {
  run(
    &held,
    r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = $2"#,
    vec![job_review::written_nodes(nodes).into(), id.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  held
    .commit()
    .await
    .map_err(|why| format!("job {id}: its branches were not kept: {why}"))
}

// The running node `key` changed as `change` does, under the job's row lock; false where the job waits on no such
// branch.
async fn changed(
  db: &DatabaseConnection,
  id: i64,
  key: &str,
  change: impl FnOnce(&mut NodeProgress),
) -> Result<bool, String> {
  let Some((held, mut nodes, _)) = under_branches(db, id).await? else {
    return Ok(false);
  };
  let Some(at) = nodes.nodes.get_mut(key).filter(|at| at.state == State::Running) else {
    return Ok(false);
  };

  change(at);
  keep_nodes(held, id, &nodes).await?;

  Ok(true)
}

/// The token of the seat request the branch at `key` holds.
pub(crate) async fn seat_of(db: &DatabaseConnection, id: i64, key: &str) -> Result<Option<String>, String> {
  Ok(
    under_branches(db, id)
      .await?
      .and_then(|(_, mut nodes, _)| nodes.nodes.remove(key))
      .and_then(|at| at.seat),
  )
}

/// The seat request the branch at `key` asked kept on its node; false where the job waits on no such branch.
pub(crate) async fn keep_seat(
  db: &DatabaseConnection,
  id: i64,
  key: &str,
  token: &str,
) -> Result<bool, String> {
  changed(db, id, key, |at| at.seat = Some(token.to_owned())).await
}

/// The seat a branch was let in on kept as its stage's own.
pub(crate) async fn seat_taken(
  db: &DatabaseConnection,
  id: i64,
  branch: &Branch,
  let_in: &Request,
) -> Result<(), String> {
  let Some((held, _, mut taken)) = under_branches(db, id).await? else {
    return Ok(());
  };
  let named = |text: &str| (!text.is_empty()).then(|| text.to_owned());

  taken.insert(
    branch.stage,
    TakenSeat {
      role: Some(branch.role.clone()),
      agent: let_in.seat.clone(),
      provider: named(&let_in.provider),
      model: named(&let_in.model),
    },
  );
  run(
    &held,
    r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(&taken).unwrap_or_default().into(), id.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  held
    .commit()
    .await
    .map_err(|why| format!("job {id}: a branch's seat was not kept: {why}"))
}

/// The session, run name and ledger run of a branch's turn as it goes out, kept on its node; an error where the job
/// no longer waits on that branch.
pub(crate) async fn turn_began(
  db: &DatabaseConnection,
  id: i64,
  key: &str,
  session: &str,
  run_name: &str,
  ledger: i64,
) -> Result<(), String> {
  let kept = changed(db, id, key, |at| {
    at.session = Some(session.to_owned());
    at.run = Some(run_name.to_owned());
    at.ledger = Some(ledger);
  })
  .await?;

  match kept {
    true => Ok(()),
    false => Err(format!("job {id} no longer waits on its branch {key}")),
  }
}

/// Sends out every branch of the job that is under way and has no session, in the order the graph names them, while
/// the job holds fewer seats for its branches than the policy's most.
pub async fn dispatch<S: Sessions + 'static>(ground: Arc<Ground>, sessions: Arc<S>, id: i64) {
  let standing = match job_review::standing(&ground.db, id).await {
    Ok(standing) => standing,
    Err(why) => {
      eprintln!("job {id}: its branches were not sent out: {}", why.error);
      return;
    }
  };

  if standing.state != "reviewing" || standing.waits.as_deref() != Some(WAIT_BRANCHES) {
    return;
  }

  let Some(nodes) = &standing.nodes else { return };
  let pipeline = standing.pipeline();
  let mut marks = Vec::new();

  {
    let mut carried = carried();
    let under_way = pipeline_graph::under_way(&pipeline, nodes);
    let holds = |carried: &BTreeSet<(i64, String)>, key: &str| {
      carried.contains(&(id, key.to_owned())) || nodes.nodes[key].session.is_some()
    };
    let mut held = under_way.iter().filter(|node| holds(&carried, &node.key)).count();

    for node in under_way {
      if held >= JOB_REVIEW.branch_seats_most {
        break;
      }

      if !holds(&carried, &node.key) {
        carried.insert((id, node.key.clone()));
        marks.push(Mark(id, node.key.clone()));
        held += 1;
      }
    }
  }

  for mark in marks {
    tokio::spawn(branch_turn(ground.clone(), sessions.clone(), mark));
  }
}

// One branch's turn from its words to its end. Boxed, since its end sends out the branches that wait.
fn branch_turn<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  mark: Mark,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
  Box::pin(async move {
    let (id, key) = (mark.0, mark.1.clone());
    let (branch, words) = match opening(&ground, id, &key).await {
      Ok(Some(opening)) => opening,
      Ok(None) => return,
      Err(why) => {
        eprintln!("job {id}: its branch {key} was not sent out: {why}");
        return;
      }
    };
    let turn = work::launched_branch(&ground, sessions.clone(), id, &branch, &words).await;

    if work::was_let_go(&turn) {
      drop(mark);

      match changed(&ground.db, id, &key, |at| at.session = None).await {
        Ok(true) => dispatch(ground, sessions, id).await,
        Ok(false) => {}
        Err(why) => eprintln!("job {id}: its branch {key} was not sent out again: {why}"),
      }

      return;
    }

    let end = match turn {
      Ok(Some(end)) => end,
      // The job was called off before the turn came to an end.
      Ok(None) => return,
      Err(why) => ("stopped".to_owned(), Some("failed".to_owned()), Some(why), None),
    };
    let (state, outcome, report, spent) = end;
    let answered = state == "ended" && outcome.is_none();

    work::spent_added(&ground.db, id, spent).await;
    work::add_job_cost(&ground.db, id, spent, None).await;
    ended(ground, sessions, id, &key, answered, report.unwrap_or_default()).await;
    drop(mark);
  })
}

// The branch at `key` and the words its turn opens on: the job's prompt, the head of its stage, the report of the
// node before it and its step. None where it is no longer under way or already has a session.
async fn opening(ground: &Ground, id: i64, key: &str) -> Result<Option<(Branch, String)>, String> {
  let mut standing = job_review::standing(&ground.db, id).await.map_err(|why| why.error)?;
  let waits = standing.state == "reviewing" && standing.waits.as_deref() == Some(WAIT_BRANCHES);
  let due = standing
    .nodes
    .as_ref()
    .and_then(|nodes| nodes.nodes.get(key))
    .is_some_and(|at| at.state == State::Running && at.session.is_none());

  if !waits || !due {
    return Ok(None);
  }

  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let (Some(node), Some(stage)) = (pipeline.find(key), pipeline_graph::stage_of(&pipeline, key, count))
  else {
    return Err(format!("pipeline {} holds no stage for node {key}", pipeline.name));
  };
  let report = report_before(ground, id, &standing, &pipeline, key).await?;
  let content = job_review::handover_content(ground, id, &mut standing, stage, count, &report).await?;
  let words = job_review::stage_words(ground, &standing, stage, &content).await;

  // A turn going out has said nothing yet of its work being done.
  agency_server::queue::settings::forget(&ground.db, &job_review::said_done_key(id, Some(key)))
    .await
    .map_err(|why| why.detail)?;

  Ok(Some((
    Branch {
      node: node.key.clone(),
      role: node.agent.clone(),
      stage,
    },
    words,
  )))
}

// The report the node at `key` of a branch goes on from: the fork node's, which the job's row keeps, for the head
// of a branch, else the report of the node before it.
async fn report_before(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  pipeline: &Pipeline,
  key: &str,
) -> Result<String, String> {
  let Some(before) = pipeline_graph::before(pipeline, key) else {
    return Ok(String::new());
  };
  let ways = pipeline
    .edge
    .iter()
    .filter(|edge| edge.from == before.key && edge.when != Condition::Fail);

  if ways.count() > 1 {
    let row = one(&ground.db, r#"SELECT "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .map_err(|why| why.detail)?;

    return Ok(
      row
        .and_then(|row| row.try_get::<Option<String>>("", "report").ok().flatten())
        .unwrap_or_default(),
    );
  }

  let stage = pipeline_graph::stage_of(pipeline, &before.key, standing.stages.len()).unwrap_or_default();

  job_review::last_report(ground, id, standing.item, stage).await
}

// The end of the turn of the branch at `key`: its report written under its stage, its node ended as its word says,
// its seat given back, and what stands behind it put under way. A job that no longer waits on the branch drops it.
async fn ended<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  id: i64,
  key: &str,
  answered: bool,
  words: String,
) {
  let Ok(standing) = job_review::standing(&ground.db, id).await else { return };

  if standing.state != "reviewing" || standing.waits.as_deref() != Some(WAIT_BRANCHES) {
    return;
  }

  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let (Some(node), Some(stage)) = (pipeline.find(key), pipeline_graph::stage_of(&pipeline, key, count))
  else {
    return;
  };
  let said = job_review::heard_said(&ground.db, id, &standing, Some(key)).await;
  let outcome = match (&said, node.kind) {
    (Said::Stands { .. }, NodeKind::Check) if answered => Outcome::Pass,
    (Said::Stands { .. }, NodeKind::Work) if answered => Outcome::Done,
    _ => Outcome::Fail,
  };
  let labels = job_review::head_labels(&ground.db, id, &standing).await;

  // Written before the node is, so the branch that ends last finds every report the join gathers.
  job_review::entry_at(
    ground.vars(),
    id,
    &standing,
    Some(stage),
    "report",
    &words,
    &standing.worker,
    labels,
  )
  .await;

  let (went, seat, nodes) = match branch_done(&ground.db, id, count, &pipeline, key, outcome, &said).await {
    Ok(Some(done)) => done,
    Ok(None) => return,
    Err(why) => {
      eprintln!("job {id}: the end of its branch {key} was not kept: {why}");
      return;
    }
  };

  if let Some(seat) = seat
    && let Err(why) = seats::of(&ground).give_back(&seat, "released: its branch ended").await
  {
    eprintln!("job {id}: the seat of its branch {key} was not given back: {why}");
  }

  match went {
    Next::Waits => dispatch(ground, sessions, id).await,
    Next::Run { .. } | Next::End => joined(ground, sessions, id, key, &went, nodes).await,
    _ => println!("job {id}: its branch {key} failed, and its join waits"),
  }
}

// The node `key` ended as `outcome` says, under the job's row lock, with the checks its word owed once the change is
// live kept beside it: where the job goes, the seat the branch held and where its nodes then stand. A way that sends
// no branch on leaves the nodes as they were.
async fn branch_done(
  db: &DatabaseConnection,
  id: i64,
  count: usize,
  pipeline: &Pipeline,
  key: &str,
  outcome: Outcome,
  said: &Said,
) -> Result<Option<(Next, Option<String>, Progress)>, String> {
  let Some((held, mut nodes, _)) = under_branches(db, id).await? else {
    return Ok(None);
  };
  let Some(at) = nodes.nodes.get(key).filter(|at| at.state == State::Running) else {
    return Ok(None);
  };
  let seat = at.seat.clone();
  let went = pipeline_graph::branch_ended(pipeline, &mut nodes, count, key, outcome);

  if !matches!(went, Next::Waits | Next::Run { .. } | Next::End) {
    return Ok(Some((went, seat, nodes)));
  }

  if let Said::Stands { live_checks } = said
    && let Some(stage) = pipeline_graph::stage_of(pipeline, key, count)
  {
    job_review::keep_live_checks(&held, id, stage, live_checks).await?;
  }

  keep_nodes(held, id, &nodes).await?;

  Ok(Some((went, seat, nodes)))
}

// Every branch of the join the node `key` leads into ended: their reports, each under its node's name, go on to the
// stage behind the join, or to the close and the job's end where none stands there.
async fn joined<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  id: i64,
  key: &str,
  went: &Next,
  nodes: Progress,
) {
  let Ok(mut standing) = job_review::standing(&ground.db, id).await else { return };

  if standing.state != "reviewing" {
    return;
  }

  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let Some(join) = pipeline_graph::after_node(&pipeline, key) else { return };
  let mut reports = Vec::new();

  for node in pipeline_graph::branches_of(&pipeline, &join.key) {
    let stage = pipeline_graph::stage_of(&pipeline, &node.key, count).unwrap_or_default();

    match job_review::last_report(&ground, id, standing.item, stage).await {
      Ok(report) => reports.push(format!("### {}\n\n{report}", node.name)),
      Err(why) => {
        eprintln!("job {id}: its join was not handed on: {why}");
        return;
      }
    }
  }

  let gathered = reports.join("\n\n");

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "report" = $1 WHERE "id" = $2"#,
    vec![gathered.clone().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the reports its branches left were not kept: {}", why.detail);
  }

  standing.nodes = Some(nodes);
  standing.round = 1;
  standing.waits = None;
  standing.words = Some(gathered.clone());

  let handed = match *went {
    Next::Run { stage } => {
      standing.stage = Some(stage);

      let content = job_review::handover_content(&ground, id, &mut standing, stage, count, &gathered).await;
      let content = content.map(|mut content| {
        // An implementation is handed the finding, so what the branches found goes beside it.
        if job_review::stage_key(&pipeline, stage, count) == Some("implementation") {
          content.push_str(&fill_marks(&JOB_REVIEW.stage_report, &[("report", &gathered)]));
        }

        content
      });

      match content {
        Ok(content) => {
          let words = job_review::stage_words(&ground, &standing, stage, &content).await;

          moves::moved(&ground.db, id, moves::RAN_ON, "agency", Some(stage), standing.round).await;
          println!("job {id}: its branches joined, on to stage {stage}");
          job_review::carried_on_new(ground.clone(), Some(sessions), id, &standing, words)
            .await
            .map_err(|why| why.error)
        }
        Err(why) => Err(why),
      }
    }
    _ => {
      standing.stage = None;
      println!("job {id}: its branches joined, past its last stage");
      job_review::closed_or_ended(ground.clone(), Some(sessions), id, &mut standing)
        .await
        .map_err(|why| why.error)
    }
  };

  if let Err(why) = handed {
    eprintln!("job {id}: its join was not handed on: {why}");
  }

  if let Ok((member, _)) = work::job(&ground.db, id).await {
    work::publish(&ground, "job.changed", member);
  }
}
