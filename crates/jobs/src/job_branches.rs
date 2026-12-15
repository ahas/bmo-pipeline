//! The branches of a job's fork (docs/job-review.md, 「Stages」): the job's row put under them, a seat, a session and
//! a run for each, and the join that gathers their reports once every one of them ended.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use agent_session::Sessions;
use policy::fill_marks;
use policy::job_review::{Condition, JOB_REVIEW, NodeKind, Pipeline};
use sea_orm::{DatabaseConnection, DatabaseTransaction, TransactionTrait};
use store::{one, run};

use crate::agency::RunStops;
use crate::control::work::{self, Branch, SPENT_ADDED};
use crate::job_review::{self, Handover, Said, Standing, TakenSeat, TakenSeats, WAIT_BRANCHES};
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, NodeProgress, Outcome, Progress, State};
use crate::seats;
use agency_server::order_run::dispatch::{self, Request};
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;

// The branches this process carries a turn of, or has sent out to: a branch is marked from before its seat is asked
// until its turn's end is taken. A mark says whether its branch was stopped meanwhile, its turn's end then nothing.
static CARRIED: LazyLock<Mutex<BTreeMap<(i64, String), bool>>> = LazyLock::new(Default::default);

fn carried() -> MutexGuard<'static, BTreeMap<(i64, String), bool>> {
  CARRIED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether this process carries a turn of a branch of the job now.
pub(crate) fn carries(id: i64) -> bool {
  carried().keys().any(|(job, _)| *job == id)
}

/// Whether the branch at `key`, whose turn this process carries, was stopped because another of its fork failed.
pub(crate) fn stopped(id: i64, key: &str) -> bool {
  carried().get(&(id, key.to_owned())).copied().unwrap_or(false)
}

// The name a branch's run goes out under.
fn run_name(id: i64, key: &str) -> String {
  format!("job-{id}{}{key}", seats::BRANCH_KEY)
}

/// The run names of the job's branches under way, none where it waits on no branch.
pub(crate) async fn runs(db: &DatabaseConnection, id: i64) -> Result<Vec<String>, String> {
  let Some((_, nodes, _)) = under_branches(db, id).await? else {
    return Ok(Vec::new());
  };
  let pipeline = pipeline_graph::of(Some(&nodes));

  Ok(
    pipeline_graph::under_way(&pipeline, &nodes)
      .iter()
      .map(|node| run_name(id, &node.key))
      .collect(),
  )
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
    let holds = |carried: &BTreeMap<(i64, String), bool>, key: &str| {
      carried.contains_key(&(id, key.to_owned())) || nodes.nodes[key].session.is_some()
    };
    let mut held = under_way.iter().filter(|node| holds(&carried, &node.key)).count();

    for node in under_way {
      if held >= JOB_REVIEW.branch_seats_most {
        break;
      }

      if !holds(&carried, &node.key) {
        carried.insert((id, node.key.clone()), false);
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
    let turn = match opening(&ground, id, &key).await {
      Ok(Some((branch, words))) => {
        work::launched_branch(&ground, sessions.clone(), id, &branch, &words).await
      }
      Ok(None) => Ok(None),
      Err(why) => {
        eprintln!("job {id}: its branch {key} was not sent out: {why}");
        Ok(None)
      }
    };

    if stopped(id, &key) {
      if let Ok(Some((_, _, _, spent))) = turn {
        work::spent_added(&ground.db, id, spent).await;
        work::add_job_cost(&ground.db, id, spent, None).await;
      }

      return let_off(ground, sessions, mark).await;
    }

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
    let handed =
      ended(ground.clone(), sessions.clone(), id, &key, answered, report.unwrap_or_default()).await;

    // Stopped while its end was being taken.
    if stopped(id, &key) {
      return let_off(ground, sessions, mark).await;
    }

    // Let go before the job's own turn is carried, which may fork into this branch again.
    drop(mark);

    if let Some(handed) = handed {
      job_review::carried_on(ground, sessions, id, handed).await;
    }
  })
}

// A stopped branch's task over: the cancellation raised over its run, which would refuse the branch's next one,
// taken back, its mark let go, and the branches that waited for that sent out.
async fn let_off<S: Sessions + 'static>(ground: Arc<Ground>, sessions: Arc<S>, mark: Mark) {
  let (id, key) = (mark.0, mark.1.clone());

  if let Err(why) = agency_server::queue::cancels::take_back(&ground.db, &run_name(id, &key)).await {
    eprintln!("job {id}: the stop of its branch {key} was not taken back: {}", why.detail);
  }

  drop(mark);
  dispatch(ground, sessions, id).await;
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

  if !waits || !due || work::stop_asked(ground, id).await {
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
// its seat given back, and what stands behind it put under way. A job that no longer waits on the branch, or was
// asked to stop, drops it. The job's own turn to carry on, where the branch failed back along its `fail` edge.
async fn ended<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  id: i64,
  key: &str,
  answered: bool,
  words: String,
) -> Option<Handover> {
  let standing = job_review::standing(&ground.db, id).await.ok()?;
  let waits = standing.state == "reviewing" && standing.waits.as_deref() == Some(WAIT_BRANCHES);
  let due = standing
    .nodes
    .as_ref()
    .and_then(|nodes| nodes.nodes.get(key))
    .is_some_and(|at| at.state == State::Running);

  if !waits || !due || work::stop_asked(&ground, id).await {
    return None;
  }

  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let (Some(node), Some(stage)) = (pipeline.find(key), pipeline_graph::stage_of(&pipeline, key, count))
  else {
    return None;
  };
  let said = job_review::heard_said(&ground.db, id, &standing, Some(key)).await;
  let outcome = match (&said, node.kind) {
    (Said::Stands { .. }, NodeKind::Check) if answered => Outcome::Pass,
    (Said::Stands { .. }, NodeKind::Work) if answered => Outcome::Done,
    _ => Outcome::Fail,
  };

  if outcome == Outcome::Fail {
    // A check says nothing of its step where it does not pass the work, so only a work node is told as unsaid.
    let found = match &said {
      Said::Moved => vec![JOB_REVIEW.run_on_moved.clone()],
      Said::Unsaid if node.kind == NodeKind::Work => vec![JOB_REVIEW.run_on_unsaid.clone()],
      _ => Vec::new(),
    };
    let words = job_review::told_with(&words, &found);

    return failed(&ground, id, &standing, key, &words).await;
  }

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
    Ok(None) => return None,
    Err(why) => {
      eprintln!("job {id}: the end of its branch {key} was not kept: {why}");
      return None;
    }
  };

  give_back(&ground, id, key, seat, "released: its branch ended").await;

  match went {
    Next::Waits => dispatch(ground, sessions, id).await,
    Next::Run { .. } | Next::End => joined(ground, sessions, id, key, &went, nodes).await,
    _ => eprintln!("job {id}: the end of its branch {key} leads nowhere: {went:?}"),
  }

  None
}

// The node `key` passed as `outcome` says, under the job's row lock, with the checks its word owed once the change is
// live kept beside it: where the job goes, the seat the branch held and where its nodes then stand.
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

  if let Said::Stands { live_checks } = said
    && let Some(stage) = pipeline_graph::stage_of(pipeline, key, count)
  {
    job_review::keep_live_checks(&held, id, stage, live_checks).await?;
  }

  keep_nodes(held, id, &nodes).await?;

  Ok(Some((went, seat, nodes)))
}

async fn give_back(ground: &Ground, id: i64, key: &str, seat: Option<String>, why: &str) {
  if let Some(seat) = seat
    && let Err(fault) = seats::of(ground).give_back(&seat, why).await
  {
    eprintln!("job {id}: the seat of its branch {key} was not given back: {fault}");
  }
}

// The branch at `key` failed: its fork's other branches are stopped and the join waits for none of them. The job
// goes back along the branch's `fail` edge where that has a loop left, else its report is put to the supervisor at
// the branch's stage. Either is written under the job's row lock, so no other branch's end is taken after.
async fn failed(ground: &Ground, id: i64, standing: &Standing, key: &str, words: &str) -> Option<Handover> {
  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let mut back = standing.nodes.clone()?;
  // Where this branch's failure leads turns on its own count of loops alone, so it is read before the lock and the
  // words of a rejection, which read the item, are made outside it.
  let went = pipeline_graph::branch_ended(&pipeline, &mut back, count, key, Outcome::Fail);
  // The failed branch's stage is the one its report, its ruling and the supervisor's moves are counted to.
  let mut at_branch = standing.clone();

  at_branch.stage = pipeline_graph::stage_of(&pipeline, key, count);

  let rejection = match went {
    Next::Loop { stage } => Some(job_review::rejection_of(ground, &at_branch, words, stage).await),
    _ => None,
  };
  let (held, mut nodes) = match under_branches(&ground.db, id).await {
    Ok(Some((held, nodes, _))) => (held, nodes),
    Ok(None) => return None,
    Err(why) => {
      eprintln!("job {id}: the failure of its branch {key} was not kept: {why}");
      return None;
    }
  };

  if nodes.nodes.get(key).is_none_or(|at| at.state != State::Running) {
    return None;
  }

  let beside: Vec<(String, Option<String>)> = pipeline_graph::under_way(&pipeline, &nodes)
    .into_iter()
    .map(|node| (node.key.clone(), nodes.nodes[&node.key].seat.clone()))
    .collect();
  let written = match rejection {
    Some(rejection) => {
      pipeline_graph::branch_ended(&pipeline, &mut nodes, count, key, Outcome::Fail);
      job_review::sent_back_row(&held, id, &at_branch, words, None, &rejection, &nodes)
        .await
        .map(|_| Ruled::Back(rejection))
    }
    None => {
      let words = match &went {
        Next::Refused(why) => format!("{words}\n\n{why}"),
        _ => words.to_owned(),
      };

      // The failed branch stays the node under way, so a turn the supervisor asks for works it; the rest wait.
      for (other, _) in &beside {
        if other != key {
          nodes.wait(other);
        }
      }

      if let Some(join) = pipeline_graph::join_of(&pipeline, key) {
        nodes.wait(&join.key);
      }

      at_branch.nodes = Some(nodes);

      let moved = job_review::examined(&at_branch, &words);

      job_review::examined_row(&held, id, &moved, &words, None)
        .await
        .map(|_| Ruled::Put(Box::new(moved)))
    }
  };
  let written = match written {
    Ok(ruled) => {
      // Before the writing stands, so a branch whose turn ends on reading it finds itself stopped already.
      cancel_beside(ground, id, key, &beside).await;
      held.commit().await.map(|()| ruled).map_err(|why| why.to_string())
    }
    Err(why) => Err(why.detail),
  };
  let ruled = match written {
    Ok(ruled) => ruled,
    Err(why) => {
      eprintln!("job {id}: the failure of its branch {key} was not written: {why}");
      return None;
    }
  };

  println!("job {id}: its branch {key} failed, so its join waits for no branch");

  for (branch, seat) in beside {
    give_back(ground, id, &branch, seat, "released: a branch of its fork failed").await;
  }

  match ruled {
    Ruled::Back(rejection) => Some(job_review::sent_back(ground, id, &at_branch, words, rejection).await),
    Ruled::Put(moved) => {
      job_review::put_to_supervisor(ground, id, &at_branch, &moved, went == Next::Bounded).await;

      None
    }
  }
}

// Where the job's row was written to go once a branch failed: back along its `fail` edge, or to its supervisor at
// the check the job stands at there.
enum Ruled {
  Back(job_review::Rejection),
  Put(Box<Standing>),
}

// The runs of the branches beside the failed one cancelled.
async fn cancel_beside(ground: &Ground, id: i64, failed: &str, beside: &[(String, Option<String>)]) {
  let stops = RunStops::of_ground(ground);

  for (key, _) in beside.iter().filter(|(key, _)| key != failed) {
    let carried = carried().get_mut(&(id, key.clone())).map(|stopped| *stopped = true).is_some();

    if carried && let Err(why) = stops.cancel(&run_name(id, key)).await {
      eprintln!("job {id}: its branch {key} was not stopped: {}", why.error);
    }
  }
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
  let gathered = match gathered(&ground, id, &standing, &join.key, None).await {
    Ok(gathered) => gathered,
    Err(why) => {
      eprintln!("job {id}: its join was not handed on: {why}");
      return;
    }
  };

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

      let content = content_behind(&ground, id, &mut standing, stage, count, &gathered).await;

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

// The reports of the branches that meet at the join `join`, each under its node's name. `own` is the node and report
// of a turn that just ended, whose entry may not be written yet.
async fn gathered(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  join: &str,
  own: Option<(&str, &str)>,
) -> Result<String, String> {
  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let mut reports = Vec::new();

  for node in pipeline_graph::branches_of(&pipeline, join) {
    let report = match own.filter(|(key, _)| *key == node.key) {
      Some((_, report)) => report.to_owned(),
      None => {
        let stage = pipeline_graph::stage_of(&pipeline, &node.key, count).unwrap_or_default();

        job_review::last_report(ground, id, standing.item, stage).await?
      }
    };

    reports.push(format!("### {}\n\n{report}", node.name));
  }

  Ok(reports.join("\n\n"))
}

// What the stage behind a join is handed of the reports its branches left.
async fn content_behind(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  stage: i64,
  count: usize,
  reports: &str,
) -> Result<String, String> {
  let mut content = job_review::handover_content(ground, id, standing, stage, count, reports).await?;

  // An implementation is handed the finding, so what the branches found goes beside it.
  if job_review::stage_key(&standing.pipeline(), stage, count) == Some("implementation") {
    content.push_str(&fill_marks(&JOB_REVIEW.stage_report, &[("report", reports)]));
  }

  Ok(content)
}

/// What stage `next` is handed as a turn of the job's own at stage `left` goes on to it with `report`: the reports
/// of every branch where `left` is a node of one, whose join the job then passed.
pub(crate) async fn content_on(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  left: i64,
  next: i64,
  count: usize,
  report: &str,
) -> Result<String, String> {
  let pipeline = standing.pipeline();
  let branch_of = |stage| {
    let node = pipeline_graph::node_at(&pipeline, stage, count)?;

    Some((node, pipeline_graph::join_of(&pipeline, &node.key)?))
  };
  let past = branch_of(left).filter(|(_, join)| branch_of(next).is_none_or(|(_, on)| on.key != join.key));
  let Some((ran, join)) = past else {
    return job_review::handover_content(ground, id, standing, next, count, report).await;
  };
  let reports = gathered(ground, id, standing, &join.key, Some((&ran.key, report))).await?;

  content_behind(ground, id, standing, next, count, &reports).await
}
