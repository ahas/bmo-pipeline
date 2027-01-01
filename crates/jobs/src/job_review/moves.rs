use super::checks::{Heard, Told, check_moved, check_owed};
use super::close_notes::close_notes;
use super::heads::{HandedClose, handed_close, let_carried_heads_go, set_handed_close, unmerged};
use super::merge_hold;
use super::plan::{holds_steps, plan_asked, plan_of_job, rework_asked, settled_plan, settles_plan};
use super::questions::{escalated, put_blocked};
use super::record::{entry, parts_entry};
use super::run_on::sent_back_open;
use super::said::{Said, close_words};
use super::sends::{carried_out, carried_stage, reclaimed};
use super::standing::{Standing, standing, written_nodes};
use super::words::{continued_words, continuing, stage_words};
use super::{QUESTION, WAIT_BEGINS, WAIT_CLOSE, WORK, actor_of};
use crate::control::work::{job, publish, written_end};
use crate::control::{bad_request, refused};
use crate::job_branches;
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, Outcome};
use crate::sessions::{self, JobSessions};
use crate::watches::closes;
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{JobReviewAsk, JobReviewed, JobState, ReviewPosition};
use policy::fill_marks;
use policy::job_review::{JOB_REVIEW, NodeKind, Pipeline};
use sea_orm::DatabaseConnection;
use serde_json::json;
use server_base::job_facts::CLOSE;
use std::collections::BTreeMap;
use std::sync::Arc;
use store::{one, run};

// What the orderer may do with a report under review; agency's own review asks and passes with the same moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action {
  Ask,
  Correct,
  Reject,
  Pass,
  Escalate,
}

impl Action {
  fn read(word: &str) -> Option<Self> {
    match word {
      "ask" => Some(Self::Ask),
      "correct" => Some(Self::Correct),
      "reject" => Some(Self::Reject),
      "pass" => Some(Self::Pass),
      "escalate" => Some(Self::Escalate),
      _ => None,
    }
  }
}

/// A job's report examined by its orderer (docs/job-review.md, 「What the orderer may do」).
pub struct ReviewJob;

impl Route for ReviewJob {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/job-reviews";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: JobReviewAsk = serde_json::from_value(call.body().await?)
      .map_err(|why| bad_request(format!("a job's review: {why}")))?;
    let Some(action) = Action::read(ask.action.trim()) else {
      return Err(bad_request(format!(
        "a job's review takes ask, correct, reject, pass or escalate, not {}",
        ask.action
      )));
    };
    let text = ask.text.as_deref().map(str::trim).unwrap_or_default().to_owned();

    if action != Action::Pass && text.is_empty() {
      return Err(bad_request(format!("a job's review: {} names its words in text", ask.action.trim())));
    }

    // A report written again belongs to the pass that ends the examination of it: nothing else carries a verdict
    // that lets the work's own words stand as they were (docs/job-review.md, 「The checks」).
    let corrected = ask.report.as_deref().map(str::trim).unwrap_or_default().to_owned();

    if !corrected.is_empty() && action != Action::Pass {
      return Err(bad_request(format!(
        "a job's review: only `pass` carries a `report` written again; {} names its verdict in text",
        ask.action.trim()
      )));
    }

    crate::control::room_bound::job(call.ground(), &ask.agent_name, ask.job_id).await?;

    let ground = call.shared_ground();
    let sessions = sessions::of_call(&call);
    let id = ask.job_id;
    let standing = acted(
      ground,
      sessions,
      &ask.agent_name,
      id,
      action,
      Handed {
        text: &text,
        corrected: &corrected,
      },
    )
    .await?;

    Ok(answer(StatusCode::OK, json!(answered(id, &standing))))
  }
}

/// The owner's own pass of a job under review, from the console's merge button (docs/job-review.md, 「The owner's
/// pass」): the pass the orderer would make, carried in the owner's name with no send of his to carry it, so a pass
/// at the last stage hands the job its close.
pub struct OwnerPass;

impl Route for OwnerPass {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/jobs/{jobId}/owner-pass";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let Some(id) = call.param("jobId").and_then(|id| id.parse::<i64>().ok()) else {
      return Err(bad_request("a job's id is required"));
    };
    let standing = acted(
      call.shared_ground(),
      sessions::of_call(&call),
      &JOB_REVIEW.owner_name,
      id,
      Action::Pass,
      Handed {
        text: &JOB_REVIEW.owner_pass_words,
        corrected: "",
      },
    )
    .await?;

    Ok(answer(StatusCode::OK, json!(answered(id, &standing))))
  }
}

agency_server::moved!(OwnerPass {
  id: "createJobsByJobIdOwnerPass",
  tag: "assignments-and-jobs",
  summary: "The owner passes the stage of a job under review himself, from the console, as its orderer would; a pass at the last stage hands the job its close.",
  params: [JOB_ID_IN_PATH],
  answers: [200: JobReviewed],
  codes: ["bad-request", "no-job", "not-reviewing", "awaits-owner", "conflict", "upstream-failed"],
});

/// The move the orderer's call made, as that call answers it (docs/job-review.md, 「What the orderer may do」):
/// the job's id and item, the state its own writing left it in and the review's position as that one writing put
/// it, with nothing of its report, its steps or its spend, which the review's instruction told or a read of the
/// job answers. The send a move asks for goes out apart from this answer, so what that send brings back, or an end
/// it came to, is told by the next instruction or by the job's own end and moves nothing of it.
fn answered(id: i64, standing: &Standing) -> JobReviewed {
  JobReviewed {
    id,
    item_id: standing.item,
    state: if standing.state == "ended" { JobState::Ended } else { JobState::Reviewing },
    review: ReviewPosition {
      stage: standing.stage,
      stages: (standing.stages.len() as i64).max(1),
      round: standing.round,
      check: standing.check.clone(),
      rejections: standing.rejections,
      question: standing.question,
    },
  }
}

agency_server::moved!(ReviewJob {
  id: "createJobReviews",
  tag: "assignments-and-jobs",
  summary: "Examine a job's report under review, as a supervisor asks: ask the worker, send the work back, pass the check due, or put the work to the owner once it was sent back as often as the review's ceiling.",
  body: JobReviewAsk,
  answers: [200: JobReviewed],
  codes: [
    "bad-request",
    "forbidden",
    "no-job",
    "not-reviewing",
    "awaits-owner",
    "escalation-early",
    "conflict",
    "upstream-failed",
  ],
});

/// The words a move hands on: its own, and the report the examiner wrote again where the move is a pass.
pub(super) struct Handed<'a> {
  pub(super) text: &'a str,
  pub(super) corrected: &'a str,
}

// The move made: refused where it does not fit the job, else written in one statement and answered as that
// writing put the review, with the send it asks for started apart
// from the answer.
pub(super) async fn acted(
  ground: Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  agent: &str,
  id: i64,
  action: Action,
  handed: Handed<'_>,
) -> Result<Standing, Refused> {
  let Handed { text, corrected } = handed;
  let db = &ground.db;
  let mut standing = standing(db, id).await?;

  if standing.state != "reviewing" {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-reviewing",
      format!("job {id} is {}, not under review", standing.state),
    ));
  }

  // A send the review asked for is going out, its checkout being taken again first: nothing is examined until
  // its words come back.
  if standing.step.is_some() {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-reviewing",
      format!("job {id}'s review has a send going out, and its words are not back yet"),
    ));
  }

  if let Some(question) = standing.question {
    return Err(refused(
      StatusCode::CONFLICT,
      "awaits-owner",
      format!("job {id} waits on the owner's question #{question}"),
    ));
  }

  let check = standing.check.clone().unwrap_or_default();
  let owed = check_owed(db, standing.item).await;
  let item = standing.item;
  let who = actor_of(agent);
  let pipeline = standing.pipeline();
  let at = standing
    .stage
    .and_then(|stage| pipeline_graph::node_at(&pipeline, stage, standing.stages.len()));

  // A tool node runs no session, so nothing can be asked of it or put into its hands.
  if matches!(action, Action::Ask | Action::Correct) && at.is_some_and(|node| node.kind == NodeKind::Tool) {
    return Err(refused(
      StatusCode::CONFLICT,
      "tool-node",
      format!("job {id}'s stage calls a tool and runs no send, so nothing can be asked or corrected there"),
    ));
  }

  let making = Making {
    ground: &ground,
    sessions,
    agent,
    who,
    id,
    text,
    check: &check,
  };

  match action {
    Action::Ask => ask_move(&making, &standing).await?,
    // A correction is the examiner's own sentence put into the work's hands: the round moves on and a send goes
    // out, and the count of times the work was sent back does not (docs/job-review.md, 「The checks」).
    Action::Correct => correct_move(&making, &mut standing).await?,
    // A review node's rejection takes its `fail` edge back to the node it examines; where the edge was taken its
    // most, the work is put to the supervisor as a question (docs/job-review.md, 「Stages」).
    Action::Reject if at.is_some_and(|node| node.kind == NodeKind::Review) => {
      node_reject_move(&making, &mut standing, &pipeline).await?;
    }
    Action::Reject => reject_move(&making, &mut standing).await?,
    Action::Pass => standing = pass_move(&making, standing, corrected).await?,
    Action::Escalate => escalate_move(&making, &mut standing).await?,
  }

  check_moved(db, ground.vars(), item, owed).await;

  let (member, _) = job(db, id).await?;

  publish(&ground, "job.changed", member);

  Ok(standing)
}

// How many times the work of the stage the job stands at is sent back before it is put to the owner.
pub(super) fn most_sent_back(standing: &Standing) -> i64 {
  let pipeline = standing.pipeline();

  standing
    .stage
    .and_then(|stage| pipeline_graph::node_at(&pipeline, stage, standing.stages.len()))
    .map_or(JOB_REVIEW.escalate_after, |node| pipeline_graph::send_back_most(&pipeline, &node.key))
}

// The report's check passed, and with it the stage: the next stage, the close the examination reached, the wait
// for the live system, the final report or the job's end following.
pub(super) async fn passed(
  ground: Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  agent: &str,
  id: i64,
  mut standing: Standing,
  plan: Vec<String>,
) -> Result<Standing, Refused> {
  // Nothing is written here: the check the report stood on is let go by the writing that carries the job on —
  // the send going out, the wait standing, or the end — so a way on the store refuses leaves the check due and
  // told again rather than a row standing under review with nothing owed on it (docs/job-review.md,
  // 「The checks」). Every branch of a pass lets that check go: only a question's send leaves it standing.
  // A wait standing beside a check is stale: the writing that begins it again lets the check go.
  if standing.check.take().is_some() {
    standing.waits = None;
  }

  let count = plan.len();
  let mut nodes = standing.nodes_in(count);
  let went = nodes
    .as_mut()
    .map(|nodes| pipeline_graph::next(&standing.pipeline(), nodes, count, Outcome::Pass));

  // What this round answered is not kept as a mark on the send, which the report itself lets go: what is owed
  // next is read from what stands owed — the job's checkouts against their mains, the item's record of closes,
  // and the plan's own mark (docs/job-review.md, 「The close's send」).
  match (standing.stage, went) {
    // The stage passed: the next is handed over.
    (Some(stage), Some(Next::Run { stage: next })) => {
      standing.stage = Some(next);
      standing.nodes = nodes;
      standing.round = 1;
      standing.waits = None;
      let report = standing.words.clone().unwrap_or_default();
      let continues = continuing(&standing, next, plan.len()).is_some();
      let content = job_branches::content_on(&ground, id, &mut standing, stage, next, plan.len(), &report)
        .await
        .map_err(Refused::failed)?;
      let words = match continues {
        true => continued_words(&ground, &standing, next, &content).await,
        false => stage_words(&ground, &standing, next, &content).await,
      };

      carried_stage(ground.clone(), sessions, id, &standing, words, continues).await?;
      parts_entry(ground.vars(), id, &standing, stage).await;

      Ok(standing)
    }
    (Some(stage), Some(Next::Fork { .. })) => {
      let cannot = job_branches::cannot_fork(&ground, &standing.worker, sessions.is_some()).await;
      let (Some(sessions), Some(nodes), None) = (sessions, nodes, &cannot) else {
        return Err(refused(StatusCode::CONFLICT, "parallel-branches", cannot.unwrap_or_default()));
      };
      let report = standing.words.clone().unwrap_or_default();
      let parked = standing.parked;
      let stages = standing.stages.clone();

      standing.parked = false;

      if job_branches::fork(&ground, id, &mut standing, (stages, nodes), (&report, &report), None, None)
        .await
        .map_err(Refused::failed)?
      {
        parts_entry(ground.vars(), id, &standing, stage).await;

        let (assignment, worker) = (standing.assignment, standing.worker.clone());

        tokio::spawn(async move {
          if parked && !reclaimed(&ground, id, assignment, &worker, false).await {
            return;
          }

          job_branches::dispatch(ground, sessions, id).await;
        });
      }

      Ok(standing)
    }
    (_, Some(Next::Refused(why))) => Err(refused(StatusCode::CONFLICT, "pipeline-refused", why)),
    // The work passed: the close is handed over where the change still waits on it, and the job ends once that
    // close's report passed. No stage is kept after the verifier's pass, so a rework of a refused close passes
    // here too (docs/job-review.md, 「The close's send」).
    _ => {
      if close_sent(ground.clone(), sessions.clone(), id, &mut standing).await? {
        return Ok(standing);
      }

      ending(ground, id, &mut standing, agent).await.map(|()| standing)
    }
  }
}

/// A job whose work stands past its last stage with nothing left to examine: the close handed over where a commit
/// waits on it, else the job ended as agency's own.
pub(crate) async fn closed_or_ended<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &mut Standing,
) -> Result<(), Refused> {
  run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stage" = NULL, "review_nodes" = $1 WHERE "id" = $2"#,
    vec![standing.nodes.as_ref().map(written_nodes).into(), id.into()],
  )
  .await?;

  if close_sent(ground.clone(), sessions, id, standing).await? {
    return Ok(());
  }

  ending(ground, id, standing, &JOB_REVIEW.actor).await
}

/// The plan a pass goes on with, read as it stands now rather than as the launch kept it: the parts the
/// investigation named are in it whether the report ran on or came to the orderer, and no pass puts the launch's
/// plan back over them (docs/job-review.md, 「Parts」). It is read before the verdict is written.
pub(super) fn plan_for(standing: &mut Standing) -> Vec<String> {
  let plan = plan_of_job(standing);

  standing.stages.clone_from(&plan);

  plan
}

// The report of the last send taken whole, and the job's end following.
pub(super) async fn ending(
  ground: Arc<Ground>,
  id: i64,
  standing: &mut Standing,
  agent: &str,
) -> Result<(), Refused> {
  // Only the pass that moves the row off `reviewing` ends the job: a pass reading the same wait again before its
  // end is seen writes no second record of it (docs/job-review.md, 「The close's send」).
  let claimed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "state" = 'ended', "review_waits" = NULL, "review_step" = NULL
         WHERE "id" = $1 AND "state" = 'reviewing'"#,
    vec![id.into()],
  )
  .await?;

  standing.state = "ended".to_owned();

  if claimed == 0 {
    return Ok(());
  }

  let words = last_words(&ground.db, id, standing).await?;

  entry(
    ground.vars(),
    id,
    standing,
    "accepted",
    words.as_deref().unwrap_or_default(),
    agent,
    json!({}),
  )
  .await;
  println!("job {id}: its review took the work after {} rejections", standing.rejections);
  written_end(&ground, id, "ended", None, words, None).await;

  Ok(())
}

// The words the review stands on. A pass that reads the close's wait off the row keeps none there: the report the
// last send left is the one carried, as a supervisor's pass carries the report it read.
async fn last_words(
  db: &DatabaseConnection,
  id: i64,
  standing: &Standing,
) -> Result<Option<String>, store::Fault> {
  match standing.words.as_deref() {
    Some(words) if !words.trim().is_empty() => Ok(standing.words.clone()),
    _ => Ok(
      one(db, r#"SELECT "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
        .await?
        .and_then(|row| row.try_get::<Option<String>>("", "report").ok().flatten())
        .or_else(|| standing.words.clone()),
    ),
  }
}

/// The examination reached the close: the commits the job holds outside their main branches are permitted one
/// per repository, under the supervisors' own caller, and the close's send goes out. Answers whether it handed a
/// send over or left the wait standing; where the job holds nothing unmerged, nothing is permitted and no send
/// goes out, and where one of its repositories cannot be read, nothing is permitted and the close waits
/// (docs/job-review.md, 「The close's send」). A job found no longer reviewing once the permission is
/// written has it taken back, and nothing is owed. The close already handed, with no work since, is not handed
/// again: the supervisor is asked once, and the answer that takes the work leaves nothing to hand.
pub(super) async fn close_sent<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &mut Standing,
) -> Result<bool, Refused> {
  // A job already held is asked about its wait before its repositories are, which would ask their remotes.
  let held = standing.parked
    && server_base::settings::get(&ground.db, &crate::merge_waits::said_key(id))
      .await
      .map_err(|why| Refused::failed(why.detail))?
      .is_some();

  if held && merge_hold::holds(&ground, id, standing).await? {
    return Ok(true);
  }

  let owed = match unmerged(&ground.db, id, standing).await {
    Ok(owed) => owed,
    Err(why) => {
      eprintln!("job {id}: the close waits: {why}");
      return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
    }
  };

  if owed.is_empty() {
    // A close that was handed and left nothing outside main merged, whether or not a deployment follows.
    if handed_close(&ground.db, id).await.is_some()
      && let Err(why) = stamp_merged(ground.vars(), standing.item).await
    {
      eprintln!("job {id}: its item was not marked as merged: {why}");
      return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
    }

    return Ok(false);
  }

  if !held && merge_hold::holds(&ground, id, standing).await? {
    return Ok(true);
  }

  let commits: BTreeMap<String, String> = owed
    .iter()
    .filter_map(|close| Some((close.repository.clone()?, close.commit.clone()?)))
    .collect();
  let listed = commits
    .iter()
    .map(|(repository, commit)| format!("{repository} at {commit}"))
    .collect::<Vec<_>>()
    .join("; ");

  if let Some(handed) = handed_close(&ground.db, id).await
    && handed.commits == commits
  {
    if handed.asked {
      return Ok(false);
    }

    ask_over_repeated_close(&ground, id, standing, commits, &listed).await?;

    return Ok(true);
  }

  let Some(supervisor) = JobService::of_supervisor(ground.vars()) else {
    eprintln!(
      "job {id}: the close waits: no supervisors' token is named to permit the merge — name \
       BMO_JOB_CHAT_TOKEN, or BMO_JOB_CHAT_TOKEN_FILE holding a file that does"
    );
    return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
  };

  // Read before the permission is written, so a close never goes out without them.
  let notes = match close_notes(&ground, id, standing.item).await {
    Ok(notes) => notes,
    Err(why) => {
      eprintln!("job {id}: the close waits: the notes of its verification were not read: {why}");
      return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
    }
  };

  if let Err(why) = closes::permitted(&supervisor, standing.item, &owed).await {
    eprintln!("job {id}: the merge was not permitted: {why}");
    return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
  }

  // The job was read reviewing before the permission was written, so a stop landing between the two ends the job
  // and reads the record before the entry stands. The job is read again after the write: the end is written before
  // the record is read and the entry before the job is, so whichever came second sees the other.
  if crate::job_review::standing(&ground.db, id).await?.state != "reviewing" {
    crate::job_end::permission_withdrawn(ground.vars(), id, standing.item, "as its job was found stopped")
      .await;

    return Ok(true);
  }

  let_carried_heads_go(&ground.db, id, standing).await?;

  let words = format!("{}{notes}", close_words(&listed));

  standing.step = Some(CLOSE.to_owned());
  standing.waits = None;
  standing.round = 1;

  if let Err(why) = carried_out(ground.clone(), sessions, id, standing, CLOSE, words).await {
    eprintln!("job {id}: the close's send was not carried to its seat: {}", why.error);
    // The permission stands, so the close send is owed again: the pass that reads the waiting reviews hands it.
    standing.step = None;
    standing.waits = Some(WAIT_CLOSE.to_owned());
    stands_waiting(&ground.db, id, WAIT_CLOSE).await?;

    return Ok(true);
  }

  // The send is out by now, so a record that was not written is told and leaves the close to be handed again.
  if let Err(why) = set_handed_close(
    &ground.db,
    id,
    &HandedClose {
      commits,
      asked: false,
    },
  )
  .await
  {
    eprintln!("job {id}: the close it was handed was not kept: {}", why.error);
  }

  moves::moved(&ground.db, id, moves::CLOSE_HANDED, "agency", standing.stage, standing.round).await;
  println!("job {id}: the review permitted {listed} to merge and handed the close over");

  Ok(true)
}

async fn stamp_merged(vars: &BTreeMap<String, String>, item: i64) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else { return Ok(()) };

  match service.item(item).await? {
    Some(item) => crate::merge_waits::mark_merged(&service, &item).await,
    None => Ok(()),
  }
}

// The close handed once, over commits that still read outside main with no work since, put to the supervisor as
// blocked work is. The row lets go of the close's wait, so the pass over the waiting reviews leaves it alone.
async fn ask_over_repeated_close(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  commits: BTreeMap<String, String>,
  listed: &str,
) -> Result<(), Refused> {
  let why = fill_marks(&JOB_REVIEW.close_repeated, &[("permitted", listed)]);
  let words = last_words(&ground.db, id, standing).await?.unwrap_or_default();

  if !stands_blocked(&ground.db, id, standing, &why, &words).await? {
    return Ok(());
  }

  // Marked only once the row holds the blocked check, so a stop between the two asks again rather than ending.
  set_handed_close(
    &ground.db,
    id,
    &HandedClose {
      commits,
      asked: true,
    },
  )
  .await?;
  put_blocked(ground, id, standing, &why, &words, Heard::Report).await;
  *standing = crate::job_review::standing(&ground.db, id).await?;

  Ok(())
}

// The review's own blocked question for `why`, over the words under review; nothing where the job no longer stands
// under review.
pub(super) async fn ask_as_blocked(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  why: &str,
) -> Result<(), Refused> {
  let words = last_words(&ground.db, id, standing).await?.unwrap_or_default();

  if stands_blocked(&ground.db, id, standing, why, &words).await? {
    put_blocked(ground, id, standing, why, &words, Heard::Report).await;
    *standing = crate::job_review::standing(&ground.db, id).await?;
  }

  Ok(())
}

// The row put at a check whose words say the work is blocked for `why`, over `words`, any wait let go. False where
// the job no longer stands under review.
async fn stands_blocked(
  db: &DatabaseConnection,
  id: i64,
  standing: &mut Standing,
  why: &str,
  words: &str,
) -> Result<bool, store::Fault> {
  standing.check = Some(JOB_REVIEW.check.name.clone());
  standing.words = Some(words.to_owned());

  let written = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_waits" = NULL, "review_check" = $1, "review_words" = $2,
           "review_told" = $3, {WAIT_BEGINS}
         WHERE "id" = $4 AND "state" = 'reviewing'"#
    ),
    vec![
      standing.check.clone().into(),
      words.to_owned().into(),
      Told::now(
        Heard::Report,
        Said::Blocked {
          why: why.to_owned(),
        },
      )
      .into(),
      id.into(),
    ],
  )
  .await?;

  Ok(written > 0)
}

// A pass that would hand on an investigation's plan holding no steps goes no further, `corrected` being the report
// the examiner wrote again with it, empty where none: the work goes back to the investigation, and once it was sent
// back its most the supervisor is asked (docs/job-review.md, 「The checks」). Answers whether the pass was held.
pub(super) async fn held_for_steps(
  ground: &Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  id: i64,
  standing: &mut Standing,
  corrected: &str,
) -> Result<bool, Refused> {
  let handed_on = standing.stage.is_some_and(|stage| (stage as usize) < standing.stages.len());

  if !handed_on
    || !settles_plan(standing)
    || holds_steps(&settled_plan(standing, corrected), &standing.parts)
  {
    return Ok(false);
  }

  if standing.rejections >= most_sent_back(standing) {
    ask_as_blocked(ground, id, standing, &JOB_REVIEW.plan_unsettled).await?;

    return Ok(true);
  }

  let check = standing.check.clone().unwrap_or_default();
  let pipeline = standing.pipeline();
  let at_review = standing
    .stage
    .and_then(|stage| pipeline_graph::node_at(&pipeline, stage, standing.stages.len()))
    .is_some_and(|node| node.kind == NodeKind::Review);
  let making = Making {
    ground,
    sessions,
    agent: &JOB_REVIEW.actor,
    who: "agency",
    id,
    text: &JOB_REVIEW.plan_sent_back,
    check: &check,
  };

  if at_review {
    node_reject_move(&making, standing, &pipeline).await?;
  } else {
    reject_move(&making, standing).await?;
  }

  Ok(true)
}

// The wait a review stands in written, and answered as standing: the close send is then owed by the pass that
// reads the standing jobs again. The examination is behind its report once the wait stands, so the writing lets
// go of the check due with it.
pub(super) async fn stands_waiting(
  db: &DatabaseConnection,
  id: i64,
  waits: &str,
) -> Result<bool, store::Fault> {
  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_waits" = $1, "review_check" = NULL, {WAIT_BEGINS} WHERE "id" = $2"#
    ),
    vec![waits.into(), id.into()],
  )
  .await?;

  Ok(true)
}

// What one move of a review is made with.
struct Making<'a> {
  ground: &'a Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  agent: &'a str,
  who: &'static str,
  id: i64,
  text: &'a str,
  check: &'a str,
}

// The question of a check put into the work's hands.
async fn ask_move(making: &Making<'_>, standing: &Standing) -> Result<(), Refused> {
  let &Making {
    ground,
    agent,
    who,
    id,
    text,
    check,
    ..
  } = making;
  let sessions = &making.sessions;
  let db = &ground.db;

  let words = fill_marks(&JOB_REVIEW.question_ask, &[("check", check), ("words", text)]);
  let words = plan_asked(standing, standing.stage, words);
  let told = standing.clone();

  carried_out(ground.clone(), sessions.clone(), id, standing, QUESTION, words).await?;

  // The record follows the row: a question the store refused is entered nowhere and asked once.
  entry(ground.vars(), id, &told, "question", text, agent, json!({ "check": check })).await;
  moves::moved(db, id, moves::ASKED, who, told.stage, told.round).await;

  Ok(())
}

// The examiner's correction sent, and entered under the round it was made in.
async fn correct_move(making: &Making<'_>, standing: &mut Standing) -> Result<(), Refused> {
  let &Making {
    ground,
    agent,
    who,
    id,
    text,
    ..
  } = making;
  let sessions = &making.sessions;
  let db = &ground.db;

  let told = standing.clone();
  standing.round += 1;
  standing.check = None;
  let words = fill_marks(&JOB_REVIEW.correction_ask, &[("words", text)]);
  let words = rework_asked(standing, standing.stage, words);

  carried_out(ground.clone(), sessions.clone(), id, standing, WORK, words).await?;

  // The correction stands under the round it was made in, and only once the row moved.
  entry(ground.vars(), id, &told, "correction", text, agent, json!({ "corrects": "sentences" })).await;
  moves::moved(db, id, moves::CORRECTED, who, told.stage, told.round).await;

  Ok(())
}

// A review node's rejection sent back along its `fail` edge, or put to the supervisor where the edge is spent.
async fn node_reject_move(
  making: &Making<'_>,
  standing: &mut Standing,
  pipeline: &Pipeline,
) -> Result<(), Refused> {
  let &Making {
    ground,
    agent,
    who,
    id,
    text,
    check,
    ..
  } = making;
  let sessions = &making.sessions;
  let db = &ground.db;

  let told = standing.clone();
  let count = standing.stages.len();
  let mut nodes = standing.nodes_in(count).ok_or_else(|| {
    refused(
      StatusCode::CONFLICT,
      "pipeline-refused",
      format!("job {id} keeps no nodes to send back along"),
    )
  })?;

  match pipeline_graph::next(pipeline, &mut nodes, count, Outcome::Fail) {
    Next::Loop { stage } => {
      standing.stage = Some(stage);
      standing.nodes = Some(nodes);
      standing.rejections += 1;
      standing.round += 1;
      standing.check = None;
      let words = fill_marks(&JOB_REVIEW.rejection_ask, &[("words", text)]);
      let words = rework_asked(standing, standing.stage, words);

      carried_out(ground.clone(), sessions.clone(), id, standing, WORK, words).await?;

      entry(ground.vars(), id, &told, "rejection", text, agent, json!({ "check": check })).await;
      moves::moved(db, id, moves::REJECTED, who, told.stage, told.round).await;
    }
    Next::Bounded => {
      standing.question = Some(escalated(ground, agent, id, standing, text).await?);
    }
    Next::Refused(why) => return Err(refused(StatusCode::CONFLICT, "pipeline-refused", why)),
    Next::Run { .. } | Next::End | Next::Fork { .. } | Next::Waits => {
      return Err(refused(
        StatusCode::CONFLICT,
        "pipeline-refused",
        format!("job {id}'s review node has no edge to send the work back along"),
      ));
    }
  }

  Ok(())
}

// The work sent back.
async fn reject_move(making: &Making<'_>, standing: &mut Standing) -> Result<(), Refused> {
  let &Making {
    ground,
    agent,
    who,
    id,
    text,
    check,
    ..
  } = making;
  let sessions = &making.sessions;
  let db = &ground.db;

  let told = standing.clone();

  standing.rejections += 1;
  standing.round += 1;
  standing.check = None;
  let words = fill_marks(&JOB_REVIEW.rejection_ask, &[("words", text)]);
  let words = rework_asked(standing, standing.stage, words);

  carried_out(ground.clone(), sessions.clone(), id, standing, WORK, words).await?;

  // The sending back is written once the row has moved, so a rejection the store refused counts nowhere twice.
  entry(ground.vars(), id, &told, "rejection", text, agent, json!({ "check": check })).await;
  moves::moved(db, id, moves::REJECTED, who, told.stage, told.round).await;

  Ok(())
}

// The pass, the report written again with it where the examiner wrote one.
async fn pass_move(
  making: &Making<'_>,
  mut standing: Standing,
  corrected: &str,
) -> Result<Standing, Refused> {
  let &Making {
    ground,
    agent,
    who,
    id,
    text,
    check,
    ..
  } = making;
  let sessions = &making.sessions;
  let db = &ground.db;

  // The plan the pass goes on with is read before anything of the verdict is written
  // (docs/job-review.md, 「Stages」).
  let plan = plan_for(&mut standing);

  // A pass over work left outside a commit, or over a plan with no steps, goes no further: the work goes back or
  // waits, and no pass is entered.
  if sent_back_open(ground, sessions.clone(), id, &mut standing, &plan).await?
    || held_for_steps(ground, sessions.clone(), id, &mut standing, corrected).await?
  {
    return Ok(standing);
  }

  // The examiner's rewriting of the report stands in the record beside the worker's own words, which
  // are kept whole, and moves onto the job's own line, which is what a screen and a room are told
  // (docs/job-review.md, 「The checks」).
  if !corrected.is_empty() {
    run(
      db,
      r#"UPDATE "jobs" SET "report" = $1 WHERE "id" = $2 AND "state" = 'reviewing'"#,
      vec![corrected.to_owned().into(), id.into()],
    )
    .await?;
    entry(
      ground.vars(),
      id,
      &standing,
      "correction",
      corrected,
      agent,
      json!({ "corrects": "report" }),
    )
    .await;

    // What the job is ended with is the report its line carries, which the examiner just wrote again; the
    // investigation's plan takes it as it takes any later text of its own.
    standing.words = Some(match settles_plan(&standing) {
      true => settled_plan(&standing, corrected),
      false => corrected.to_owned(),
    });
  }

  // What one verdict settled stands on the record, and every step of the bundle stands done on the
  // item's work order once the pass carried the job on.
  let labels = json!({ "check": check });

  let told = standing.clone();
  standing = passed(ground.clone(), sessions.clone(), agent, id, standing, plan).await?;

  // A pass the store refused leaves no verdict on the record, so the same pass made again reads the
  // very bundle it was refused on.
  entry(ground.vars(), id, &told, "pass", text, agent, labels).await;
  moves::moved(db, id, moves::PASSED, who, told.stage, told.round).await;

  Ok(standing)
}

// The work put to the owner, only once it was sent back its most.
async fn escalate_move(making: &Making<'_>, standing: &mut Standing) -> Result<(), Refused> {
  let &Making {
    ground,
    agent,
    id,
    text,
    ..
  } = making;

  let most = most_sent_back(standing);

  if standing.rejections < most {
    return Err(refused(
      StatusCode::CONFLICT,
      "escalation-early",
      format!(
        "job {id}'s work was sent back {} times; it is put to the owner only once it was sent back {most} times",
        standing.rejections
      ),
    ));
  }

  standing.question = Some(escalated(ground, agent, id, standing, text).await?);

  Ok(())
}
