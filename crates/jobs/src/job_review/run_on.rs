use super::WORK;
use super::checks::named_checks;
use super::heads::{held_checkouts, on_another_job_s_branch, ran_on_labels};
use super::plan::{holds_steps, plan_of_job, stage_key, worked};
use super::record::{entry, parts_entry};
use super::said::Said;
use super::sends::carried_out;
use super::standing::{ReviewSend, Standing};
use super::words::{continued_words, continuing, stage_words, token_values};
use crate::control::work::{SPENT_ADDED, job, publish};
use crate::job_branches;
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, Outcome, Progress};
use crate::sessions::JobSessions;
use agency_server::control::Refused;
use agency_server::job_listener::Resumed;
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;
use policy::fill_marks;
use policy::job_review::{Examiner, JOB_REVIEW, NodeKind};
use serde_json::json;
use std::sync::Arc;
use store::run;

/// What the end of a stage's send came to where the stage may be one that is not examined
/// (docs/job-review.md, 「A stage that is not examined runs on」).
pub(super) enum Ran {
  /// The stage is examined, or the job runs no plan of steps: its report is examined as any other.
  Examined,
  /// The step is done whole: stage `next` of the plan `stages`, the job's nodes standing as `nodes` says, goes out
  /// at once in a new session of its own.
  On {
    next: i64,
    stages: Vec<String>,
    nodes: Progress,
  },
  /// The step is done whole and the pipeline forks behind it: the branches `nodes` has under way go out side by
  /// side.
  Fork { stages: Vec<String>, nodes: Progress },
  /// The verifier ruled on the change and no `pass` edge takes the work on: whether it passes, and what the job's
  /// checkouts hold that does not.
  Verdict { pass: bool, found: Vec<String> },
  /// The work is not whole, or the way on is not agency's to take: what was found, told with the report.
  Short(Vec<String>),
  /// The node behind the one that ended is a review node: the job stands at stage `next` of the plan `stages`, its
  /// nodes standing as `nodes` says, with the report due its check, and `found` told with it
  /// (docs/job-review.md, 「Stages」).
  Review {
    next: i64,
    stages: Vec<String>,
    nodes: Progress,
    found: Vec<String>,
  },
}

// The judgement a report is made on before it is owed an examination: what the stage's task says it examines,
// whether its send said with `bmo job done` that the step is done, what the job's checkouts hold, and the plan as it
// stands now. A stage whose task cannot be read is examined, as is one whose next stage the plan does not leave for
// agency to hand over.
pub(super) async fn runs_on(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  said: &Said,
  plan_text: &str,
  carries: bool,
) -> Ran {
  let Some(stage) = standing.stage else {
    return Ran::Examined;
  };

  // A job running no plan of steps has one stage examined whole: no step stands behind it to run on.
  if standing.stages.is_empty() {
    return Ran::Examined;
  }

  let pipeline = standing.pipeline();
  let Some(step) = worked(&pipeline, stage, standing.stages.len()) else {
    return Ran::Short(vec![JOB_REVIEW.run_on_unread.clone()]);
  };

  // A review node's own send, an answer or a correction on the seat it examines, comes back to the same check.
  if step.examiner == Examiner::Orderer {
    return Ran::Examined;
  }

  let plan = plan_of_job(standing);
  let count = plan.len();
  let mut outcome = Outcome::Done;

  // The verifier's own verdict is the stage's ruling: the word with `bmo job done` says the result passes, and
  // nothing of the job's checkouts may stand outside a commit for the close. A pass a `pass` edge leads on from
  // runs on as a work stage does (docs/job-review.md, 「Stages」).
  if step.examiner == Examiner::Verifier {
    let found = open_work(ground, id, standing).await;
    let pass = matches!(said, Said::Stands { .. }) && found.is_empty();

    outcome = Outcome::Pass;

    let leads_on = standing.nodes_in(count).is_some_and(|mut nodes| {
      matches!(
        pipeline_graph::next(&pipeline, &mut nodes, count, outcome),
        Next::Run { .. } | Next::Fork { .. }
      )
    });

    if !(pass && leads_on) {
      return Ran::Verdict { pass, found };
    }
  }

  // A tool node whose tool failed says no word, and its report already names why: the examiner is handed that alone.
  let calls_tool = pipeline_graph::node_at(&pipeline, stage, standing.stages.len())
    .is_some_and(|node| node.kind == NodeKind::Tool);

  if calls_tool && matches!(said, Said::Unsaid) {
    return Ran::Short(Vec::new());
  }

  let mut found = Vec::new();

  match said {
    Said::Stands { .. } => {}
    Said::Moved => found.push(JOB_REVIEW.run_on_moved.clone()),
    Said::Unsaid => found.push(JOB_REVIEW.run_on_unsaid.clone()),
    // A blocked send is put to the supervisor before anything asks whether it runs on.
    Said::Blocked { .. } => {}
  }

  found.extend(open_work(ground, id, standing).await);

  if stage_key(&pipeline, stage, standing.stages.len()) == Some("investigation")
    && !holds_steps(plan_text, &standing.parts)
  {
    found.push(JOB_REVIEW.run_on_no_plan.clone());
  }

  let mut nodes = standing.nodes_in(count);
  let went = nodes.as_mut().map(|nodes| pipeline_graph::next(&pipeline, nodes, count, outcome));
  let next = match went {
    // The review node behind it takes the report whether or not the send said its step done: no send goes out.
    Some(Next::Run { stage })
      if worked(&pipeline, stage, count).is_some_and(|step| step.examiner == Examiner::Orderer) =>
    {
      return match nodes {
        Some(nodes) => Ran::Review {
          next: stage,
          stages: plan,
          nodes,
          found,
        },
        None => Ran::Short(found),
      };
    }
    Some(Next::Run { stage }) => Some(stage),
    Some(Next::Fork { .. }) => {
      found.extend(job_branches::cannot_fork(ground, &standing.worker, carries).await);

      return match nodes {
        Some(nodes) if found.is_empty() => Ran::Fork {
          stages: plan,
          nodes,
        },
        _ => Ran::Short(found),
      };
    }
    Some(Next::Refused(why)) => {
      found.push(why);
      None
    }
    _ => {
      found.push(JOB_REVIEW.run_on_finished.clone());
      None
    }
  };

  if next.is_some() && !carries {
    found.push(JOB_REVIEW.run_on_unplaced.clone());
  }

  match (next, nodes) {
    (Some(next), Some(nodes)) if found.is_empty() => Ran::On {
      next,
      stages: plan,
      nodes,
    },
    _ => Ran::Short(found),
  }
}

// What the job's checkouts hold that the step does not: files no commit took, in every checkout the job holds,
// since a part of the work may change any repository its item named or it borrowed. A git reading that cannot be
// made says nothing of its own.
async fn open_work(ground: &Ground, id: i64, standing: &Standing) -> Vec<String> {
  let held = held_checkouts(&ground.db, id, standing.assignment).await;

  uncommitted(&held).await
}

// A line for each checkout that holds files no commit took, naming them. A checkout that stands but cannot be read
// is named too, with why, so work it may hold never ends a job unseen; one that does not stand says nothing.
pub(super) async fn uncommitted(held: &[(String, std::path::PathBuf)]) -> Vec<String> {
  let mut found = Vec::new();

  for (repository, checkout) in held {
    match open_files(checkout).await {
      Ok(files) if !files.is_empty() => found.push(fill_marks(
        &JOB_REVIEW.run_on_uncommitted,
        &[("checkout", repository), ("files", &files.join(", "))],
      )),
      Ok(_) => {}
      // A folder no git checkout stands in, such as a host worker's empty folder, holds nothing a commit could take.
      Err(why) if checkout.is_dir() && under_git(checkout) => {
        eprintln!("{repository}: its files outside a commit were not read: {why}");
        found.push(fill_marks(&JOB_REVIEW.run_on_unreadable, &[("checkout", repository), ("why", &why)]));
      }
      Err(_) => {}
    }
  }

  found
}

// A pass that would carry the work past its last stage — to the close or to the job's end — over files no commit
// took sends the work back instead, as agency's own rejection: nothing outside a commit can merge, so a job never
// ends with its work left in its checkout (docs/job-review.md, 「The close's send」). Answers whether it sent the
// work back; a pass that hands the next stage over is let go as it is.
pub(super) async fn sent_back_open(
  ground: &Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  id: i64,
  standing: &mut Standing,
  plan: &[String],
) -> Result<bool, Refused> {
  let stages = i64::try_from(plan.len()).unwrap_or(i64::MAX);

  if standing.stage.is_some_and(|stage| stage < stages) {
    return Ok(false);
  }

  let mut held = held_checkouts(&ground.db, id, standing.assignment).await;

  // Open files in a checkout this job gave up and another works in are that job's.
  if standing.parked
    && let Ok(Some(own)) =
      agency_server::worker_session::records::checkout_path(&ground.db, &standing.worker).await
    && on_another_job_s_branch(std::path::Path::new(&own), standing.item)
  {
    held.retain(|(_, folder)| folder.as_os_str() != own.as_str());
  }

  let found = uncommitted(&held).await;

  if found.is_empty() {
    return Ok(false);
  }

  let told = standing.clone();
  let check = standing.check.clone().unwrap_or_default();
  let found = found.join("\n");

  standing.rejections += 1;
  standing.round += 1;
  standing.check = None;
  standing.waits = None;
  let words = fill_marks(&JOB_REVIEW.uncommitted_ask, &[("found", &found)]);

  carried_out(ground.clone(), sessions, id, standing, WORK, words).await?;

  entry(
    ground.vars(),
    id,
    &told,
    "rejection",
    &found,
    &JOB_REVIEW.actor,
    json!({ "check": check, "uncommitted": "files" }),
  )
  .await;
  moves::moved(&ground.db, id, moves::REJECTED_OPEN, "agency", told.stage, told.round).await;
  println!("job {id}: its pass found files no commit took, so the work went back");

  Ok(true)
}

/// Whether a git checkout stands at the path or above it: a `.git` folder or file in it or in a folder it lies in.
pub(super) fn under_git(path: &std::path::Path) -> bool {
  path.ancestors().any(|at| at.join(".git").exists())
}

/// The files a checkout holds outside any commit, by the path each stands at.
pub(crate) async fn open_files(checkout: &std::path::Path) -> Result<Vec<String>, String> {
  status_files(checkout, "normal").await
}

/// The same, with every file of an untracked folder named by itself rather than the folder alone.
pub(super) async fn open_files_each(checkout: &std::path::Path) -> Result<Vec<String>, String> {
  status_files(checkout, "all").await
}

async fn status_files(checkout: &std::path::Path, untracked: &str) -> Result<Vec<String>, String> {
  let output = tokio::process::Command::new("git")
    .args(["status", "--porcelain", "-z", &format!("--untracked-files={untracked}")])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
  }

  // Each record is `XY <path>` ended by a null, so a name is told whole; a moved or copied file names where it
  // came from in the record that follows its own, which is no file of its own.
  let said = String::from_utf8_lossy(&output.stdout);
  let mut records = said.split('\0').filter(|record| !record.is_empty());
  let mut files = Vec::new();

  while let Some(record) = records.next() {
    files.push(record.get(3..).unwrap_or(record).to_owned());

    if matches!(record.chars().next(), Some('R') | Some('C')) {
      records.next();
    }
  }

  Ok(files)
}

/// The next stage of a job that ran on, kept on its row and handed to the caller that stands the places to carry
/// it: the words of its send and the session its last send worked in.
pub struct Handover {
  /// The words the next stage's send goes out with.
  pub words: String,
  /// The session the job's last send worked in, where its row keeps one.
  pub session: Option<Resumed>,
  /// Whether the words open a new session on their own, with no record of the review added to them.
  pub fresh: bool,
  /// Whether the pipeline forked instead: the branches the job's row has under way each go out on words of their own.
  pub branches: bool,
}

/// Where the writing that runs a stage on came to.
pub(super) enum RanOut {
  /// The row moved: the next stage is handed to the caller that stands the places to carry its send.
  Handed(Handover),
  /// The job no longer stood `starting` or `running`: nothing was written, nothing is told and no task moved.
  Stopped,
  /// The store would not take the writing: the report goes on to its examination, as an examined stage's would.
  Unwritten,
}

// The report of a stage that ran on written with the next stage handed over, in one writing: the row stands at the
// next stage, its send kept with its words and the report and spend of the send that ended, so a restart between
// this writing and the send going out leaves a job the pass over uncarried sends carries, and no report is heard
// twice and no orderer told twice (docs/job-review.md, 「A stage that is not examined runs on」). Where `checks`
// names what the send's word owed once the change is live, they are kept on the job with the run-on, for the final
// report to carry them to the orderer; where it names none, what the job kept before stands.
#[allow(clippy::too_many_arguments)]
pub(super) async fn ran_out(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  (report, words): (&str, &str),
  spent: Option<Spent>,
  next: i64,
  stages: &[String],
  nodes: Progress,
  content: &str,
  (code, who): (&str, &str),
  checks: Option<&[String]>,
) -> RanOut {
  let moved = Standing {
    stage: Some(next),
    nodes: Some(nodes),
    stages: stages.to_vec(),
    round: 1,
    waits: None,
    check: None,
    ..standing.clone()
  };
  // The next stage opens a new session on the job's prompt, its content and its step, never on the session of the
  // stage that ran on: an implementation is given the investigation's report and its part's step, and a
  // verification the report of the implementation it checks and the change's diff. A part directly after another
  // goes on in that part's session, on its head, content and step (docs/job-review.md, 「The sends the review asks
  // for」, 「Parts」).
  let continues = continuing(&moved, next, stages.len());
  let sent = match continues {
    Some(_) => continued_words(ground, &moved, next, content).await,
    None => stage_words(ground, &moved, next, content).await,
  };
  // The word that runs the stage on is the latest word of that stage's checks owed once the change is live;
  // what the other stages named stands as it was.
  let kept = checks.map(|checks| {
    let mut held = standing.live_checks.clone();

    held.insert(standing.stage.unwrap_or_default(), checks.to_vec());

    serde_json::to_string(&held).unwrap_or_default()
  });
  let [input, output, cache_read, cache_write] = token_values(spent.as_ref());
  let mut params = vec![
    serde_json::to_string(stages).unwrap_or_default().into(),
    next.into(),
    sent.clone().into(),
    spent.as_ref().map_or(0, Spent::total).into(),
    report.to_owned().into(),
    id.into(),
    input,
    output,
    cache_read,
    cache_write,
    standing.finding.clone().into(),
    moved.kept_nodes().into(),
  ];

  if let Some(kept) = &kept {
    params.push(kept.clone().into());
  }

  let written = run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = 1, "review_waits" = NULL,
           "review_step" = 'work', "review_check" = NULL, "review_words" = NULL, "review_told" = NULL,
           "owed_words" = $3, "report" = $5, "state" = 'running'{forgotten},
           "review_finding" = $11, "review_nodes" = $12{live}, {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#,
      live = if kept.is_some() { r#", "review_live_checks" = $13"# } else { "" },
      forgotten = if continues.is_some() { "" } else { r#", "review_session" = NULL"# },
    ),
    params,
  )
  .await;

  match written {
    Err(why) => {
      eprintln!("job {id}: its report ran on no further: {}", why.detail);

      return RanOut::Unwritten;
    }
    // No row changed: the job was stopped while its send's end was being heard, so it is handed no next stage,
    // its tasks stand where they stood, and nobody is told of a run-on that did not happen.
    Ok(0) => return RanOut::Stopped,
    Ok(_) => {}
  }

  crate::control::work::add_job_cost(&ground.db, id, spent, None).await;
  entry(
    ground.vars(),
    id,
    standing,
    "report",
    words,
    &standing.worker,
    ran_on_labels(&ground.db, id, standing).await,
  )
  .await;

  moves::moved(&ground.db, id, code, who, standing.stage, standing.round).await;
  println!("job {id}: stage {} ran on to stage {next}", standing.stage.unwrap_or_default());

  RanOut::Handed(Handover {
    words: sent,
    fresh: continues.is_none(),
    session: continues,
    branches: false,
  })
}

/// The send a stage that ran on handed over, carried on in the task that heard the report it answers, so a chain
/// of stages that run on goes out send after send in one carrying task. Carrying a send ends in hearing its
/// report, which is where the next stage of such a chain is handed over: the road back is walked through a box,
/// which is what keeps each task's own size finite
/// (docs/job-review.md, 「A stage that is not examined runs on」).
pub fn carried_on<S: agent_session::Sessions + Send + Sync + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  id: i64,
  handed: Handover,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
  Box::pin(async move {
    if handed.branches {
      return job_branches::dispatch(ground, sessions, id).await;
    }

    let send = ReviewSend {
      words: handed.words,
      resume: handed.session,
      fresh: handed.fresh,
    };

    crate::control::work::carry_review_send(ground, Some(sessions), id, send).await;
  })
}

// The report of a stage the pipeline forks behind written with its branches put under way, in one writing, as the
// report of a stage that ran on is.
pub(super) async fn forked(
  ground: &Ground,
  id: i64,
  mut standing: Standing,
  (words, plan): (&str, &str),
  spent: Option<Spent>,
  (stages, nodes): (Vec<String>, Progress),
  said: &Said,
) -> Option<Handover> {
  let db = &ground.db;
  let left = standing.clone();
  let checks = Some(named_checks(said));

  match job_branches::fork(ground, id, &mut standing, (stages, nodes), (plan, plan), spent, checks).await {
    // A job stopped while its send's end was being heard forks nothing.
    Ok(false) => return None,
    Ok(true) => {}
    Err(why) => {
      eprintln!("job {id}: its pipeline did not fork: {why}");
      return None;
    }
  }

  crate::control::work::add_job_cost(db, id, spent, None).await;
  entry(
    ground.vars(),
    id,
    &left,
    "report",
    words,
    &left.worker,
    ran_on_labels(db, id, &left).await,
  )
  .await;
  parts_entry(ground.vars(), id, &standing, left.stage.unwrap_or_default()).await;
  moves::moved(db, id, moves::RAN_ON, "agency", left.stage, left.round).await;

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  Some(Handover {
    words: String::new(),
    session: None,
    fresh: true,
    branches: true,
  })
}
