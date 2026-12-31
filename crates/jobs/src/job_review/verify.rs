use super::checks::{Heard, Told, kept_checks, tell_check, with_live_checks};
use super::diffs::{Verdict, changed_diff, last_verdict, since_content};
use super::heads::{head_labels, held_checkouts, held_heads, unmerged};
use super::paid::with_paid_calls;
use super::plan::{check_stage_after, plan_asked, rework_on};
use super::questions::escalated;
use super::record::{entry, entry_at, orderer_said};
use super::run_on::Handover;
use super::said::Said;
use super::standing::{Standing, stage_session, written_nodes};
use super::times::with_stage_times;
use super::words::{head, plan_told, token_values, under};
use super::{SEND_ENDED, WAIT_BEGINS, WAIT_CLOSE};
use crate::control::refused;
use crate::control::work::{SPENT_ADDED, job, publish};
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, Outcome, Progress};
use crate::work_checks;
use agency_server::control::Refused;
use agency_server::job_listener::Resumed;
use agency_server::notice_settings::orderer_examines;
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;
use axum::http::StatusCode;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use sea_orm::{ConnectionTrait, DatabaseConnection};
use serde_json::json;
use std::collections::BTreeMap;
use store::run;

// A verifier's ruling as its write left it: its cost added where the job took it, a failed write said as `what`.
async fn cost_written(
  db: &DatabaseConnection,
  id: i64,
  spent: Option<Spent>,
  written: Result<u64, store::Fault>,
  what: &str,
) -> Option<()> {
  match written {
    Ok(0) => None,
    Ok(_) => {
      crate::control::work::add_job_cost(db, id, spent, None).await;
      Some(())
    }
    Err(why) => {
      eprintln!("job {id}: {what}: {}", why.detail);
      None
    }
  }
}

/// The verifier's pass that no `pass` edge leads on from, written as the stage's ruling: its report entered, and
/// the close owed where a commit stands outside its main, or the report put to the final examination where none
/// does (docs/job-review.md, 「Stages」).
pub(super) async fn verifier_passed(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  checks: &[String],
) -> Option<Handover> {
  let db = &ground.db;
  // Where nothing stands outside its main branch, no close send will bring a report: the verifier's own is the final
  // report, examined as the close's would be, with the checks the work named riding under it
  // (docs/job-review.md, 「The close's send」).
  // A repository that cannot be read leaves this report to be examined as the final one; the pass that takes it
  // reads again, and waits to hand the close over rather than ending the job.
  let merges = match unmerged(db, id, standing).await {
    Ok(owed) => !owed.is_empty(),
    Err(why) => {
      eprintln!("job {id}: what is left to merge was not read, so its report is examined first: {why}");
      false
    }
  };
  // The checks the verifier's word names are owed beside those the work named; a word naming none clears none.
  let mut held = standing.live_checks.clone();

  if !checks.is_empty() {
    held.insert(standing.stage.unwrap_or_default(), checks.to_vec());
  }

  let kept = kept_checks(&held);
  let check = (!merges).then(|| JOB_REVIEW.check.name.clone());
  let count = standing.stages.len();
  let mut nodes = standing.nodes_in(count);

  if let Some(nodes) = &mut nodes {
    pipeline_graph::next(&standing.pipeline(), nodes, count, Outcome::Pass);
  }

  let [input, output, cache_read, cache_write] = token_values(spent.as_ref());
  let written = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = NULL, "review_round" = 1,
           "review_waits" = $2, "review_step" = NULL, "review_check" = $11, "review_words" = $12,
           "review_told" = $13, "owed_words" = NULL, "report" = $3, "state" = 'reviewing',
           "review_session" = NULL, "review_nodes" = $14, "review_live_checks" = $15, {WAIT_BEGINS},
           {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      merges.then_some(WAIT_CLOSE).into(),
      words.to_owned().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      input,
      output,
      cache_read,
      cache_write,
      check.clone().into(),
      (!merges).then(|| words.to_owned()).into(),
      (!merges)
        .then(|| {
          Told::now(
            Heard::Report,
            Said::Stands {
              live_checks: kept.clone(),
            },
          )
        })
        .into(),
      nodes.as_ref().map(written_nodes).into(),
      serde_json::to_string(&held).unwrap_or_default().into(),
    ],
  )
  .await;

  cost_written(db, id, spent, written, "the verifier's pass was not written").await?;

  let labels = head_labels(db, id, standing).await;

  // Where the verifier's report is the final one, the checks the work named ride under it in the record.
  let written_words = match merges {
    true => words.to_owned(),
    false => {
      let timed = with_stage_times(ground, id, standing, words.to_owned()).await;

      with_live_checks(with_paid_calls(ground, id, timed).await, &kept)
    }
  };

  entry(ground.vars(), id, standing, "report", &written_words, &standing.worker, labels).await;
  moves::moved(db, id, moves::VERIFIER_PASSED, "verifier", standing.stage, standing.round).await;

  let stage = standing.stage.unwrap_or_default();

  if merges {
    println!("job {id}: the verifier passed stage {stage}; the close is owed");
  } else {
    println!(
      "job {id}: the verifier passed stage {stage}; no close is owed yet, so its report is examined as the final one"
    );

    // Where agency examines the work itself, no orderer is told of the check (`self_review` takes it up).
    if orderer_examines(db).await {
      let due = Standing {
        stage: None,
        round: 1,
        check,
        words: Some(words.to_owned()),
        waits: None,
        step: None,
        ..standing.clone()
      };

      let said = Said::Stands {
        live_checks: kept.clone(),
      };

      tell_check(db, ground.vars(), id, &due, Heard::Report, &said).await;
    }
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  None
}

/// The verifier's failed verdict written as the stage's ruling: its report entered, and the implementation handed
/// the work again with the verifier's grounds (docs/job-review.md, 「Stages」). Where the `fail` edge was taken its
/// most, the report stands examined and is put to the supervisor as a question.
pub(super) async fn verifier_failed(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
) -> Option<Handover> {
  // The verification checks the whole work once, after the last implementation, so its `fail` edge leads back to
  // that part (docs/job-review.md, 「Parts」).
  let count = standing.stages.len();
  let mut nodes = standing.nodes_in(count)?;
  let pipeline = standing.pipeline();
  let went = pipeline_graph::next(&pipeline, &mut nodes, count, Outcome::Fail);

  let implementation = match went {
    Next::Loop { stage } => stage,
    Next::Bounded => return verifier_examined(ground, id, standing, words, spent, true).await,
    Next::Refused(why) => {
      let told = format!("{words}\n\n{why}");

      return verifier_examined(ground, id, standing, &told, spent, false).await;
    }
    Next::Run { .. } | Next::End | Next::Fork { .. } | Next::Waits => return None,
  };
  let db = &ground.db;
  let rejection = rejection_of(ground, id, standing, words, implementation).await;
  let written = sent_back_row(db, id, standing, words, spent, &rejection, &nodes).await;

  cost_written(db, id, spent, written, "the verifier's failed verdict was not written").await?;

  Some(sent_back(ground, id, standing, words, rejection).await)
}

/// A failed verdict's rejection: the stage it sends the work back to, what that stage's record takes, and the words
/// its send goes out on.
pub(crate) struct Rejection {
  stage: i64,
  body: String,
  words: String,
  /// The session the stage last answered on, which its send goes on in.
  session: Option<Resumed>,
}

/// The rejection that sends the work of `standing` back to stage `stage` on the report `words`.
pub(crate) async fn rejection_of(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  stage: i64,
) -> Rejection {
  let grounds = told_with(words, &standing.found);
  let body = fill_marks(&JOB_REVIEW.verifier_rejection, &[("words", &grounds)]);
  let words = under(
    head(ground.vars(), standing.item, Some(stage), &standing.stages).await,
    rework_on(
      &standing.pipeline(),
      Some(stage),
      standing.stages.len(),
      plan_asked(standing, Some(stage), body.clone()),
    ),
  );

  let session = stage_session(&ground.db, id, stage).await;

  Rejection {
    stage,
    body,
    words,
    session,
  }
}

/// The job's row put to the work `rejection` sends back, its nodes standing as `nodes` says.
pub(crate) async fn sent_back_row(
  db: &impl ConnectionTrait,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  rejection: &Rejection,
  nodes: &Progress,
) -> Result<u64, store::Fault> {
  let [input, output, cache_read, cache_write] = token_values(spent.as_ref());
  let session = rejection.session.as_ref().and_then(|session| serde_json::to_string(session).ok());

  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3,
           "rejections" = $5, "review_waits" = NULL, "review_step" = 'work', "review_check" = NULL,
           "review_words" = NULL, "review_told" = NULL, "owed_words" = $6, "report" = $11,
           "state" = 'running', "review_session" = $14, "review_nodes" = $13, {SPENT_ADDED}
         WHERE "id" = $12 AND {SEND_ENDED}"#
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      rejection.stage.into(),
      (standing.round + 1).into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      (standing.rejections + 1).into(),
      rejection.words.clone().into(),
      input,
      output,
      cache_read,
      cache_write,
      words.to_owned().into(),
      id.into(),
      written_nodes(nodes).into(),
      session.into(),
    ],
  )
  .await
}

/// The record of work the row stands sent back on: the report and the rejection entered, the move kept, and the send
/// to carry.
pub(crate) async fn sent_back(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  rejection: Rejection,
) -> Handover {
  let db = &ground.db;
  let labels = head_labels(db, id, standing).await;

  entry(ground.vars(), id, standing, "report", words, &standing.worker, labels).await;
  let mut labels = json!({});
  if !standing.found.is_empty() {
    labels["uncommitted"] = json!("files");
  }

  entry_at(
    ground.vars(),
    id,
    standing,
    Some(rejection.stage),
    "rejection",
    &rejection.body,
    &JOB_REVIEW.actor,
    labels,
  )
  .await;
  moves::moved(db, id, moves::VERIFIER_REJECTED, "verifier", standing.stage, standing.round).await;
  println!(
    "job {id}: stage {} failed, so the work was handed back to stage {}",
    standing.stage.unwrap_or_default(),
    rejection.stage
  );

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  Handover {
    words: rejection.words,
    session: rejection.session,
    fresh: false,
    branches: false,
  }
}

/// The verifier's failed report that sends no work back, standing at the `promises` check. Where the loop is
/// `spent_out` it is put to the supervisor as a question; otherwise, or where the question could not be put, the
/// orderer is told of the check.
async fn verifier_examined(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  spent_out: bool,
) -> Option<Handover> {
  let db = &ground.db;
  let moved = examined(standing, words);
  let written = examined_row(db, id, &moved, words, spent, Said::Unsaid).await;

  cost_written(db, id, spent, written, "the verifier's failed report was not handed to the orderer")
    .await?;
  put_to_supervisor(ground, id, standing, &moved, spent_out).await;

  None
}

/// `standing` as it stands at the check a failed report `words` that sends no work back comes to.
pub(crate) fn examined(standing: &Standing, words: &str) -> Standing {
  Standing {
    rejections: standing.rejections + 1,
    ..at_check(standing, words)
  }
}

/// `standing` as it stands at the check of the report `words`, nothing counted.
pub(crate) fn at_check(standing: &Standing, words: &str) -> Standing {
  Standing {
    check: Some(JOB_REVIEW.check.name.clone()),
    words: Some(told_with(words, &standing.found)),
    ..standing.clone()
  }
}

/// The job's row put at the check `moved` stands at, on the report `words`.
pub(crate) async fn examined_row(
  db: &impl ConnectionTrait,
  id: i64,
  moved: &Standing,
  words: &str,
  spent: Option<Spent>,
  said: Said,
) -> Result<u64, store::Fault> {
  let [input, output, cache_read, cache_write] = token_values(spent.as_ref());
  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = $1,
           "review_words" = $2, "report" = $3, "review_told" = $11, "rejections" = $12, "review_waits" = NULL,
           "review_stage" = $13, "review_nodes" = COALESCE($14, "review_nodes"), {WAIT_BEGINS}, {SPENT_ADDED}
         WHERE "id" = $6 AND {SEND_ENDED}"#
    ),
    vec![
      moved.check.clone().into(),
      moved.words.clone().into(),
      words.to_owned().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      input,
      output,
      cache_read,
      cache_write,
      Told::now(Heard::Report, said).into(),
      moved.rejections.into(),
      moved.stage.into(),
      moved.kept_nodes().into(),
    ],
  )
  .await
}

/// The record of a failed report the row stands at its check on, and the question put to the supervisor where the
/// loop is `spent_out`, else the orderer told of the check.
pub(crate) async fn put_to_supervisor(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  moved: &Standing,
  spent_out: bool,
) {
  let db = &ground.db;
  let told = moved.words.clone().unwrap_or_default();
  let labels = head_labels(db, id, standing).await;

  entry(ground.vars(), id, standing, "report", &told, &standing.worker, labels).await;
  moves::moved(db, id, moves::VERIFIER_HANDED, "verifier", standing.stage, standing.round).await;

  let asked = spent_out
    && match escalated(ground, &JOB_REVIEW.actor, id, moved, &told).await {
      Ok(_) => true,
      Err(why) => {
        eprintln!("job {id}: its spent loop was not put to the supervisor: {}", why.error);
        false
      }
    };

  if !asked {
    tell_check(db, ground.vars(), id, moved, Heard::Report, &Said::Unsaid).await;
    println!(
      "job {id}: stage {} failed, which the orderer takes as its check",
      standing.stage.unwrap_or_default()
    );
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }
}

// The words a check is told with: the report, and what was found where a stage that was to run on could not.
pub(crate) fn told_with(words: &str, found: &[String]) -> String {
  if found.is_empty() {
    return words.to_owned();
  }

  format!("{words}{}{}", JOB_REVIEW.run_on_heading, found.join("\n"))
}

// What a verification is given: the report of the implementation it checks, the plan, what the supervisor said, and
// the change. Where the stage's own record holds a verdict, the stage is a re-verification and is given that verdict
// and the change since it instead of the whole diff; otherwise, and where the commit it judged cannot be read, the
// whole diff (docs/job-review.md, 「The sends the review asks for」). `said` is the job whose record the
// supervisor's words are read from.
pub(super) async fn verification_content(
  ground: &Ground,
  id: i64,
  said: i64,
  standing: &Standing,
  stage: i64,
  report: &str,
) -> Result<String, String> {
  let verdict = last_verdict(ground, id, standing.item, stage).await?;
  let mut content = fill_marks(&JOB_REVIEW.stage_report, &[("report", report)]);

  content.push_str(&plan_told(standing));
  content
    .push_str(&orderer_said(ground, said, standing.item, verdict.as_ref().and_then(|v| v.entry)).await?);

  content.push_str(&checks_told(ground, id, standing, verdict.as_ref()).await?);

  if let Some(verdict) = &verdict
    && let Some(since) = since_content(ground, id, standing, verdict).await?
  {
    content.push_str(&since);

    return Ok(content);
  }

  content.push_str(&changed_diff(ground, standing.item, &standing.worker).await?);

  Ok(content)
}

fn checks_unread(why: String) -> Refused {
  refused(
    StatusCode::SERVICE_UNAVAILABLE,
    "checks-unread",
    format!("the checks run when the work is said to be done could not be run: {why}; say it again"),
  )
}

// The configured checks run on the checkouts the job holds where the word leads to a verification: refused with the
// words of those that failed, else their findings kept with where the checkouts stood for the verification to read.
pub(super) async fn work_checked(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  heads: &BTreeMap<String, String>,
) -> Result<(), Refused> {
  let Some(stage) = check_stage_after(standing) else {
    return Ok(());
  };
  let judged = last_verdict(ground, id, standing.item, stage)
    .await
    .map_err(checks_unread)?
    .map(|verdict| verdict.heads)
    .unwrap_or_default();
  let held = held_checkouts(&ground.db, id, standing.assignment).await;
  let findings = work_checks::run(&ground.db, &held, &judged).await.map_err(checks_unread)?;

  if let Some(words) = work_checks::refusal(&findings) {
    return Err(refused(StatusCode::CONFLICT, "checks-failed", words));
  }

  keep_findings(&ground.db, id, heads, findings).await
}

async fn keep_findings(
  db: &DatabaseConnection,
  id: i64,
  heads: &BTreeMap<String, String>,
  findings: Vec<work_checks::Finding>,
) -> Result<(), Refused> {
  let key = work_checks::kept_key(id);

  if findings.is_empty() {
    return agency_server::queue::settings::forget(db, &key)
      .await
      .map_err(|why| Refused::failed(why.detail));
  }

  let kept = serde_json::to_string(&work_checks::Kept {
    heads: heads.clone(),
    findings,
  })
  .map_err(Refused::failed)?;

  agency_server::queue::settings::set(db, &key, &kept)
    .await
    .map_err(|why| Refused::failed(why.detail))
}

// What a verification is told of the checks: those the word that the work is done ran where the checkouts still
// stand as they did, else checks run now, the failed ones told as well (a supervisor's pass and a job taken up
// again come here). Nothing where no check stands.
async fn checks_told(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  verdict: Option<&Verdict>,
) -> Result<String, String> {
  let heads = held_heads(&ground.db, id, standing).await;
  let kept = agency_server::queue::settings::get(&ground.db, &work_checks::kept_key(id))
    .await
    .map_err(|why| why.detail)?
    .and_then(|kept| serde_json::from_str::<work_checks::Kept>(&kept).ok())
    .filter(|kept| kept.heads == heads);
  let findings = match kept {
    Some(kept) => kept.findings,
    None => {
      let held = held_checkouts(&ground.db, id, standing.assignment).await;
      let judged = verdict.map(|verdict| verdict.heads.clone()).unwrap_or_default();

      work_checks::run(&ground.db, &held, &judged).await?
    }
  };

  Ok(work_checks::section(&findings))
}
