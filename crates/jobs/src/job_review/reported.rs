use super::account::{recorded_report, settled_report};
use super::checks::{Heard, Told, kept_checks, named_checks, tell_check, told_done, with_live_checks};
use super::heads::{checkout_states, held_checkouts, held_heads, tell_heads};
use super::paid::with_paid_calls;
use super::times::with_stage_times;
use super::plan::{settled_plan, settles_plan};
use super::questions::put_blocked;
use super::record::{entry, parts_entry};
use super::run_on::{Handover, Ran, RanOut, forked, ran_out, runs_on, uncommitted};
use super::said::{Said, heard_said};
use super::standing::{Standing, standing};
use super::verify::{told_with, verifier_failed, verifier_passed};
use super::words::{recorded_entries, reference, token_values};
use super::{QUESTION, WAIT_BEGINS};
use crate::control::work::{SPENT_ADDED, job, publish};
use crate::job_branches;
use crate::job_review_moves as moves;
use agency_server::job_facts::CLOSE;
use agency_server::notice_settings::orderer_examines;
use agency_server::places::Ground;
use agency_server::run_ledger::Spent;
use policy::job_review::JOB_REVIEW;
use serde_json::json;
use std::ops::ControlFlow;
use store::run;

/// A job's answered send written into its review (docs/job-review.md, 「The checks」): the report or the answer
/// written as its entry, the job standing `reviewing` with what the send spent added, its slot given back, and its
/// orderer told the check due now.
pub async fn reported(
  ground: &Ground,
  id: i64,
  words: &str,
  spent: Option<Spent>,
  carries: bool,
) -> Option<Handover> {
  let db = &ground.db;
  let Ok(mut standing) = standing(db, id).await else {
    return None;
  };
  let said = heard_said(db, id, &standing, None).await;
  let asked = standing.step.as_deref() == Some(QUESTION);
  let heard = if asked { Heard::Answer } else { Heard::Report };
  let blocked = match &said {
    Said::Blocked { why } => Some(why.clone()),
    _ => None,
  };
  // Where the report ends at a review node: the stage that ended, whose entry the report is written under, and the
  // review stage the row moves to.
  let mut review: Option<Standing> = None;
  // What this send's words leave to be handed on: of the investigation, the plan settled over all of them, else the
  // account of the stage.
  let investigating = settles_plan(&standing);
  // A report said to be done is whole, so an answer to a question about it stands beside it.
  let done_before = told_done(&standing).filter(|_| asked);
  let beside = done_before.is_some();
  // An answer that names no check owed once the change is live leaves the ones named before it standing.
  let said = match (said, done_before) {
    (Said::Stands { live_checks }, Some(named)) if live_checks.is_empty() => {
      Said::Stands { live_checks: named }
    }
    (said, _) => said,
  };
  let merges = asked || (standing.stage.is_some() && standing.step.as_deref() != Some(CLOSE));
  let plan = match (investigating, merges) {
    (true, _) => settled_plan(&standing, words),
    (false, true) => account(ground, id, &standing, words, asked, beside).await,
    (false, false) => words.to_owned(),
  };

  if !asked && blocked.is_some() {
    standing.found = uncommitted(&held_checkouts(db, id, standing.assignment).await).await;
    standing.check = Some(JOB_REVIEW.check.name.clone());
    standing.words = Some(told_with(&plan, &standing.found));
  } else if !asked {
    match run_on_or_owed(ground, id, &mut standing, &said, carries, (words, &plan), spent).await {
      ControlFlow::Break(handed) => return handed,
      ControlFlow::Continue(at_node) => review = at_node,
    }

    standing.check = Some(JOB_REVIEW.check.name.clone());
    standing.words = Some(told_with(&plan, &standing.found));
  } else {
    standing.words = Some(plan.clone());
  }
  // The checks owed once the change is live ride the final report to the orderer: the close's own word names none,
  // so those the work named as its stage ran on, kept on the job, are what agency's review reads of it
  // (docs/job-review.md, 「The worker's word that the work is done」).
  let said = match (&said, standing.step.as_deref()) {
    (Said::Stands { .. }, Some(CLOSE)) => Said::Stands {
      live_checks: kept_checks(&standing.live_checks),
    },
    _ => said,
  };
  let stood = match said.left_undone() {
    true => checkout_states(db, id, standing.assignment).await,
    false => None,
  };
  let told = Told::after(standing.told.as_deref(), heard, said.clone(), stood);
  let [input, output, cache_read, cache_write] = token_values(spent.as_ref());
  let written = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = $1,
           "review_words" = $2, "report" = $3, "review_told" = $11,
           "review_stages" = COALESCE($12, "review_stages"), "review_stage" = COALESCE($13, "review_stage"),
           "review_nodes" = COALESCE($14, "review_nodes"), "review_round" = COALESCE($15, "review_round"),
           {WAIT_BEGINS}, {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#
    ),
    vec![
      standing.check.clone().into(),
      standing.words.clone().into(),
      plan.into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      input,
      output,
      cache_read,
      cache_write,
      told.into(),
      review
        .as_ref()
        .map(|_| serde_json::to_string(&standing.stages).unwrap_or_default())
        .into(),
      review.as_ref().and(standing.stage).into(),
      review.as_ref().and_then(|_| standing.kept_nodes()).into(),
      review.as_ref().map(|_| standing.round).into(),
    ],
  )
  .await;

  match written {
    Ok(0) => return None,
    Ok(_) => crate::control::work::add_job_cost(db, id, spent, None).await,
    Err(why) => {
      eprintln!("job {id}: its report was not written into its review: {}", why.detail);
      return None;
    }
  }

  println!(
    "job {id}: reviewing, {} of round {}",
    if asked { "an answer" } else { "a report" },
    standing.round
  );
  let mut labels = match beside {
    true => json!({ "beside": "report" }),
    false => json!({}),
  };
  let heads = held_heads(db, id, &standing).await;

  tell_heads(&mut labels, heads);

  // What was found beside the report, and the checks owed once the change is live, are written with it, since the
  // line the orderer is told names no words.
  let written_words = match asked {
    true => words.to_owned(),
    false => {
      let timed = with_stage_times(ground, id, &standing, told_with(words, &standing.found)).await;

      with_paid_calls(ground, id, timed).await
    }
  };
  let written_words = with_live_checks(written_words, named_checks(&said));

  // The report of a stage a review node examines stands under the stage it was made at.
  let ended = review.as_ref().unwrap_or(&standing);

  entry(
    ground.vars(),
    id,
    ended,
    if asked { "answer" } else { "report" },
    &written_words,
    &standing.worker,
    labels,
  )
  .await;

  moves::moved(
    db,
    id,
    if asked { moves::ANSWER_HANDED } else { moves::HANDED },
    "agency",
    ended.stage,
    ended.round,
  )
  .await;

  // A blocked word is asked of the supervisor whoever examines. Where agency examines the work itself, no orderer
  // is told of the check (`self_review` takes it up).
  if let Some(why) = blocked {
    put_blocked(ground, id, &standing, &why, &written_words, heard).await;
  } else if orderer_examines(&ground.db).await {
    tell_check(&ground.db, ground.vars(), id, &standing, heard, &said).await;
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  None
}

// The account of the stage once the send's words followed the words under review, or, where a job that took
// another up has none under review, what the record keeps of the stage.
async fn account(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  asked: bool,
  beside: bool,
) -> String {
  if let Some(before) = &standing.words {
    return settled_report(before, words, beside);
  }

  let (Some(stage), Some(_)) = (standing.stage, standing.resumed_from) else {
    return words.to_owned();
  };
  let mut entries = recorded_entries(ground, id, standing.item).await.unwrap_or_else(|why| {
    eprintln!("job {id}: the report before this one was not read: {why}");
    Vec::new()
  });
  let kind = if asked { "answer" } else { "report" };

  entries.push(json!({ "kind": kind, "stage": stage, "ref": reference(id), "body": words, "labels": {} }));
  recorded_report(standing, &entries, stage)
}

// What a report that is not yet owed its check comes to: `Break` where the send ends here, with the next send it
// hands over if any, else `Continue` with the report owed its examination, naming the stage that ended where a
// review node takes it up.
async fn run_on_or_owed(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  said: &Said,
  carries: bool,
  (words, plan): (&str, &str),
  spent: Option<Spent>,
) -> ControlFlow<Option<Handover>, Option<Standing>> {
  // A stage whose work is not examined runs on where its send ended whole over work that stands where the step
  // belongs: its report is written, its task done and the next stage handed over, with no check owed and nobody
  // told. Where it cannot, what was found is told of it with its report
  // (docs/job-review.md, 「A stage that is not examined runs on」).
  let mut review = None;

  match runs_on(ground, id, standing, said, plan, carries).await {
    // An examined report is told with the files its checkouts hold outside any commit, which its pass would
    // send back (docs/job-review.md, 「The close's send」).
    Ran::Examined => {
      standing.found = uncommitted(&held_checkouts(&ground.db, id, standing.assignment).await).await;
    }
    Ran::Short(why) => standing.found = why,
    // A review node stands behind the stage: its report is the one the supervisor examines there, the check due
    // on the stage of that node (docs/job-review.md, 「Stages」).
    Ran::Review {
      next,
      stages,
      nodes,
      found,
    } => {
      let left = standing.clone();

      standing.found = found;
      standing.stage = Some(next);
      standing.round = 1;
      standing.stages = stages;
      standing.nodes = Some(nodes);
      review = Some(left);
    }
    // The verifier ruled: a pass hands the close over, and a fail sends the implementation the work again
    // (docs/job-review.md, 「Stages」).
    Ran::Verdict { pass: true, .. } => {
      return ControlFlow::Break(
        verifier_passed(ground, id, standing, words, spent, named_checks(said)).await,
      );
    }
    Ran::Verdict { pass: false, found } => {
      standing.found = found;

      return ControlFlow::Break(verifier_failed(ground, id, standing, words, spent).await);
    }
    Ran::Fork { stages, nodes } => {
      return ControlFlow::Break(
        forked(ground, id, standing.clone(), (words, plan), spent, (stages, nodes), said).await,
      );
    }
    Ran::On {
      next,
      stages,
      nodes,
    } => {
      let left = standing.stage.unwrap_or_default();

      match job_branches::content_on(ground, id, standing, left, next, stages.len(), plan).await {
        // What the next stage is to be given could not be read: the report is examined as an examined stage's
        // would, and the orderer is told.
        Err(why) => eprintln!("job {id}: its next stage was not handed over: {why}"),
        Ok(content) => match ran_out(
          ground,
          id,
          standing,
          (plan, words),
          spent,
          next,
          &stages,
          nodes,
          &content,
          (moves::RAN_ON, "agency"),
          Some(named_checks(said)),
        )
        .await
        {
          RanOut::Handed(handed) => {
            parts_entry(ground.vars(), id, standing, left).await;

            return ControlFlow::Break(Some(handed));
          }
          // A job stopped meanwhile is examined by nobody and its report was not written: the send ends here.
          RanOut::Stopped => return ControlFlow::Break(None),
          // The row would not move: the report is examined as an examined stage's would, and the orderer is
          // told.
          RanOut::Unwritten => {}
        },
      }
    }
  }

  ControlFlow::Continue(review)
}
