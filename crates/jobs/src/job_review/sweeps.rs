use super::WAIT_CLOSE;
use super::checks::{
  CHECK_DUE, Heard, Told, check_moved, check_owed, keep_live_checks, named_checks, tell_check, told_unowed,
};
use super::moves::{
  Action, Handed, acted, ask_as_blocked, close_sent, ending, held_for_steps, most_sent_back, passed,
  plan_for,
};
use super::record::entry;
use super::run_on::sent_back_open;
use super::said::Said;
use super::standing::standing;
use crate::control::work::{job, publish};
use crate::job_review_moves as moves;
use crate::sessions::JobSessions;
use agency_server::notice_settings::orderer_examines;
use agency_server::places::Ground;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::json;
use std::sync::Arc;
use store::all;

/// Every job standing under review and waiting on a send it owes: the close send whose permission could not be
/// written, or the stage that works on the live system whose item is now deployed. Read every few seconds beside
/// the resting runs, so nothing is sent back by a supervisor's hand
/// (docs/job-review.md, 「The close's send」 and 「A stage that works on the live system」).
pub async fn owed_sends(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let rows = match all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "state" = 'reviewing' AND "review_waits" IN ('close', 'live')"#,
    vec![],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("job review: the waiting reviews were not read: {}", why.detail);
      return;
    }
  };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let mut standing = match standing(&ground.db, id).await {
      Ok(standing) if standing.state == "reviewing" => standing,
      _ => continue,
    };

    if standing.waits.as_deref() == Some(WAIT_CLOSE) {
      match close_sent(ground.clone(), sessions.clone(), id, &mut standing).await {
        // Nothing stands outside its main branch: no close is owed and no close send can be handed, so the job
        // ends as a pass would end it rather than holding its seat in a wait nothing will answer
        // (docs/job-review.md, 「The close's send」).
        Ok(false) => {
          if let Err(why) = ending(ground.clone(), id, &mut standing, &JOB_REVIEW.actor).await {
            eprintln!("job {id}: its review was not ended with nothing to merge: {}", why.error);
          }
        }
        Ok(true) => {}
        Err(why) => eprintln!("job {id}: its close send was not handed over: {}", why.error),
      }
    }
  }
}

/// The review agency makes itself where the orderer examines nothing (docs/job-review.md, 「The checks」): words
/// whose send said with `bmo job done` that the work is done pass it, the checks they named owed once it is live
/// kept on the job, and the owner's ruling passes it too. A report whose send did not say it is answered with the
/// policy's question; an answer whose send did not say it goes back to the job with that question, and is put to
/// the owner once the work was sent back its most. A report that came back after such an answer with every checkout
/// standing as it did is put to the supervisor as blocked work instead. Words saying the work is blocked whose question could not be put
/// go to the orderer.
/// Nothing is read off the words themselves.
pub async fn self_review(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let db = &ground.db;

  if orderer_examines(db).await {
    return;
  }

  let Ok(rows) = all(db, &told_unowed(), vec![]).await else {
    return;
  };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let Ok(told) = row.try_get::<String>("", "review_told") else { continue };
    let Ok(told) = serde_json::from_str::<Told>(&told) else { continue };
    let Ok(mut standing) = standing(db, id).await else { continue };

    if let Said::Blocked { .. } = told.said {
      tell_check(db, ground.vars(), id, &standing, told.heard, &told.said).await;
      println!("job {id}: its send said its work is blocked, so its orderer examines it");
      continue;
    }

    if told.still {
      match ask_as_blocked(&ground, id, &mut standing, &JOB_REVIEW.stood_still).await {
        Ok(()) => println!("job {id}: nothing moved since it was sent back, so its supervisor is asked"),
        Err(why) => eprintln!("job {id}: its unmoved report was not put to the supervisor: {}", why.error),
      }

      if let Ok((member, _)) = job(db, id).await {
        publish(&ground, "job.changed", member);
      }

      continue;
    }

    let (action, text) = match (&told.heard, &told.said) {
      (Heard::Report, Said::Unsaid | Said::Moved) => (Action::Ask, JOB_REVIEW.self_question.as_str()),
      (Heard::Answer, Said::Unsaid | Said::Moved) => {
        let action = if standing.rejections < most_sent_back(&standing) {
          Action::Reject
        } else {
          Action::Escalate
        };

        (action, JOB_REVIEW.self_question.as_str())
      }
      _ => (Action::Pass, ""),
    };
    let named = named_checks(&told.said);
    // Past the last stage the word has a place of its own, so it replaces no stage's checks.
    let place = standing.stage.unwrap_or(standing.stages.len() as i64);

    // A pass hands the next send the report alone, so the checks its word named stay only as the job keeps them.
    if action == Action::Pass
      && !named.is_empty()
      && let Err(why) = keep_live_checks(db, id, place, named).await
    {
      eprintln!("job {id}: the checks its word named were not kept: {why}");
      continue;
    }

    let handed = Handed {
      text,
      corrected: "",
    };

    match acted(ground.clone(), sessions.clone(), &JOB_REVIEW.actor, id, action, handed).await {
      Ok(_) => println!("job {id}: agency's own review made its move ({action:?})"),
      Err(why) => eprintln!("job {id}: agency's own review made no move: {}", why.error),
    }
  }
}

/// The reports whose record stands at a check the policy holds not, passed as they stand (docs/job-review.md,
/// 「The checks」): a job under review outlives the policy its check was read from, and no orderer is told of a
/// check that does not stand. Read at the pace the reviews that wait are read, so a replacement of agency takes
/// them on.
pub async fn pass_unheld_checks(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let db = &ground.db;
  let rows =
    match all(db, &format!(r#"SELECT "id", "review_check" FROM "jobs" WHERE {CHECK_DUE}"#), vec![]).await {
      Ok(rows) => rows,
      Err(why) => {
        eprintln!("job review: the checks the reviewing jobs stand on were not read: {}", why.detail);
        return;
      }
    };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let Ok(check) = row.try_get::<String>("", "review_check") else { continue };

    if JOB_REVIEW.holds(&check) {
      continue;
    }

    let Ok(mut standing) = standing(db, id).await else { continue };
    let item = standing.item;
    let owed = check_owed(db, item).await;

    // The plan is read before the pass is recorded, as it is for the orderer's own pass.
    let plan = plan_for(&mut standing);

    let held = match sent_back_open(&ground, sessions.clone(), id, &mut standing, &plan).await {
      Ok(false) => held_for_steps(&ground, sessions.clone(), id, &mut standing, "").await,
      held => held,
    };

    match held {
      Ok(false) => {}
      Ok(true) => {
        check_moved(db, ground.vars(), item, owed).await;

        if let Ok((member, _)) = job(db, id).await {
          publish(&ground, "job.changed", member);
        }

        continue;
      }
      Err(why) => {
        eprintln!("job {id}: its pass was not held back: {}", why.error);

        continue;
      }
    }

    entry(
      ground.vars(),
      id,
      &standing,
      "pass",
      &fill_marks(&JOB_REVIEW.unheld_pass, &[("check", &check)]),
      &JOB_REVIEW.actor,
      json!({ "check": check }),
    )
    .await;

    moves::moved(db, id, moves::PASSED, "agency", standing.stage, standing.round).await;

    if let Err(why) = passed(ground.clone(), sessions.clone(), &JOB_REVIEW.actor, id, standing, plan).await
    {
      eprintln!("job {id}: its review's unheld check {check} was not passed over: {}", why.error);

      continue;
    }

    check_moved(db, ground.vars(), item, owed).await;
    println!("job {id}: its review's check {check}, which the policy holds not, passed as it stood");

    if let Ok((member, _)) = job(db, id).await {
      publish(&ground, "job.changed", member);
    }
  }
}
