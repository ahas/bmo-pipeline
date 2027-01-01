use super::heads::{checkout_repository, forget_handed_close};
use super::standing::{ReviewSend, Standing, stage_session_kept, standing};
use super::words::{head, under, unsaid};
use super::{WAIT_CLOSE, WORK};
use crate::control::resumed_seats::{held_as, seat_regained};
use crate::control::work::carry_review_send;
use agency_server::control::Refused;
use agency_server::job_listener::Resumed;
use agency_server::places::Ground;
use agency_server::road::Road;
use sea_orm::DatabaseConnection;
use std::sync::Arc;
use store::{one, run};

// A send's session written on the job for the review's next send, and on the stage under way for work sent back
// to it; `what` names it where it could not be.
async fn keep_session(db: &DatabaseConnection, id: i64, resumed: &Resumed, what: &str) {
  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(resumed).unwrap_or_default().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: {what} was not kept: {}", why.detail);
  }

  if let Err(why) = stage_session_kept(db, id, resumed).await {
    eprintln!("job {id}: {what} was not kept on its stage: {why}");
  }
}

/// The session a job's send answered on, kept so the review's next send continues it.
pub async fn session_left(db: &DatabaseConnection, id: i64, taken: &Road, end: &agent_session::SendEnd) {
  let Some(session) = end.reply.as_ref().and_then(|reply| reply.session_id.clone()) else {
    return;
  };
  let resumed = Resumed {
    provider: taken.provider.clone(),
    account: end
      .reply
      .as_ref()
      .and_then(|reply| reply.account.clone())
      .or_else(|| taken.account.clone()),
    model: taken.model.clone(),
    session,
    effort: end.went_out.as_ref().and_then(|went| went.effort.clone()),
    prefix: end.prefix.clone(),
  };

  keep_session(db, id, &resumed, "the session its send answered on").await;
}

/// The session the job's review holds to continue, as its row keeps it; none where it holds none or it cannot be
/// read.
async fn held_session(db: &DatabaseConnection, id: i64) -> Option<Resumed> {
  one(db, r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "review_session").ok().flatten())
    .and_then(|text| serde_json::from_str::<Resumed>(&text).ok())
}

/// The session a job's send picked up across agency's restart worked in, kept for the review's next send exactly
/// as `session_left` keeps the one an end read here names (docs/sessions.md, 「A restart hands the session
/// over」; docs/job-review.md, 「The sends the review asks for」). `worked` is what the send's own record says:
/// the session its program worked in, on the road and at the effort that program ran at. The account and the
/// command key of the session the row holds carry over, since no record of a program states either and the send
/// went out on that road; where the row holds no session, `worked` answers the road whole. The name it gives
/// stands in the row in place of any earlier one, and every end of a picked-up send keeps it, answered or failed,
/// so the next send goes on in the conversation that send carried.
pub async fn session_picked_up(db: &DatabaseConnection, id: i64, worked: &Resumed) {
  if worked.session.is_empty() {
    return;
  }

  let said = |read: &str, held: String| if read.is_empty() { held } else { read.to_owned() };
  let resumed = match held_session(db, id).await {
    Some(held) => Resumed {
      provider: said(&worked.provider, held.provider),
      account: worked.account.clone().or(held.account),
      model: said(&worked.model, held.model),
      session: worked.session.clone(),
      effort: worked.effort.clone().or(held.effort),
      prefix: worked.prefix.clone().or(held.prefix),
    },
    None => worked.clone(),
  };

  keep_session(db, id, &resumed, "the session its picked-up send worked in").await;
}

/// A job whose send's program did not outlive agency's restart made ready to go out again in a new program
/// (docs/sessions.md, 「A restart hands the session over」): the session it resumes is the one that program was
/// working in, `written`, on the road, account and prefix of the session its last answered send left where it
/// holds one, which is the session the program resumed, else on `written`'s own; and the words of its send carry
/// `ahead` before them, once however many restarts it is resumed across.The job, keeping a session to continue, is launched again as a send its review asks for.
pub async fn keep_resumption(db: &DatabaseConnection, id: i64, written: &Resumed, ahead: &str) {
  let resumed = match held_session(db, id).await {
    Some(held) => Resumed {
      session: written.session.clone(),
      ..held
    },
    None => written.clone(),
  };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "review_session" = $1,
         "owed_words" = CASE WHEN starts_with("owed_words", $2) THEN "owed_words"
                             ELSE $2 || E'\n\n' || "owed_words" END
       WHERE "id" = $3 AND "owed_words" IS NOT NULL"#,
    vec![serde_json::to_string(&resumed).unwrap_or_default().into(), ahead.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the session its program left was not kept to resume: {}", why.detail);
  }
}

/// The writing that carries a job on from one report to its next send: its row stands at the review's position as
/// `standing` holds it — the plan it runs on, the stage under way or none for the final report, its round, the
/// count of times its work went back, what the review waits on — and the send goes out with all of it, in one
/// statement. A verdict cut off between the two would leave the job standing at a stage whose report still owed
/// its examination, at a round its send already left behind, or with its work counted as sent back and no rework
/// going out (docs/job-review.md, 「The checks」). Only a question's send leaves the check due standing: the same
/// report is examined again once its answer comes back, where every other verdict lets go of it and the report the
/// send brings comes with a check of its own.
pub(super) async fn carried_out<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  kind: &str,
  words: String,
) -> Result<(), Refused> {
  let words = under(head(ground.vars(), standing.item, standing.stage, &standing.stages).await, words);

  unsaid(&ground.db, id).await;

  // Work between two closes makes the next one a new one, though it names the same commits.
  if kind == WORK {
    forget_handed_close(&ground.db, id).await?;

    // Work sent back out of a merge wait is owed the word that only its merge is left, once it passes again.
    if standing.waits.as_deref() == Some(WAIT_CLOSE) {
      server_base::settings::set(&ground.db, &crate::merge_waits::back_key(id), WAIT_CLOSE)
        .await
        .map_err(|why| Refused::failed(why.detail))?;
    }
  }

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3, "rejections" = $4,
         "review_waits" = CASE WHEN $6 <> 'work' THEN $5 END, "review_step" = $6,
         "review_check" = CASE WHEN $6 = 'question' THEN "review_check" END, "owed_words" = $7,
         "review_nodes" = $9, "review_question" = NULL
       WHERE "id" = $8"#,
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      standing.stage.into(),
      standing.round.into(),
      standing.rejections.into(),
      standing.waits.clone().into(),
      kind.into(),
      words.clone().into(),
      id.into(),
      standing.kept_nodes().into(),
    ],
  )
  .await?;

  carry(ground, sessions, id, standing, words, false).await;

  Ok(())
}

// A stage handed over, carried as a send of its own: a new session opens on its words, which already carry the job's
// prompt, the content the stage is given and its step, so neither the session of the stage before nor any record of
// the review goes with it (docs/job-review.md, 「The sends the review asks for」).
pub(crate) async fn carried_on_new<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  words: String,
) -> Result<(), Refused> {
  carried_stage(ground, sessions, id, standing, words, false).await
}

// A stage handed over carried as a send of its own. Where `continues` is set, the part goes on in the session its
// row keeps, which `words` do not repeat the job's prompt for; else a new session opens on `words`.
pub(crate) async fn carried_stage<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  words: String,
  continues: bool,
) -> Result<(), Refused> {
  unsaid(&ground.db, id).await;

  run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3, "rejections" = $4,
         "review_waits" = $5, "review_step" = $6, "review_check" = NULL, "review_words" = NULL,
         "review_told" = NULL, "owed_words" = $7{forgotten}, "review_finding" = $9,
         "review_nodes" = $10
       WHERE "id" = $8"#,
      forgotten = if continues { "" } else { r#", "review_session" = NULL"# },
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      standing.stage.into(),
      standing.round.into(),
      standing.rejections.into(),
      standing.waits.clone().into(),
      WORK.into(),
      words.clone().into(),
      id.into(),
      standing.finding.clone().into(),
      standing.kept_nodes().into(),
    ],
  )
  .await?;

  carry(ground, sessions, id, standing, words, !continues).await;

  Ok(())
}

// The send the review asked for, carried apart from the answer.
async fn carry<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  words: String,
  fresh: bool,
) {
  let send = ReviewSend {
    words,
    resume: match fresh {
      true => None,
      false => standing.session.clone(),
    },
    fresh,
  };
  let standing = standing.clone();

  tokio::spawn(async move { gone_out(ground, sessions, id, &standing, send).await });
}

// A send the review asked for carried: the job's checkout taken again first where it gave it up, the job written
// running, and the send carried as the job's first send is.
async fn gone_out<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  send: ReviewSend,
) {
  if standing.parked && !reclaimed(&ground, id, standing.assignment, &standing.worker, true).await {
    return;
  }

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = $1 AND "state" = 'reviewing'"#,
    vec![id.into()],
  )
  .await
  {
    eprintln!("job {id}: its review's send was not started: {}", why.detail);
    return;
  }

  carry_review_send(ground, sessions, id, send).await;
}

/// A send the review asked for that had not gone out when agency restarted, carried again from the words the job
/// keeps (docs/api.md, 「assignments and jobs」): its checkout taken again where the job had still to take it,
/// and the send carried on the session the job's last send left, as it would have gone out.
pub async fn resumed_send<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
) {
  let words = store::one(&ground.db, r#"SELECT "owed_words" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "owed_words").ok().flatten());
  let (Ok(standing), Some(words)) = (standing(&ground.db, id).await, words) else {
    eprintln!("job {id}: the send its review asked for could not be read again");
    return;
  };
  // A job standing at a stage handed over keeps no session to continue: its kept words are the whole fresh
  // session's prompt. Past its first round they are work sent back, which a new session opens on the job's record
  // (docs/job-review.md, 「The sends the review asks for」).
  let fresh = standing.session.is_none() && standing.round <= 1;
  let send = ReviewSend {
    words,
    resume: standing.session.clone(),
    fresh,
  };

  gone_out(ground, sessions, id, &standing, send).await;
}

// How often a job that gave its checkout up looks again whether the checkout is free.
const RECLAIM_LOOK: std::time::Duration = std::time::Duration::from_secs(5);

// The checkout a parked job gave up taken again for it, once no other hold or job stands on it, however long
// that takes (docs/job-review.md, 「The owner's word」). While it waits the job stands under a checkout hold naming
// the repository, with the moment the wait began. Where `seated`, a seat for the job's next send is settled before
// each try, so no checkout is held while the job waits for one. False where the job was stopped while it waited.
pub(crate) async fn reclaimed(
  ground: &Ground,
  id: i64,
  assignment: i64,
  worker: &str,
  seated: bool,
) -> bool {
  let db = &ground.db;
  let mut moved_to = None;

  loop {
    // A stage moved while a seat is waited for goes on to its new seat, so there only a stop ends the wait.
    let off = match seated {
      true => !seat_regained(ground, id, &mut moved_to).await,
      false => crate::control::work::called_off(ground, id).await,
    };

    if off {
      return false;
    }

    let taken = run(
      db,
      r#"UPDATE "assignments" SET "state" = 'running', "changed_at" = $1
         WHERE "id" = $2
           AND NOT EXISTS (SELECT 1 FROM "assignments" a
                 WHERE a."worker_name" = $3 AND a."id" <> $2 AND a."state" IN ('held', 'running'))
           AND NOT EXISTS (SELECT 1 FROM "jobs" j
                 WHERE j."worker_name" = $3 AND j."id" <> $4
                   AND (j."state" IN ('starting', 'running') OR (j."state" = 'reviewing' AND NOT j."review_parked")))"#,
      vec![server_base::now_ms().into(), assignment.into(), worker.to_owned().into(), id.into()],
    )
    .await;

    match taken {
      Ok(1..) => break,
      Ok(0) => {
        if !held_as(ground, id, server_base::job_hold::CHECKOUT).await {
          let repository = checkout_repository(db, worker).await;
          let why = format!("it waits for its checkout of {repository} to be free again");

          crate::control::work::hold_job(
            ground,
            id,
            Some(server_base::job_hold::Hold::naming(
              server_base::job_hold::CHECKOUT,
              repository.clone(),
              why,
            )),
            false,
          )
          .await;
          crate::control::work::noted_line(
            ground,
            id,
            &format!("Waiting for its checkout of {repository}"),
          )
          .await;
        }
      }
      Err(why) => eprintln!("job {id}: its checkout {worker} could not be taken again yet: {}", why.detail),
    }

    tokio::time::sleep(RECLAIM_LOOK).await;
  }

  if held_as(ground, id, server_base::job_hold::CHECKOUT).await {
    crate::control::work::hold_job(ground, id, None, false).await;
  }

  if seated {
    crate::control::work::withdraw_move(ground, id).await;
  }

  if let Err(why) =
    run(db, r#"UPDATE "jobs" SET "review_parked" = false WHERE "id" = $1"#, vec![id.into()]).await
  {
    eprintln!("job {id}: its checkout was taken again but not marked: {}", why.detail);
  }

  println!("job {id}: took its checkout {worker} again");

  true
}
