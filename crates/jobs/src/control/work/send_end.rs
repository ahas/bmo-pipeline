use super::carrying::{Carrying, keep_owed_words, kept_owed_words};
use super::finish::finish;
use super::hold::called_off;
use super::resume::{LET_GO, go_again, keeps_a_session, let_go};
use super::roads::roads_kept;
use super::row::{job, noted_line};
use crate::job_review::said_at;
use crate::sessions::{self, JobSessions};
use agency_server::herdr_backend::send_spent;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::road;
use agency_server::road::continued;
use agency_server::run_ledger;
use agency_server::run_ledger::{Closing, NotClosed, Spent};
use std::sync::Arc;
use store::run;

/// A job's send that ended after the process that launched it went away, ended as the launch would have
/// ended it (docs/api.md, 「assignments and jobs」): its run closed with the send's end, the job ended with
/// its report, its assignment released, its lease returned and its end told to the room.
pub async fn job_send_ended(ground: &Ground, id: i64, end: agent_session::SendEnd) {
  let ledger = match job(&ground.db, id).await {
    Ok((member, _)) => member["runId"].as_i64().unwrap_or_default(),
    Err(why) => {
      eprintln!("job {id}: its send's end was not written: {}", why.error);
      return;
    }
  };
  noted_cause(ground, id, &end).await;

  if waits_for_road(ground, id, ledger, &end).await
    || goes_on_in_new_session(ground, id, ledger, &end).await
  {
    return;
  }

  let ended = ended_of(ground, (id, None), ledger, end).await;
  let carried = Carrying::of(id);
  let handed = finish(ground, None::<Arc<JobSessions>>, id, Ok(Some(ended))).await;

  // A stage moved to another seat while its send was picked up goes on at the new seat, as a send the process
  // that launched it carried would have.
  if let (Some(handed), Some(sessions)) = (handed, sessions::of_ground(ground)) {
    tokio::spawn(async move {
      let _carried = carried;

      crate::job_review::carried_on(sessions.ground(), sessions, id, handed).await;
    });
  }
}

/// What the end of a branch's send taken up from the process before comes to, its run closed with it: an error that
/// sends the branch out again where agency let the send go, or its road stopped answering for a while, as while
/// agency's gateway restarts.
pub(crate) async fn branch_send_taken_up(
  ground: &Ground,
  (id, node): (i64, &str),
  ledger: i64,
  end: agent_session::SendEnd,
) -> Result<Option<Ended>, String> {
  let unserved = road::stopped_answering(&end, JOB_WORK_KEY).is_some_and(|stopped| {
    matches!(
      road::BlockKind::of_words(&stopped),
      Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. })
    )
  });

  if let_go(&end) || unserved || road::context_refused(&end) {
    closed(ground, ledger, agency_server::run_sweep::CUT, None, send_spent(&end)).await;

    return Err(LET_GO.to_owned());
  }

  Ok(Some(ended_of(ground, (id, Some(node)), ledger, end).await))
}

// A job's send picked up across agency's restart that the model refused for the size of its session ends no job:
// its run is closed as failed, the words of the send stay kept and the job goes out again on the session it keeps,
// which the carrying moves to a new one on a handoff where it is refused again. No road is blocked, since the road
// answered. A job asked to stop or called off ends as its send did. Answers whether the job goes on.
async fn goes_on_in_new_session(
  ground: &Ground,
  id: i64,
  ledger: i64,
  end: &agent_session::SendEnd,
) -> bool {
  if !road::context_refused(end) || called_off(ground, id).await {
    return false;
  }

  let Some(carried) = owed_or_prompt(&ground.db, id).await else { return false };
  let line = "The model refused the job's send for the size of its session, so the job goes out again.";

  noted_line(ground, id, line).await;
  eprintln!("job {id}: {line}");
  closed(ground, ledger, "failed", None, send_spent(end)).await;
  keep_owed_words(&ground.db, id, Some(&carried)).await;

  if let Some(sessions) = sessions::of_ground(ground) {
    let continues = keeps_a_session(&ground.db, id).await;

    tokio::spawn(go_again(sessions.ground(), Some(sessions), id, continues, Carrying::of(id)));
  }

  true
}

// The words the job's next send carries: those it still owes, else its prompt; none where neither is read.
async fn owed_or_prompt(db: &sea_orm::DatabaseConnection, id: i64) -> Option<String> {
  match kept_owed_words(db, id).await {
    Some(words) => Some(words),
    None => job(db, id).await.ok().map(|(_, prompt)| prompt),
  }
}

// A job's send picked up across agency's restart that ended on its road unable to serve now — the connection
// refused or a server error, as while agency's gateway restarts — ends no job, as the live carrying's send does
// not (docs/sessions.md, 「A restart hands the session over」): the road is left with its block, the send's run
// closed in the ledger, and the job kept running with the words of its next send, the road's stop ahead of the
// words the send carried, to go on in the session the pickup kept once the road answers again. A limit that
// names the login it met waits on no block: agency rests that login, and the carrying passes it for another or
// waits for it to reopen. It goes on
// through the session contract where one stands, and otherwise through the launches that follow the pickup at
// the server's start. A job asked to stop, whose road is not known or whose road no failure blocks, a limit
// naming no login among them, ends as its send did. Answers whether the job waits.
async fn waits_for_road(ground: &Ground, id: i64, ledger: i64, end: &agent_session::SendEnd) -> bool {
  let Some(stopped) = road::stopped_answering(end, JOB_WORK_KEY) else {
    return false;
  };

  let met_on_a_login = matches!(
    end.failure,
    Some(agent_session::Failure::Limit {
      account: Some(_),
      ..
    })
  );

  if !met_on_a_login
    && !matches!(
      road::BlockKind::of_words(&stopped),
      Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. })
    )
  {
    return false;
  }

  if called_off(ground, id).await {
    return false;
  }

  let Some(taken) = roads_kept(ground, id)
    .await
    .and_then(|(roads, _)| roads.last().map(|(road, _)| road.clone()))
  else {
    return false;
  };

  // The road's block is what holds the job until the road answers; a road no failure blocks, one on a provider
  // that holds logins, has nothing to wait on beyond the login a limit rests.
  road::leave(ground, &taken, &stopped).await;

  if !met_on_a_login && road::block_until(ground, &taken).await.is_none() {
    return false;
  }

  let Some(carried) = owed_or_prompt(&ground.db, id).await else { return false };
  let line = policy::fill_marks(
    &policy::roads::ROADS.job.picked_up_waits,
    &[("road", &taken.words()), ("why", &stopped)],
  );

  noted_line(ground, id, &line).await;
  eprintln!("job {id}: {line}");
  closed(ground, ledger, "failed", None, send_spent(end)).await;
  keep_owed_words(&ground.db, id, Some(&continued(&taken, &stopped, &carried))).await;

  if let Some(sessions) = sessions::of_ground(ground) {
    let continues = keeps_a_session(&ground.db, id).await;

    tokio::spawn(go_again(sessions.ground(), Some(sessions), id, continues, Carrying::of(id)));
  }

  true
}

pub(crate) type Ended = (String, Option<String>, Option<String>, Option<Spent>);

// What a job's report says where its send stopped on a tool call written as text.
const TEXT_TOOL_CALL_REPORT: &str = "The send stopped on a tool call written as text rather than made. The \
  call did not run, so the job left no report. Check that the tool it called is offered to the run, then \
  run the job again.";

/// The words a job's send ended on (docs/job-review.md, 「The words」): the answers from the first that ended once
/// the step was said done at `said_at`, else the last alone, so a wait ahead of the report is no part of it; where
/// that answer is to words handed in, the ones before it too, so those words do not push the report out. The whole
/// answer where the send's road reads no answer of each send.
fn ended_on(end: &agent_session::SendEnd, said_at: Option<i64>) -> Option<String> {
  let answers = &end.answers;
  let Some(last) = answers.len().checked_sub(1) else {
    return end.answer.clone();
  };
  let mut from = said_at
    .and_then(|said| answers.iter().position(|answer| answer.ended_at.is_some_and(|at| at >= said)))
    .unwrap_or(last);

  while from > 0 && answers[from].opened == agent_session::Opened::Handed {
    from -= 1;
  }

  let said: Vec<&str> = answers[from..]
    .iter()
    .map(|answer| answer.text.as_str())
    .filter(|text| !text.trim().is_empty())
    .collect();

  Some(said.join("\n\n"))
}

/// What a job's end takes from its send's end: the outcome — none where the send answered — and the report
/// it leaves. An answer that is a tool call written as text is no report: the call never ran and the work
/// never happened, so the job ends failed with a line saying so rather than an empty outcome holding the
/// call's text (docs/api.md, 「A job ends by itself as its send ends」).
pub(super) fn ended_by(
  end: &agent_session::SendEnd,
  said_at: Option<i64>,
) -> (Option<String>, Option<String>) {
  // The call written as text is looked for in the last answer alone, where the send stopped.
  let last = end.answers.last().map(|last| last.text.as_str()).or(end.answer.as_deref());

  if matches!(end.outcome, agent_session::Outcome::Answered)
    && last.is_some_and(agency_server::door::written_call::text_tool_call)
  {
    return (Some("failed".to_owned()), Some(TEXT_TOOL_CALL_REPORT.to_owned()));
  }

  let answer = ended_on(end, said_at);
  let outcome = match end.outcome {
    agent_session::Outcome::Answered => None,
    other => Some(format!("{other:?}").to_lowercase()),
  };
  let report = match outcome {
    None => answer,
    Some(_) => answer.or_else(|| end.reason.clone()),
  };

  (outcome, report)
}

/// Why a job's send ended short kept on the job, as the engine's error kind names it; a send the engine names no
/// error for leaves what stands.
pub(super) async fn noted_cause(ground: &Ground, id: i64, end: &agent_session::SendEnd) {
  let Some(kind) = end.engine_error.as_ref().and_then(|engine| engine.kind.clone()) else {
    return;
  };

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "end_cause" = $1 WHERE "id" = $2"#,
    vec![kind.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: why its send ended was not kept: {}", why.detail);
  }
}

// What a job's send's end makes of the job, its run closed with it.
async fn ended_of(
  ground: &Ground,
  (id, node): (i64, Option<&str>),
  ledger: i64,
  end: agent_session::SendEnd,
) -> Ended {
  let spent = send_spent(&end);
  let context = end.reply.as_ref().and_then(|reply| reply.context_tokens);
  let (outcome, report) = ended_by(&end, said_at(&ground.db, id, node).await);

  closed(ground, ledger, outcome.as_deref().unwrap_or("answered"), context, spent).await;

  ("ended".to_owned(), outcome, report, spent)
}

// A job send's run closed in the ledger as the send ended, with what it spent.
pub(super) async fn closed(
  ground: &Ground,
  ledger: i64,
  outcome: &str,
  context_tokens: Option<i64>,
  spent: Option<Spent>,
) {
  let closing = Closing {
    finished_at: now_ms(),
    outcome: outcome.to_owned(),
    context_tokens,
    spent,
  };

  if let Err(NotClosed::Store(why)) = run_ledger::end(ground, ledger, &closing).await {
    eprintln!("run {ledger}: the job's run could not be closed in the ledger: {}", why.detail);
  }
}
