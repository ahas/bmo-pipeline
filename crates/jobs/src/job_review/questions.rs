use super::checks::{Heard, Told, tell_check};
use super::plan::rework_asked;
use super::record::entry;
use super::said::Said;
use super::sends::carried_out;
use super::standing::{Standing, standing};
use super::words::{head, under};
use super::{WAIT_BEGINS, WORK, actor_of};
use crate::control::refused;
use crate::control::work::{job, publish};
use crate::job_review_moves as moves;
use crate::watches::job_events::QUESTION_OWED;
use agency_server::control::Refused;
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::places::Ground;
use agency_server::queue::orderer::{JobService, Orderer};
use axum::http::StatusCode;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use store::{one, run};

/// The question of a send that said its work is blocked, put to the supervisor alone with no recommendation and no
/// wait, so only an answer settles it (docs/job-review.md, 「The owner's word」). Where it cannot be put, the
/// orderer is told of the check.
pub(crate) async fn put_blocked(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  why: &str,
  words: &str,
  heard: Heard,
) {
  let text = fill_marks(
    &JOB_REVIEW.blocked_question,
    &[("why", why), ("words", words), ("job", &id.to_string())],
  );
  let question = json!({
    "supervisorOnly": true,
    "choices": [JOB_REVIEW.blocked_go_on, JOB_REVIEW.take_it],
  });

  if let Err(refusal) = asked(ground, &JOB_REVIEW.actor, id, standing, words, text, question).await {
    eprintln!("job {id}: its blocked work was not put to the supervisor: {}", refusal.error);

    let said = Said::Blocked {
      why: why.to_owned(),
    };

    tell_check(&ground.db, ground.vars(), id, standing, heard, &said).await;
  }
}

// The work put to the owner: the escalation written and the owner's question asked on the item.
pub(super) async fn escalated(
  ground: &Ground,
  agent: &str,
  id: i64,
  standing: &Standing,
  text: &str,
) -> Result<i64, Refused> {
  let ask = fill_marks(
    &JOB_REVIEW.question_text,
    &[
      ("words", text),
      ("job", &id.to_string()),
      ("rejections", &standing.rejections.to_string()),
    ],
  );
  let question = json!({
    "choices": [JOB_REVIEW.send_back, JOB_REVIEW.take_it],
    "recommendation": { "answer": JOB_REVIEW.take_it, "why": JOB_REVIEW.take_it_why },
    "waitMs": JOB_REVIEW.owner_wait_seconds * 1000,
  });

  asked(ground, agent, id, standing, text, ask, question).await
}

// A question of the review put on the job's item to its supervisor, `ask` its words and `question` what it says
// beside them, `text` entered as the escalation; the job waits on it from here.
async fn asked(
  ground: &Ground,
  agent: &str,
  id: i64,
  standing: &Standing,
  text: &str,
  ask: String,
  mut question: Value,
) -> Result<i64, Refused> {
  let check = standing.check.clone().unwrap_or_default();
  // The question goes to the supervisor, which settles it or puts it to the owner in its own words; it never goes
  // before the owner as the review wrote it.
  let Some(service) = JobService::of_supervisor(ground.vars()) else {
    return Err(refused(
      StatusCode::BAD_GATEWAY,
      "upstream-failed",
      "no supervisors' token is named to put the work to the owner: name BMO_JOB_CHAT_TOKEN, or \
       BMO_JOB_CHAT_TOKEN_FILE holding a file that does"
        .to_owned(),
    ));
  };
  question["askerName"] = json!(JOB_REVIEW.actor);
  question["itemId"] = json!(standing.item);
  question["addressee"] = json!("supervisor");
  question["text"] =
    json!(under(head(ground.vars(), standing.item, standing.stage, &standing.stages).await, ask));
  let upstream = |why| refused(StatusCode::BAD_GATEWAY, "upstream-failed", why);
  let number = match waiting_question(&service, &question).await.map_err(upstream)? {
    Some(number) => number,
    None => service
      .call(reqwest::Method::POST, "/questions", Some(&question))
      .await
      .map_err(upstream)?["id"]
      .as_i64()
      .ok_or_else(|| upstream("the job service answered the owner's question with no number".to_owned()))?,
  };

  entry(
    ground.vars(),
    id,
    standing,
    "escalation",
    text,
    agent,
    json!({ "check": check, "question": number.to_string() }),
  )
  .await;
  run(
    &ground.db,
    &format!(r#"UPDATE "jobs" SET "review_question" = $1, {WAIT_BEGINS} WHERE "id" = $2"#),
    vec![number.into(), id.into()],
  )
  .await?;
  moves::moved(&ground.db, id, moves::ESCALATED, actor_of(agent), standing.stage, standing.round).await;
  println!("job {id}: its work was put to the owner as question #{number}");

  Ok(number)
}

// The question on the item still waiting for an answer that asks what `question` asks — the same asker, words
// and choices — where one stands: an escalation made again after its question landed but its answer did not
// takes that one, so the owner is asked once and told once.
async fn waiting_question(service: &JobService, question: &Value) -> Result<Option<i64>, String> {
  let Some(item) = question["itemId"].as_i64() else {
    return Ok(None);
  };
  let page = service
    .call(reqwest::Method::GET, &format!("/questions?itemId={item}&limit=500"), None)
    .await?;
  let asks_the_same = |standing: &&Value| {
    matches!(standing["state"].as_str(), Some("open" | "paused"))
      && ["askerName", "text", "choices"].iter().all(|field| standing[field] == question[field])
  };

  Ok(
    page["items"]
      .as_array()
      .into_iter()
      .flatten()
      .rev()
      .find(asks_the_same)
      .and_then(|one| one["id"].as_i64()),
  )
}

// The job whose work waits on the owner's question, where one does.
async fn waiting_on(db: &DatabaseConnection, question: i64) -> Option<i64> {
  one(
    db,
    r#"SELECT "id" FROM "jobs" WHERE "review_question" = $1 AND "state" = 'reviewing' ORDER BY "id" DESC LIMIT 1"#,
    vec![question.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<i64>("", "id").ok())
}

/// The owner's question past its due time (docs/job-review.md, 「The owner's word」): the job whose work waits on
/// it gives its checkout up, and its orderer is told to launch the work that can go now. The same event taken
/// again moves nothing more and owes the notice again, so a stop between the two leaves it owed. Fails only where
/// the notice could not be owed, so the event is taken again.
pub async fn question_due(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  question: i64,
) -> Result<(), String> {
  let Some(id) = waiting_on(db, question).await else {
    return Ok(());
  };
  let Ok(standing) = standing(db, id).await else {
    return Ok(());
  };

  if !parked_on(db, id, &standing, question).await || Receiver::of(vars).is_none() {
    return Ok(());
  }

  let (member, _) = job(db, id).await.map_err(|why| why.error)?;
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
  let order = fill_marks(
    &JOB_REVIEW.parked_order,
    &[
      ("item", &standing.item.to_string()),
      ("job", &id.to_string()),
      ("question", &question.to_string()),
    ],
  );
  let body = instruction(
    "job-review-parked",
    standing.item,
    &orderer,
    format!("The job of Job#{} gave its checkout up", standing.item),
    order,
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Once))
    .await
    .map_err(|why| format!("job {id}: its checkout given up was not owed: {why}"))
}

// The checkout and seat of the job `id` given up while `question` waits. False where they could not be.
async fn parked_on(db: &DatabaseConnection, id: i64, standing: &Standing, question: i64) -> bool {
  if standing.parked {
    return true;
  }

  if !given_up(db, id, standing.assignment).await {
    return false;
  }

  println!(
    "job {id}: gave its checkout {} up while its question #{question} waits",
    standing.worker
  );

  true
}

/// The checkout of a waiting job released and its seat left to be given back. False where the checkout could not be.
pub(super) async fn given_up(db: &DatabaseConnection, id: i64, assignment: i64) -> bool {
  if let Err(why) = run(
    db,
    r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2 AND "state" IN ('held', 'running')"#,
    vec![agency_server::now_ms().into(), assignment.into()],
  )
  .await
  {
    eprintln!("job {id}: its checkout was not given up: {}", why.detail);
    return false;
  }

  let _ = run(db, r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = $1"#, vec![id.into()]).await;

  true
}

/// A blocked job's question past its due time (docs/job-review.md, 「The owner's word」): the job gives its checkout
/// up and nobody is told, until the question has stood a whole retell span since it was asked or last told of, when
/// its own notice is told again. When it was last told of is that notice's mark. False where no job waits on the
/// question.
pub async fn blocked_due(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  question: i64,
  orderer: &Orderer,
) -> Result<bool, String> {
  let Some(id) = waiting_on(db, question).await else {
    return Ok(false);
  };
  let Ok(standing) = standing(db, id).await else {
    return Ok(true);
  };

  parked_on(db, id, &standing, question).await;

  let since = one(db, r#"SELECT "review_since" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.detail)?
    .and_then(|row| row.try_get::<Option<i64>>("", "review_since").ok().flatten());
  let Some(since) = since else {
    return Ok(true);
  };
  let key = format!("{QUESTION_OWED}{question}");
  let told = outbox::owed(db, &key)
    .await?
    .remove("")
    .and_then(|owed| owed.mark.parse::<i64>().ok())
    .unwrap_or(since);
  let now = agency_server::now_ms();

  if now - told < JOB_REVIEW.blocked_retell_seconds * 1000 {
    return Ok(true);
  }

  let order = fill_marks(
    &JOB_REVIEW.blocked_waiting,
    &[
      ("item", &standing.item.to_string()),
      ("job", &id.to_string()),
      ("question", &question.to_string()),
      ("minutes", &((now - since) / 60_000).to_string()),
    ],
  );
  let body = instruction(
    "question-awaits-answer",
    question,
    orderer,
    format!("The job of Job#{} still waits on question #{question}", standing.item),
    order,
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Kept).marked(now.to_string()))
    .await
    .map_err(|why| format!("job {id}: its blocked question was not owed again: {why}"))?;
  println!("job {id}: its blocked question #{question} told again");

  Ok(true)
}

/// The supervisor's answer to a blocked job's question sent on to the job itself, in the session it stands in, with
/// nothing counted as sent back (docs/job-review.md, 「The owner's word」). False where the answer is not one to
/// send on, so it is the orderer's to take.
pub async fn answered_blocked<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  reply: &Value,
) -> bool {
  let Some(question) = reply["questionId"].as_i64() else {
    return false;
  };
  let words = answer_of(reply);

  if words.is_empty() || reply["choice"].as_str() == Some(JOB_REVIEW.take_it.as_str()) {
    return false;
  }

  let Some(id) = waiting_on(&ground.db, question).await else {
    return false;
  };
  let blocked = one(&ground.db, r#"SELECT "review_told" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "review_told").ok().flatten())
    .and_then(|told| serde_json::from_str::<Told>(&told).ok())
    .is_some_and(|told| matches!(told.said, Said::Blocked { .. }));
  let Ok(mut standing) = standing(&ground.db, id).await else {
    return false;
  };

  if !blocked {
    return false;
  }

  let told = standing.clone();

  standing.round += 1;
  standing.check = None;
  let asked = fill_marks(&JOB_REVIEW.blocked_answered, &[("words", &words)]);
  let asked = rework_asked(&standing, standing.stage, asked);

  if let Err(why) = carried_out(ground.clone(), sessions, id, &standing, WORK, asked).await {
    eprintln!("job {id}: the answer to its blocked question was not sent on: {}", why.error);
    return false;
  }

  let actor = reply["actorName"].as_str().unwrap_or("owner");
  let labels = json!({ "question": question.to_string(), "blocked": "answer" });

  entry(ground.vars(), id, &told, "ruling", &words, actor, labels).await;
  moves::moved(&ground.db, id, moves::RULED, "owner", told.stage, told.round).await;

  if let Ok((member, _)) = job(&ground.db, id).await {
    publish(&ground, "job.changed", member);
  }

  true
}

// What a settling reply answered: its choice and its words.
fn answer_of(reply: &Value) -> String {
  [reply["choice"].as_str(), reply["text"].as_str()]
    .into_iter()
    .flatten()
    .map(str::trim)
    .filter(|said| !said.is_empty())
    .collect::<Vec<_>>()
    .join("\n\n")
}

/// The owner's settling answer to a job's question (docs/job-review.md, 「The owner's word」): written as the
/// round's ruling, and told to the orderer as the check due, with the owner's words.
pub async fn ruled(db: &DatabaseConnection, vars: &BTreeMap<String, String>, reply: &Value) {
  let Some(question) = reply["questionId"].as_i64() else {
    return;
  };
  let Some(id) = waiting_on(db, question).await else {
    return;
  };
  let Ok(mut standing) = standing(db, id).await else {
    return;
  };
  let words = answer_of(reply);
  let actor = reply["actorName"].as_str().unwrap_or("owner");

  if let Err(why) = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_question" = NULL, "review_told" = $2, {WAIT_BEGINS} WHERE "id" = $1"#
    ),
    vec![id.into(), Told::now(Heard::Ruling, Said::Unsaid).into()],
  )
  .await
  {
    eprintln!("job {id}: the owner's answer was not taken: {}", why.detail);
    return;
  }

  standing.question = None;
  entry(
    vars,
    id,
    &standing,
    "ruling",
    &words,
    actor,
    json!({ "question": question.to_string() }),
  )
  .await;
  moves::moved(db, id, moves::RULED, "owner", standing.stage, standing.round).await;
  tell_check(db, vars, id, &standing, Heard::Ruling, &Said::Unsaid).await;
}
