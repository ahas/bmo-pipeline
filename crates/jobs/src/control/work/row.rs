use super::assignments::name_repositories;
use agency_server::control::{Call, Refused, bad};
use agency_server::events::Named;
use agency_server::places::Ground;
use agency_server::run_log::lines::Line;
use agency_server::run_log::{AgentKind, RunLog, Target};
use axum::http::StatusCode;
use sea_orm::QueryResult;
use serde_json::{Value, json};
use std::borrow::Cow;
use store::one;

pub(super) fn missing(what: impl std::fmt::Display) -> Refused {
  Refused::new(StatusCode::NOT_FOUND, format!("no {what} stands"))
}

pub(super) async fn body(call: &mut Call) -> Result<Value, Refused> {
  call.body().await
}

pub(super) fn text<'a>(body: &'a Value, field: &str) -> Result<&'a str, Refused> {
  body
    .get(field)
    .and_then(Value::as_str)
    .filter(|value| !value.trim().is_empty())
    .ok_or_else(|| bad(format!("{field} (a string) is required")))
}

pub(super) fn number(body: &Value, field: &str) -> Option<i64> {
  body.get(field).and_then(Value::as_i64)
}

pub(super) fn page(items: Vec<Value>, more: bool) -> Value {
  json!({ "items": items, "more": more })
}

pub(super) fn limit(call: &Call) -> usize {
  call
    .query("limit")
    .and_then(|limit| limit.parse::<usize>().ok())
    .unwrap_or(50)
    .clamp(1, 500)
}

/// Told to the streams: one event of the agency's own, its body the member as its route answers it.
pub fn publish(ground: &Ground, kind: &str, member: Value) {
  if let Some(over) = crate::events::over() {
    return over.publish(kind, member);
  }

  ground.events.publish_named(Named {
    id: 0,
    at: 0,
    name: Cow::Owned(kind.to_owned()),
    body: member,
  });
}

// ---- assignments ----

pub(super) const JOB_COLUMNS: &str = r#""id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "role",
  "session_id", "run_id", "run_name", "room_id", "state", "outcome", "report", "token_count",
  "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "instruction",
  "started_at", "ended_at", "prompt", "prompt_english", "roads", "held_for", "chosen_by", "review_stages",
  "review_parts", "review_stage", "review_round", "review_check", "rejections", "review_question",
  "review_parked", "review_waits", "review_nodes", "item_agent", "item_provider", "item_model", "stage_taken",
  "end_cause", "resumed_from", "ordered_by", "results""#;

/// What a job's sends spent, apart, each kind none where no send reported it; none until a send ends
/// and where its road reported no figures.
fn usage_of(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  let figure = |column: &str| row.try_get::<Option<i64>>("", column);
  let (input, output, read, write) = (
    figure("input_tokens")?,
    figure("output_tokens")?,
    figure("cache_read_tokens")?,
    figure("cache_write_tokens")?,
  );

  Ok(if [input, output, read, write].iter().any(Option::is_some) {
    json!({
      "inputTokens": input,
      "outputTokens": output,
      "cacheReadTokens": read,
      "cacheWriteTokens": write,
    })
  } else {
    Value::Null
  })
}

/// One job as its routes answer it.
pub(super) fn job_value(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  Ok(json!({
    "id": row.try_get::<i64>("", "id")?,
    "itemId": row.try_get::<i64>("", "item_id")?,
    "leaseId": row.try_get::<i64>("", "lease_id")?,
    "holderName": row.try_get::<String>("", "holder_name")?,
    "assignmentId": row.try_get::<i64>("", "assignment_id")?,
    "workerName": row.try_get::<String>("", "worker_name")?,
    "roleName": row.try_get::<String>("", "role")?,
    "agentName": row.try_get::<Option<String>>("", "item_agent")?,
    "sessionId": row.try_get::<Option<String>>("", "session_id")?,
    "runId": row.try_get::<Option<i64>>("", "run_id")?,
    "runName": row.try_get::<Option<String>>("", "run_name")?,
    "roomId": row.try_get::<Option<i64>>("", "room_id")?,
    "state": row.try_get::<String>("", "state")?,
    "outcome": row.try_get::<Option<String>>("", "outcome")?,
    "report": row.try_get::<Option<String>>("", "report")?,
    "tokenCount": row.try_get::<i64>("", "token_count")?,
    "usage": usage_of(row)?,
    "instruction": row
      .try_get::<Option<String>>("", "instruction")?
      .and_then(|text| serde_json::from_str::<Value>(&text).ok()),
    "roads": row
      .try_get::<Option<String>>("", "roads")?
      .and_then(|text| serde_json::from_str::<Value>(&text).ok())
      .unwrap_or_else(|| json!([])),
    "heldFor": row.try_get::<Option<String>>("", "held_for")?,
    "endCause": row.try_get::<Option<String>>("", "end_cause")?,
    "resumedFrom": row.try_get::<Option<i64>>("", "resumed_from")?,
    "chosenBy": row.try_get::<Option<String>>("", "chosen_by")?,
    "orderedBy": row.try_get::<Option<String>>("", "ordered_by")?,
    "results": row
      .try_get::<Option<String>>("", "results")?
      .and_then(|text| serde_json::from_str::<Value>(&text).ok())
      .unwrap_or_else(|| json!([])),
    "review": crate::job_review::value(row)?,
    "startedAt": row.try_get::<i64>("", "started_at")?,
    "endedAt": row.try_get::<Option<i64>>("", "ended_at")?,
  }))
}

pub(crate) async fn job(db: &sea_orm::DatabaseConnection, id: i64) -> Result<(Value, String), Refused> {
  let sql = format!(r#"SELECT {JOB_COLUMNS} FROM "jobs" WHERE "id" = $1"#);
  let row = one(db, &sql, vec![id.into()]).await?;

  match row {
    Some(row) => {
      let mut value = job_value(&row)?;

      name_repositories(db, std::slice::from_mut(&mut value)).await?;
      Ok((value, row.try_get("", "prompt")?))
    }
    None => Err(missing(format!("job {id}"))),
  }
}

/// The role a job runs as: the one its row names, the policy's job role where it names none (docs/repositories.md,
/// 「A job」). A job the store does not hold, or a store that cannot be read, is a fault naming the job.
pub async fn role_of_job(ground: &Ground, id: i64) -> Result<String, String> {
  let row = one(&ground.db, r#"SELECT "role" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| format!("job {id}: its role could not be read: {why}"))?
    .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let role = row
    .try_get::<Option<String>>("", "role")
    .map_err(|why| format!("job {id}: its role could not be read: {why}"))?;

  Ok(
    role
      .filter(|role| !role.is_empty())
      .unwrap_or_else(|| agency_server::agent_roles::job_role().to_owned()),
  )
}

// One line written into a job's log under its run.
pub(crate) async fn noted_line(ground: &Ground, id: i64, text: &str) {
  noted_with(&ground.db, id, text, None).await;
}

// One line written into a job's log under its run, with the facts the line carries beside its words.
pub(crate) async fn noted_with(
  db: &sea_orm::DatabaseConnection,
  id: i64,
  text: &str,
  metadata: Option<bmo_app_record::Json>,
) {
  let Ok((member, _)) = job(db, id).await else {
    return;
  };
  let mut log = RunLog::new(Target {
    agent: member["workerName"].as_str().unwrap_or_default().to_owned(),
    kind: AgentKind::Checkout,
    run: member["runName"].as_str().map_or_else(|| format!("job-{id}"), str::to_owned),
    chat_id: member["roomId"].as_i64(),
    job_id: Some(id),
  });

  log
    .write(
      db,
      Line {
        metadata,
        ..Line::note(text.to_owned())
      },
    )
    .await;
}
