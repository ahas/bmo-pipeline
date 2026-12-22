use super::standing::Standing;
use super::words::{reference, reviews_of};
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use store::one;

// What the supervisor said of the work since the plan, read from the item's record of this job: each sending back and
// correction its orderer wrote, in the order they came, told to the verification with the plan, so a verifier weighs
// the supervisor's newer word over the plan or an earlier word rather than failing work that followed it
// (docs/job-review.md, 「The sends the review asks for」). Agency's own sendings back, the verifier's fails among them,
// are no word of the supervisor's. Nothing where none was said or the deployment names no job service, an error
// where the record cannot be read. Where `after` names the record entry of the stage's last verdict, each word that
// came after it is marked so (docs/job-review.md, 「The sends the review asks for」).
pub(super) async fn orderer_said(
  ground: &Ground,
  id: i64,
  item: i64,
  after: Option<i64>,
) -> Result<String, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(String::new());
  };
  let page = reviews_of(&service, item, id)
    .await
    .map_err(|why| format!("item {item}: what its supervisor said of the work could not be read: {why}"))?;
  let said: Vec<String> = page["items"]
    .as_array()
    .into_iter()
    .flatten()
    .filter(|entry| {
      matches!(entry["kind"].as_str(), Some("rejection" | "correction")) || answers_blocked(entry)
    })
    .filter(|entry| entry["actorName"].as_str().is_some_and(|actor| actor != JOB_REVIEW.actor))
    .filter_map(|entry| {
      let words = entry["body"].as_str().map(str::trim).filter(|body| !body.is_empty())?;

      Some((entry["id"].as_i64(), words))
    })
    .enumerate()
    .map(|(at, (entry, words))| {
      let later = matches!((after, entry), (Some(verdict), Some(entry)) if entry > verdict);
      let one = if later { &JOB_REVIEW.orderer_said_since_one } else { &JOB_REVIEW.orderer_said_one };

      fill_marks(one, &[("index", &(at + 1).to_string()), ("words", words)])
    })
    .collect();

  if said.is_empty() {
    return Ok(String::new());
  }

  Ok(fill_marks(&JOB_REVIEW.orderer_said, &[("words", &said.join("\n\n"))]))
}

// The jobs `id` is resumed from, this job first, walked back to the first that took none up.
pub(super) async fn job_chain(ground: &Ground, id: i64) -> Result<Vec<i64>, String> {
  let mut chain = Vec::new();
  let mut job = id;

  while !chain.contains(&job) {
    chain.push(job);
    let Some(row) =
      one(&ground.db, r#"SELECT "resumed_from" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
        .await
        .map_err(|why| format!("job {job}: the job it is resumed from could not be read: {why}"))?
    else {
      break;
    };
    let Some(from) = row
      .try_get::<Option<i64>>("", "resumed_from")
      .map_err(|why| format!("job {job}: the job it is resumed from could not be read: {why}"))?
    else {
      break;
    };
    job = from;
  }

  Ok(chain)
}

// The item's review record along `chain`, each job's by its own ref, oldest job first, joined into one line.
pub(super) async fn chain_entries(
  service: &JobService,
  item: i64,
  chain: &[i64],
) -> Result<Vec<Value>, String> {
  let mut entries = Vec::new();

  for job in chain.iter().rev() {
    let page = reviews_of(service, item, *job)
      .await
      .map_err(|why| format!("item {item}: what its job's review kept could not be read: {why}"))?;
    entries.extend(page["items"].as_array().into_iter().flatten().cloned());
  }

  Ok(entries)
}

// The sendings back a resumed job's earlier jobs left unmended, told to the stage that goes on from them so it mends
// what was sent back before it says its step is done (docs/job-review.md, 「A stopped job resumed」). Read along the
// chain of jobs this one took up again, oldest first, each by its own ref; the sendings back that stand after the
// last point the work went on to a later stage — a pass, or a report that ran on whole — are the ones still owed, in
// the order they came, told in the words each went out on. Nothing where this job took none up, or none stands
// unmended, or the deployment names no job service; an error where a record cannot be read.
pub(super) async fn unmended_sendings(ground: &Ground, id: i64, item: i64) -> Result<String, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(String::new());
  };
  let chain = job_chain(ground, id).await?;
  // A job that took none up has no earlier job to owe a sending back to.
  if chain.len() < 2 {
    return Ok(String::new());
  }
  let entries = chain_entries(&service, item, &chain).await?;
  // The last point the work went on to a later stage: a pass, or a report that ran on whole. What was sent back
  // after it was never carried out, so it stands owed to the stage that goes on.
  let owed_from = entries
    .iter()
    .rposition(|entry| {
      entry["kind"] == "pass" || (entry["kind"] == "report" && entry["labels"].get("ran_on").is_some())
    })
    .map_or(0, |at| at + 1);
  let said = entries[owed_from..].iter().filter_map(sent_back_words).collect::<Vec<_>>().join("\n\n");

  Ok(match said.is_empty() {
    true => String::new(),
    false => format!("\n\n{said}"),
  })
}

// Whether an entry of the review's record is the supervisor's answer to a blocked job's question.
fn answers_blocked(entry: &Value) -> bool {
  entry["kind"] == "ruling" && entry["labels"].get("blocked").is_some()
}

// One entry of the review's record, in the words it first went out on where it sent the work back; nothing where the
// entry is no sending back: not a rejection, nor a correction that only rewrote the report.
fn sent_back_words(entry: &Value) -> Option<String> {
  let body = entry["body"].as_str().map(str::trim).filter(|body| !body.is_empty())?;
  let labels = &entry["labels"];

  match entry["kind"].as_str()? {
    "correction" if labels.get("corrects").and_then(Value::as_str) != Some("report") => {
      Some(fill_marks(&JOB_REVIEW.correction_ask, &[("words", body)]))
    }
    "rejection" if labels.get("check").is_some() => Some(match labels.get("uncommitted") {
      Some(_) => fill_marks(&JOB_REVIEW.uncommitted_ask, &[("found", body)]),
      None => fill_marks(&JOB_REVIEW.rejection_ask, &[("words", body)]),
    }),
    // The verifier's sending back, whose body is already the whole instruction the work was handed on.
    "rejection" => Some(body.to_owned()),
    "ruling" if answers_blocked(entry) => {
      Some(fill_marks(&JOB_REVIEW.blocked_answered, &[("words", body)]))
    }
    _ => None,
  }
}

pub(super) fn step_of(standing: &Standing, stage: i64) -> &str {
  usize::try_from(stage - 1)
    .ok()
    .and_then(|at| standing.stages.get(at))
    .map_or("", String::as_str)
}

pub(super) fn plan_of(stages: &[String]) -> String {
  stages
    .iter()
    .enumerate()
    .map(|(at, step)| format!("{}. {step}", at + 1))
    .collect::<Vec<_>>()
    .join("\n")
}

// The job service a review writes to, where the deployment names one.
pub(super) fn service_of(vars: &BTreeMap<String, String>) -> Option<JobService> {
  JobService::of(vars)
}

// One entry of the item's review, written as the move is made; one that could not be written is said and
// stops nothing.
pub(super) async fn entry(
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  kind: &str,
  body: &str,
  actor: &str,
  labels: Value,
) {
  entry_at(vars, id, standing, standing.stage, kind, body, actor, labels).await;
}

/// One entry of the item's review written under one stage rather than the stage the review stands in: the step a
/// rejection names, which need not be the step under way.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn entry_at(
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  stage: Option<i64>,
  kind: &str,
  body: &str,
  actor: &str,
  labels: Value,
) {
  let Some(service) = service_of(vars) else {
    return;
  };
  let body = json!({
    "kind": kind,
    "body": if body.trim().is_empty() { "-" } else { body },
    "actorName": actor,
    "ref": reference(id),
    "stage": stage,
    "round": standing.round.max(1),
    "labels": labels,
  });

  if let Err(why) = service
    .call(reqwest::Method::POST, &format!("/items/{}/reviews", standing.item), Some(&body))
    .await
  {
    eprintln!("job {id}: its review's {kind} was not written onto item #{}: {why}", standing.item);
  }
}

// The entry that says the investigation divided the work, written once the move off the investigation's stage
// stands on the job's row (docs/job-review.md, 「The record」). Fewer than two parts is no division and writes none.
pub(super) async fn parts_entry(vars: &BTreeMap<String, String>, id: i64, standing: &Standing, left: i64) {
  if left != 1 || standing.parts.len() < 2 {
    return;
  }

  let parts = standing
    .parts
    .iter()
    .map(|part| fill_marks(&JOB_REVIEW.parts_planned_line, &[("part", part)]))
    .collect::<Vec<_>>()
    .join("\n");
  let count = standing.parts.len().to_string();
  let body = fill_marks(&JOB_REVIEW.parts_planned, &[("count", &count), ("parts", &parts)]);

  entry_at(vars, id, standing, Some(1), "plan", &body, &JOB_REVIEW.actor, json!({})).await;
}
