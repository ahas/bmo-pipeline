//! How long each stage of a job took and where the time of one far over its target went, as its report carries
//! them (agency's docs/job-review.md, 「The record」).

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use policy::overruns::{OVERRUNS, Source};
use policy::stage_time::STAGE_TIME;
use sea_orm::DatabaseConnection;

use agency_server::overrun_settings::Limits;
use agency_server::queue::settings;

use crate::stage_time::{ACCOUNTS_KEY, Account};

const MINUTE: i64 = 60_000;

// One line: the stage's words, its node's key, the whole of its time, its worked parts and the wait before it.
struct Took<'a> {
  stage: String,
  target: Option<&'a str>,
  total: u64,
  worked: [u64; 4],
  before: u64,
}

/// The section for the job `job` at `now`, `key_of` naming the node a stage number works; none where no time of
/// a stage was counted.
pub async fn told(
  db: &DatabaseConnection,
  job: i64,
  now: i64,
  key_of: impl Fn(i64) -> Option<String>,
) -> Result<Option<String>, String> {
  let kept = settings::get(db, &format!("{ACCOUNTS_KEY}{job}")).await.map_err(|why| why.detail)?;
  let Some(kept) = kept else { return Ok(None) };
  let accounts: BTreeMap<String, Account> =
    serde_json::from_str(&kept).map_err(|why| format!("its stage accounts could not be read: {why}"))?;
  let spans = spans(db, job, now).await?;
  let limits = Limits::in_force(db).await;
  let mut lines = Vec::new();
  let mut ended = None;

  for (stage, (began, last)) in spans {
    let before = ended.map_or(0, |ended: i64| minutes(began - ended));
    let key = key_of(stage).unwrap_or_default();
    let name = format!("{stage}. {key}");
    let (mut work, mut close) = ([0; 4], None);

    ended = Some(last);

    for (at, account) in &accounts {
      let (number, step) = at.split_once(':').unwrap_or((at, ""));

      if number.parse() != Ok(stage) {
        continue;
      }

      match step {
        "close" => close = Some(account.minutes()),
        _ => work.iter_mut().zip(account.minutes()).for_each(|(sum, part)| *sum += part),
      }
    }

    let closed: u64 = close.iter().flatten().sum();

    if work.iter().sum::<u64>() > 0 {
      let total = minutes(last - began).saturating_sub(closed);

      lines.push(line(
        &limits,
        Took {
          stage: name.clone(),
          target: Some(&key),
          total,
          worked: work,
          before,
        },
      ));
    }

    if let Some(worked) = close {
      let stage = fill_marks(&JOB_REVIEW.stage_time_close, &[("stage", &name)]);

      lines.push(line(
        &limits,
        Took {
          stage,
          target: None,
          total: closed,
          worked,
          before: 0,
        },
      ));
    }
  }

  Ok(
    (!lines.is_empty()).then(|| fill_marks(&JOB_REVIEW.stage_times_told, &[("stages", &lines.join("\n"))])),
  )
}

// Each stage the job's sends worked, with when its first began and its last ended.
async fn spans(db: &DatabaseConnection, job: i64, now: i64) -> Result<BTreeMap<i64, (i64, i64)>, String> {
  let read = |why: sea_orm::DbErr| format!("its sends could not be read: {why}");
  let rows = store::all(
    db,
    r#"SELECT "stage", "started_at", "finished_at" FROM "runs" WHERE "work_unit" = $1 AND "stage" IS NOT NULL"#,
    vec![format!("job-{job}").into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut spans: BTreeMap<i64, (i64, i64)> = BTreeMap::new();

  for row in rows {
    let began: i64 = row.try_get("", "started_at").map_err(read)?;
    let ended = row.try_get::<Option<i64>>("", "finished_at").map_err(read)?.unwrap_or(now);
    let span = spans.entry(row.try_get("", "stage").map_err(read)?).or_insert((began, ended));

    *span = (span.0.min(began), span.1.max(ended));
  }

  Ok(spans)
}

fn minutes(ms: i64) -> u64 {
  u64::try_from(ms / MINUTE).unwrap_or_default()
}

fn line(limits: &Limits, took: Took<'_>) -> String {
  let target = took
    .target
    .filter(|key| OVERRUNS.kind(key).is_some_and(|kind| kind.source == Source::Target))
    .and_then(|key| limits.minutes(key, None));
  let [model, checks, queue, other] = took.worked;
  let idle = took.total.saturating_sub(took.worked.iter().sum());
  let parts = [model, checks, queue, other, idle];
  let why = target
    .filter(|target| took.total > target.saturating_mul(STAGE_TIME.far_over))
    .and_then(|_| JOB_REVIEW.stage_time_causes.iter().zip(parts).max_by_key(|(_, part)| *part))
    .map_or_else(String::new, |(cause, _)| fill_marks(&JOB_REVIEW.stage_time_why, &[("cause", cause)]));
  let target = target.map_or_else(String::new, |target| {
    fill_marks(&JOB_REVIEW.stage_time_target, &[("minutes", &target.to_string())])
  });

  fill_marks(
    &JOB_REVIEW.stage_time_one,
    &[
      ("stage", &took.stage),
      ("total", &took.total.to_string()),
      ("target", &target),
      ("model", &model.to_string()),
      ("checks", &checks.to_string()),
      ("queue", &queue.to_string()),
      ("other", &other.to_string()),
      ("idle", &idle.to_string()),
      ("before", &took.before.to_string()),
      ("why", &why),
    ],
  )
}
