//! What a warning of an overrun says: the times past their limits, what runs now, where the time went, the tests
//! that ran long, what failed and came back, what stands ahead in the testbed's line, the fixes already filed and
//! the records to read.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use policy::fill_marks;
use policy::overruns::OVERRUNS;
use sea_orm::{DatabaseConnection, QueryResult};
use serde_json::Value;

use agency_server::outbox::one_line;
use agency_server::queue::orderer::JobService;

use super::{Command, Over, Seen};
use crate::job_checks;
use crate::stage_time::Line;

/// A warning's one line and what it is about.
pub struct Warning {
  pub subject: String,
  pub order: String,
}

// A command line as a notice names it.
fn named(command: &str) -> String {
  command
    .split_whitespace()
    .collect::<Vec<_>>()
    .join(" ")
    .chars()
    .take(OVERRUNS.bounds.command_chars)
    .collect()
}

// A list's entries, at most `most`, or the word for none.
fn listed(mut entries: Vec<String>, most: usize) -> String {
  entries.truncate(most);

  match entries.is_empty() {
    true => OVERRUNS.words.none.clone(),
    false => entries.join(&OVERRUNS.words.between),
  }
}

fn text(value: &Value) -> &str {
  value.as_str().unwrap_or_default()
}

fn command(command: &Command) -> String {
  fill_marks(
    &OVERRUNS.words.command,
    &[
      ("command", &named(&command.command)),
      ("ran", &command.ran.to_string()),
      ("waited", &command.waited.to_string()),
    ],
  )
}

// The long tests of `runs`, the longest first.
fn tests<'a>(runs: impl IntoIterator<Item = &'a Value>) -> String {
  let mut tests: Vec<(i64, &str)> = runs
    .into_iter()
    .filter_map(|run| run["longTests"].as_array())
    .flatten()
    .map(|test| (test["seconds"].as_i64().unwrap_or_default(), text(&test["name"])))
    .collect();

  tests.sort_by_key(|(seconds, name)| (Reverse(*seconds), *name));
  tests.dedup_by_key(|(_, name)| *name);

  let said = tests
    .into_iter()
    .map(|(seconds, name)| {
      fill_marks(&OVERRUNS.words.test, &[("test", &named(name)), ("seconds", &seconds.to_string())])
    })
    .collect();

  listed(said, OVERRUNS.most_tests)
}

// The checks that keep failing: the job's unchanged streaks, its failed runs since the stage began and the times
// its review sent it back.
async fn returned(
  db: &DatabaseConnection,
  job: i64,
  runs: &[Value],
  round: i64,
  rejections: i64,
) -> Vec<String> {
  let mut failed: BTreeMap<String, u64> = BTreeMap::new();

  for run in runs.iter().filter(|run| run["state"] == "failed") {
    *failed.entry(named(text(&run["command"]))).or_default() += 1;
  }

  for (command, runs) in job_checks::failing(db, job).await {
    let held = failed.entry(named(&command)).or_default();

    *held = (*held).max(runs);
  }

  let mut failed: Vec<(String, u64)> = failed.into_iter().collect();

  failed.sort_by_key(|(_, runs)| Reverse(*runs));
  failed.truncate(OVERRUNS.most_commands);

  let mut said: Vec<String> = failed
    .into_iter()
    .map(|(command, runs)| {
      fill_marks(&OVERRUNS.words.failure, &[("command", &command), ("runs", &runs.to_string())])
    })
    .collect();

  if round > 1 || rejections > 0 {
    said.push(fill_marks(
      &OVERRUNS.words.returned,
      &[("round", &round.to_string()), ("rejections", &rejections.to_string())],
    ));
  }

  said
}

// The entries of one line of the testbed that stand before the subject's waiting one: its holders, then the
// waiters before it. None where the subject waits in it for nothing.
fn before<'a>(holders: &[&'a Value], waiting: &'a [Value], own: impl Fn(&Value) -> bool) -> Vec<&'a Value> {
  let Some(at) = waiting.iter().position(|entry| entry["heldAt"].is_null() && own(entry)) else {
    return Vec::new();
  };

  holders.iter().copied().chain(&waiting[..at]).filter(|entry| !own(entry)).collect()
}

// The runs ahead of the subject in the lanes and the close line of its checkouts, each with its record and its
// long tests.
async fn ahead(line: &impl Line, seen: &Seen, now: i64) -> Vec<String> {
  let own = |entry: &Value| {
    let at = Path::new(text(&entry["checkout"]));

    seen.checkouts.iter().any(|checkout| at.starts_with(checkout))
  };
  let mut entries: Vec<Value> = Vec::new();
  let mut pids = BTreeSet::new();

  for checkout in &seen.checkouts {
    let Some(status) = line.status(checkout).await else { continue };
    let empty = Vec::new();
    let lanes = status["queues"]["items"].as_array().unwrap_or(&empty);
    let mut found: Vec<&Value> = Vec::new();

    for lane in lanes {
      let holders: Vec<&Value> = lane["holders"].as_array().unwrap_or(&empty).iter().collect();

      found.extend(before(&holders, lane["waiting"].as_array().unwrap_or(&empty), own));
    }

    let close = &status["closeLine"];
    let holder: Vec<&Value> =
      Some(&close["holder"]).filter(|holder| !holder.is_null()).into_iter().collect();

    found.extend(before(&holder, close["waiting"].as_array().unwrap_or(&empty), own));
    entries.extend(found.into_iter().filter(|entry| pids.insert(entry["pid"].as_i64())).cloned());
  }

  entries.truncate(OVERRUNS.most_commands);

  let mut said = Vec::new();

  for entry in entries {
    let checkout = text(&entry["checkout"]);
    let mut runs = line.runs(Some(Path::new(checkout)), None, now).await.unwrap_or_default();

    runs.retain(|run| run["state"] == "running");

    let since = entry["heldAt"].as_i64().or_else(|| entry["askedAt"].as_i64()).unwrap_or(now);
    let log = runs.iter().map(|run| text(&run["logPath"])).find(|log| !log.is_empty());

    said.push(fill_marks(
      &OVERRUNS.words.ahead,
      &[
        ("command", &named(text(&entry["command"]))),
        ("checkout", checkout),
        ("minutes", &((now - since).max(0) / 60_000).to_string()),
        ("log", log.unwrap_or(&OVERRUNS.words.none)),
        ("tests", &tests(&runs)),
      ],
    ));
  }

  said
}

// The open items filed to mend one of `kinds` on `repository`.
async fn filed(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  repository: Option<&str>,
  kinds: &[Over],
) -> Result<Vec<String>, String> {
  let Some(service) = JobService::of(vars) else { return Ok(Vec::new()) };
  let rows = store::all(
    db,
    r#"SELECT "fix_item", "kinds" FROM "job_overruns"
        WHERE "fix_item" IS NOT NULL AND "repository" IS NOT DISTINCT FROM $1 ORDER BY "id" DESC"#,
    vec![repository.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut items = BTreeSet::new();

  for row in rows {
    if super::kinds_of(&row)?
      .iter()
      .any(|held| kinds.iter().any(|over| over.kind == held.kind))
    {
      items.insert(row.try_get::<i64>("", "fix_item").map_err(super::read_fault)?);
    }
  }

  let mut said = Vec::new();

  for item in items {
    if service.item(item).await?.is_some_and(|held| held["state"] != "done") {
      said.push(fill_marks(&OVERRUNS.words.filed, &[("item", &item.to_string())]));
    }
  }

  Ok(said)
}

// The logs of the runs still going and of those that failed, the newest first.
fn logs(runs: &[Value]) -> Vec<String> {
  let mut logs: Vec<String> = Vec::new();

  for run in runs.iter().filter(|run| run["state"] == "running" || run["state"] == "failed") {
    let log = text(&run["logPath"]);

    if !log.is_empty() && !logs.iter().any(|held| held == log) {
      logs.push(log.to_owned());
    }
  }

  logs
}

/// The warning of the open `row` whose kinds are `kinds`, from what its last reading `seen` and what stands now.
pub async fn warning(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  line: &impl Line,
  row: &QueryResult,
  kinds: &[Over],
  seen: &Seen,
  now: i64,
) -> Result<Warning, String> {
  let read = super::read_fault;
  let id: i64 = row.try_get("", "id").map_err(read)?;
  let repository: Option<String> = row.try_get("", "repository").map_err(read)?;
  let words = &OVERRUNS.words;
  let mut running = seen.running.clone();
  let mut runs = Vec::new();
  let mut records = Vec::new();
  let (subject, failures) = match row.try_get::<Option<i64>>("", "job_id").map_err(read)? {
    Some(job) => {
      let item: i64 = row.try_get::<Option<i64>>("", "item_id").map_err(read)?.unwrap_or_default();
      let held = store::one(
        db,
        r#"SELECT "state", "review_round", "rejections" FROM "jobs" WHERE "id" = $1"#,
        vec![job.into()],
      )
      .await
      .map_err(|why| why.detail)?;
      let number = |column: &str| {
        held.as_ref().and_then(|held| held.try_get::<i64>("", column).ok()).unwrap_or_default()
      };
      let state = held.as_ref().and_then(|held| held.try_get::<String>("", "state").ok());

      if !matches!(state.as_deref(), Some("starting" | "running" | "reviewing")) {
        running.clear();
      }

      for checkout in &seen.checkouts {
        runs.extend(line.runs(Some(checkout), None, seen.since).await.unwrap_or_default());
      }

      let failures = returned(db, job, &runs, number("review_round"), number("rejections")).await;

      (
        fill_marks(&words.job, &[("job", &job.to_string()), ("item", &item.to_string())]),
        failures,
      )
    }
    None => {
      let unit: String = row.try_get::<Option<String>>("", "unit").map_err(read)?.unwrap_or_default();

      runs = line.runs(None, Some(&unit), seen.since).await.unwrap_or_default();
      records.push(fill_marks(&words.journal, &[("unit", &unit)]));

      let repository = repository.as_deref().unwrap_or_default();

      (fill_marks(&words.unit, &[("unit", &unit), ("repository", repository)]), Vec::new())
    }
  };
  let failures: Vec<String> = seen.failures.iter().cloned().chain(failures).collect();
  let over = kinds
    .iter()
    .map(|over| {
      fill_marks(
        &words.over,
        &[
          ("kind", &over.kind),
          ("minutes", &over.taken_minutes.to_string()),
          ("limit", &over.limit_minutes.to_string()),
        ],
      )
    })
    .collect::<Vec<_>>();
  let filed = filed(db, vars, repository.as_deref(), kinds).await?;
  let logs = logs(&runs).into_iter().take(OVERRUNS.most_commands);

  records.extend(logs);

  let order = fill_marks(
    &words.notice,
    &[
      ("overrun", &id.to_string()),
      ("subject", &subject),
      ("over", &over.join(&words.between)),
      ("running", &listed(running.iter().map(command).collect(), OVERRUNS.most_commands)),
      ("spent", &listed(seen.spent.clone(), usize::MAX)),
      ("tests", &tests(&runs)),
      ("failures", &listed(failures, usize::MAX)),
      ("ahead", &listed(ahead(line, seen, now).await, OVERRUNS.most_commands)),
      ("filed", &listed(filed, OVERRUNS.most_commands)),
      ("records", &listed(records, usize::MAX)),
    ],
  );

  Ok(Warning {
    subject,
    order: one_line(order),
  })
}
