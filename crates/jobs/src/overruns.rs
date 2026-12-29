//! The overruns of a job or a deployment unit (docs/agent-control.md, 「A job or a deployment past its target time
//! is warned of」): the readings open and grow one open row a subject, and this module's own pass warns its
//! supervisors of it, again until somebody closes it. Nothing is stopped for one.

mod facts;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use policy::fill_marks;
use policy::overruns::OVERRUNS;
use sea_orm::{DatabaseConnection, QueryResult, TransactionTrait, Value as Column};
use serde::{Deserialize, Serialize};

use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::overrun_settings::{self, Limits};
use agency_server::places::Ground;
use agency_server::queue::orderer::{JobService, Orderer};
use agency_server::queue::settings;

use crate::item_states::DROPPED;
use crate::job_notices::Order;
use crate::stage_time::{Line, Testbed};
use crate::watches::deploy_failures::{Heard, keyed_by_orderer};

/// The event and the kind's first word of the warning.
pub const OVERRUN_EVENT: &str = "job-overrun";

/// What a settings row of an open overrun's last reading is named by, before the overrun's number.
const SEEN_KEY: &str = "overrun_seen:";

/// Who closed a row the switch closed; such a closing delays no reopening.
const SWITCHED_OFF: &str = "switch-off";

/// What runs past a target time.
#[derive(Clone, Copy, Debug)]
pub enum Subject<'a> {
  Job { job: i64, item: i64 },
  Unit(&'a str),
}

impl Subject<'_> {
  fn column(&self) -> (&'static str, Column) {
    match *self {
      Self::Job { job, .. } => (r#""job_id""#, job.into()),
      Self::Unit(unit) => (r#""unit""#, unit.into()),
    }
  }
}

/// One kind past its limit, as the row lists it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Over {
  pub kind: String,
  pub limit_minutes: u64,
  pub taken_minutes: u64,
}

/// A command or a step under way, with the minutes it has run and waited for its turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
  pub command: String,
  pub ran: i64,
  pub waited: i64,
}

/// What the last reading saw of a subject, kept so a warning told after it ended still says it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
  /// The items the subject works on or carries.
  pub items: Vec<i64>,
  /// When the stage or the deployment began, from which its test runs and failures are read.
  pub since: i64,
  pub checkouts: Vec<PathBuf>,
  pub running: Vec<Command>,
  /// Where the time went, a line each.
  pub spent: Vec<String>,
  /// The failures the reading itself counted.
  pub failures: Vec<String>,
}

/// What a reading found of a subject.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Found {
  /// The open row, where one stands.
  pub row: Option<i64>,
  /// The kinds past their limit with no open row yet, which `open` writes.
  pub over: Vec<Over>,
}

fn read_fault(why: sea_orm::DbErr) -> String {
  format!("an overrun could not be read: {why}")
}

fn kinds_of(row: &QueryResult) -> Result<Vec<Over>, String> {
  let kinds: String = row.try_get("", "kinds").map_err(read_fault)?;

  serde_json::from_str(&kinds).map_err(|why| format!("an overrun's kinds could not be read: {why}"))
}

fn written(kinds: &[Over]) -> Result<String, String> {
  serde_json::to_string(kinds).map_err(|why| why.to_string())
}

// The kinds of `subject` closed so lately that they do not reopen: each until its limit has passed again.
async fn closed_lately(
  db: &DatabaseConnection,
  subject: Subject<'_>,
  now: i64,
) -> Result<BTreeSet<String>, String> {
  let (column, value) = subject.column();
  let rows = store::all(
    db,
    &format!(
      r#"SELECT "kinds", "closed_at" FROM "job_overruns"
          WHERE {column} = $1 AND "closed_at" IS NOT NULL AND "closed_by" IS DISTINCT FROM $2"#
    ),
    vec![value, SWITCHED_OFF.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut lately = BTreeSet::new();

  for row in rows {
    let closed: i64 = row.try_get("", "closed_at").map_err(read_fault)?;

    for over in kinds_of(&row)? {
      let limit = i64::try_from(over.limit_minutes).unwrap_or(i64::MAX).saturating_mul(60_000);

      if now - closed < limit {
        lately.insert(over.kind);
      }
    }
  }

  Ok(lately)
}

/// One reading of `subject` on `repository`: each of `taken`, a kind and the milliseconds it has taken, held
/// against its limit. An open row takes the times and the kinds newly past theirs, one that gained a kind being
/// due to be told at once, and `seen`; a kind `held_back` is not added. With no open row, the kinds past their
/// limits are answered for `open`.
pub async fn read(
  db: &DatabaseConnection,
  subject: Subject<'_>,
  repository: Option<&str>,
  taken: &[(&str, i64)],
  held_back: impl Fn(&str) -> bool,
  seen: &Seen,
  now: i64,
) -> Result<Found, String> {
  let (column, value) = subject.column();
  let open = store::one(
    db,
    &format!(r#"SELECT "id", "kinds" FROM "job_overruns" WHERE {column} = $1 AND "closed_at" IS NULL"#),
    vec![value],
  )
  .await
  .map_err(|why| why.detail)?;
  let limits = Limits::in_force(db).await;
  let lately = closed_lately(db, subject, now).await?;
  let mut kinds = open.as_ref().map(kinds_of).transpose()?.unwrap_or_default();
  let mut over = Vec::new();

  for (kind, ms) in taken {
    let Some(limit) = limits.minutes(kind, repository) else { continue };
    let minutes = u64::try_from(ms / 60_000).unwrap_or_default();

    if let Some(held) = kinds.iter_mut().find(|held| held.kind == *kind) {
      held.taken_minutes = held.taken_minutes.max(minutes);
      continue;
    }

    let passed = u64::try_from(*ms).unwrap_or_default() > limit.saturating_mul(60_000);

    if !passed || held_back(kind) || lately.contains(*kind) {
      continue;
    }

    let found = Over {
      kind: (*kind).to_owned(),
      limit_minutes: limit,
      taken_minutes: minutes,
    };

    match over.iter_mut().find(|over: &&mut Over| over.kind == found.kind) {
      Some(over) => over.taken_minutes = over.taken_minutes.max(minutes),
      None => over.push(found),
    }
  }

  let Some(row) = open else { return Ok(Found { row: None, over }) };
  let id: i64 = row.try_get("", "id").map_err(read_fault)?;

  let grew = !over.is_empty();

  kinds.append(&mut over);
  store::run(
    db,
    r#"UPDATE "job_overruns" SET "kinds" = $2, "told_at" = CASE WHEN $3 THEN 0 ELSE "told_at" END
        WHERE "id" = $1 AND "closed_at" IS NULL"#,
    vec![id.into(), written(&kinds)?.into(), grew.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  keep(db, id, seen).await?;

  Ok(Found {
    row: Some(id),
    over,
  })
}

async fn keep(db: &DatabaseConnection, id: i64, seen: &Seen) -> Result<(), String> {
  let seen = serde_json::to_string(seen).map_err(|why| why.to_string())?;

  settings::set(db, &format!("{SEEN_KEY}{id}"), &seen).await.map_err(|why| why.detail)
}

/// A row opened for `subject`, to be warned of to each of `heard`; none where one opened meanwhile.
pub async fn open(
  db: &DatabaseConnection,
  subject: Subject<'_>,
  repository: Option<&str>,
  over: &[Over],
  heard: &[Heard],
  seen: &Seen,
  now: i64,
) -> Result<(), String> {
  let (job, item, unit) = match subject {
    Subject::Job { job, item } => (Some(job), Some(item), None),
    Subject::Unit(unit) => (None, None, Some(unit)),
  };
  let transaction = db.begin().await.map_err(read_fault)?;
  let row = store::one(
    &transaction,
    r#"INSERT INTO "job_overruns" ("job_id", "item_id", "unit", "repository", "kinds", "opened_at", "told_at")
       VALUES ($1, $2, $3, $4, $5, $6, 0) ON CONFLICT DO NOTHING RETURNING "id""#,
    vec![
      job.into(),
      item.into(),
      unit.into(),
      repository.into(),
      written(over)?.into(),
      now.into(),
    ],
  )
  .await
  .map_err(|why| why.detail)?;
  let Some(row) = row else { return Ok(()) };
  let id: i64 = row.try_get("", "id").map_err(read_fault)?;

  for (room, supervisor) in heard {
    store::run(
      &transaction,
      r#"INSERT INTO "job_overrun_recipients" ("overrun_id", "supervisor", "room_id") VALUES ($1, $2, $3)"#,
      vec![id.into(), supervisor.clone().unwrap_or_default().into(), (*room).into()],
    )
    .await
    .map_err(|why| why.detail)?;
  }

  transaction.commit().await.map_err(read_fault)?;
  keep(db, id, seen).await
}

/// A deployment unit seen ended: its open overrun says nothing runs any more.
pub async fn ended(db: &DatabaseConnection, unit: &str) -> Result<(), String> {
  let row = store::one(
    db,
    r#"SELECT "id" FROM "job_overruns" WHERE "unit" = $1 AND "closed_at" IS NULL"#,
    vec![unit.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let Some(row) = row else { return Ok(()) };
  let id: i64 = row.try_get("", "id").map_err(read_fault)?;
  let mut seen = seen_of(db, id).await?;

  seen.running.clear();
  keep(db, id, &seen).await
}

async fn seen_of(db: &DatabaseConnection, id: i64) -> Result<Seen, String> {
  let kept = settings::get(db, &format!("{SEEN_KEY}{id}")).await.map_err(|why| why.detail)?;

  Ok(kept.and_then(|kept| serde_json::from_str(&kept).ok()).unwrap_or_default())
}

// The keys a row's notices stand under, one a recipient where there are several.
pub(crate) async fn let_go(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
) -> Result<(), String> {
  let key = format!("{OVERRUN_EVENT}:{id}");
  let several = outbox::owed(db, &format!("{key}@")).await?;

  for rest in several.keys() {
    outbox::let_go(db, vars, &format!("{key}@{rest}")).await?;
  }

  outbox::let_go(db, vars, &key).await
}

// Every row the option's switch closes as it goes off, its notices let go.
async fn close_all(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  now: i64,
) -> Result<(), String> {
  let rows = store::all(
    db,
    r#"UPDATE "job_overruns" SET "closed_at" = $1, "closed_by" = $2 WHERE "closed_at" IS NULL RETURNING "id""#,
    vec![now.into(), SWITCHED_OFF.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  for row in rows {
    let_go(db, vars, row.try_get("", "id").map_err(read_fault)?).await?;
  }

  Ok(())
}

// What the last readings saw of rows now closed is forgotten.
async fn forget_closed(db: &DatabaseConnection) -> Result<(), String> {
  let kept = settings::numbered(db, SEEN_KEY).await.map_err(|why| why.detail)?;

  if kept.is_empty() {
    return Ok(());
  }

  let open: BTreeSet<i64> =
    store::all(db, r#"SELECT "id" FROM "job_overruns" WHERE "closed_at" IS NULL"#, vec![])
      .await
      .map_err(|why| why.detail)?
      .iter()
      .filter_map(|row| row.try_get("", "id").ok())
      .collect();

  for id in kept.into_iter().filter(|id| !open.contains(id)) {
    settings::forget(db, &format!("{SEEN_KEY}{id}")).await.map_err(|why| why.detail)?;
  }

  Ok(())
}

pub(crate) async fn recipients(db: &DatabaseConnection, id: i64) -> Result<Vec<Heard>, String> {
  let rows = store::all(
    db,
    r#"SELECT "supervisor", "room_id" FROM "job_overrun_recipients" WHERE "overrun_id" = $1
        ORDER BY "supervisor""#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  rows
    .iter()
    .map(|row| {
      let supervisor: String = row.try_get("", "supervisor").map_err(read_fault)?;

      Ok((
        row.try_get("", "room_id").map_err(read_fault)?,
        Some(supervisor).filter(|named| !named.is_empty()),
      ))
    })
    .collect()
}

// The warning of one open row owed to each of its recipients, the row marked told once all are.
async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  line: &impl Line,
  row: &QueryResult,
  now: i64,
) -> Result<(), String> {
  let id: i64 = row.try_get("", "id").map_err(read_fault)?;
  let seen = seen_of(db, id).await?;
  let heard = recipients(db, id).await?;
  let warning = facts::warning(db, vars, line, row, &kinds_of(row)?, &seen, now).await?;
  let events = match seen.items.is_empty() {
    true => vec![OVERRUN_EVENT.to_owned()],
    false => seen.items.iter().map(|item| format!("{OVERRUN_EVENT}:#{item}")).collect(),
  };
  let several = heard.len() > 1;

  // Reading the facts takes the testbed's time, in which the row may have been closed.
  let open = store::one(
    db,
    r#"SELECT "id" FROM "job_overruns" WHERE "id" = $1 AND "closed_at" IS NULL"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  if open.is_none() {
    return Ok(());
  }

  for to in &heard {
    let orderer = Orderer {
      room: to.0,
      requester: None,
      ordered_by: to.1.clone(),
      scope_room: false,
    };
    let body = Order {
      room: orderer.room,
      order: warning.order.clone(),
      agent: orderer.ordered_by.as_deref(),
      kind: format!("{OVERRUN_EVENT}:{id}"),
      summary: fill_marks(&OVERRUNS.words.summary, &[("subject", &warning.subject)]),
      events: events.clone(),
      run: None,
    }
    .body();

    outbox::owe(db, vars, keyed_by_orderer(Notice::instruction(body, Keep::Once), several, to)).await?;
  }

  store::run(
    db,
    r#"UPDATE "job_overruns" SET "told_at" = $2 WHERE "id" = $1"#,
    vec![id.into(), now.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  println!("overrun {id}: {} owed to its supervisors", warning.subject);

  Ok(())
}

/// One row as its closing reads it.
pub(crate) struct Row {
  pub repository: Option<String>,
  pub kinds: Vec<Over>,
  pub closed: bool,
}

/// The row numbered `id`, none where the store holds none.
pub(crate) async fn row(db: &DatabaseConnection, id: i64) -> Result<Option<Row>, String> {
  let row = store::one(
    db,
    r#"SELECT "repository", "kinds", "closed_at" FROM "job_overruns" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.detail)?;

  row
    .map(|row| {
      Ok(Row {
        repository: row.try_get("", "repository").map_err(read_fault)?,
        kinds: kinds_of(&row)?,
        closed: row.try_get::<Option<i64>>("", "closed_at").map_err(read_fault)?.is_some(),
      })
    })
    .transpose()
}

/// The items filed to mend one of `kinds` on `repository` that `service` holds unfinished.
pub(crate) async fn open_fixes(
  db: &DatabaseConnection,
  service: &JobService,
  repository: Option<&str>,
  kinds: &[Over],
) -> Result<BTreeSet<i64>, String> {
  let rows = store::all(
    db,
    r#"SELECT "fix_item", "kinds" FROM "job_overruns"
        WHERE "fix_item" IS NOT NULL AND "repository" IS NOT DISTINCT FROM $1"#,
    vec![repository.into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut filed = BTreeSet::new();

  for row in rows {
    if kinds_of(&row)?.iter().any(|held| kinds.iter().any(|over| over.kind == held.kind)) {
      filed.insert(row.try_get::<i64>("", "fix_item").map_err(read_fault)?);
    }
  }

  let mut open = BTreeSet::new();

  for item in filed {
    if service.item(item).await?.is_some_and(|held| !finished(&held)) {
      open.insert(item);
    }
  }

  Ok(open)
}

pub(crate) fn finished(item: &serde_json::Value) -> bool {
  matches!(item["state"].as_str(), Some("done" | DROPPED))
}

/// What closes a row: who, what was found, why the time went, what was done, on what evidence, and the item filed
/// to mend it.
pub(crate) struct Finding<'a> {
  pub by: &'a str,
  pub found: &'a str,
  pub cause: &'a str,
  pub done: &'a str,
  pub evidence: &'a str,
  pub fix_item: Option<i64>,
}

/// The row numbered `id` closed on `finding` at `now`, its warnings not yet taken let go; false where somebody
/// closed it first.
pub(crate) async fn close(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  finding: Finding<'_>,
  now: i64,
) -> Result<bool, String> {
  let closed = store::one(
    db,
    r#"UPDATE "job_overruns" SET "closed_at" = $2, "closed_by" = $3, "found" = $4, "cause" = $5, "done" = $6,
              "evidence" = $7, "fix_item" = $8
        WHERE "id" = $1 AND "closed_at" IS NULL RETURNING "id""#,
    vec![
      id.into(),
      now.into(),
      finding.by.into(),
      finding.found.into(),
      finding.cause.into(),
      finding.done.into(),
      finding.evidence.into(),
      finding.fix_item.into(),
    ],
  )
  .await
  .map_err(|why| why.detail)?
  .is_some();

  if closed && let Err(why) = let_go(db, vars, id).await {
    eprintln!("overrun {id}: closed, but its warning was not let go: {why}");
  }

  Ok(closed)
}

/// One pass at `now`: with the switch off, every open row closed and its notices let go; else every open row not
/// told yet, or not told for the policy's minutes, warned of with what stands now.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  line: &impl Line,
  now: i64,
) -> Result<(), String> {
  if !overrun_settings::watch(db).await {
    close_all(db, vars, now).await?;

    return forget_closed(db).await;
  }

  forget_closed(db).await?;

  if outbox::Receiver::of(vars).is_none() {
    return Ok(());
  }

  let retell = i64::try_from(OVERRUNS.retell_minutes).unwrap_or(i64::MAX).saturating_mul(60_000);
  let due = store::all(
    db,
    r#"SELECT "id", "job_id", "item_id", "unit", "repository", "kinds" FROM "job_overruns"
        WHERE "closed_at" IS NULL AND ("told_at" = 0 OR "told_at" <= $1) ORDER BY "id""#,
    vec![now.saturating_sub(retell).into()],
  )
  .await
  .map_err(|why| why.detail)?;

  for row in &due {
    if let Err(why) = tell(db, vars, line, row, now).await {
      eprintln!("overruns: a warning was not owed, so it is told again: {why}");
    }
  }

  Ok(())
}

/// The clock's pass. A test's ground reads nothing.
pub async fn warn(ground: &Ground) -> Result<(), String> {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return Ok(());
  }

  pass(&ground.db, ground.vars(), &Testbed, agency_server::now_ms()).await
}
