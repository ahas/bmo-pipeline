use super::said::Said;
use super::standing::{Standing, standing};
use crate::control::work::job;
use agency_server::job_facts::kept;
use agency_server::notice_settings::orderer_examines;
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice, Receiver};
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use sea_orm::{ConnectionTrait, DatabaseConnection};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use store::{one, run};

// The orderer of the job's item, as every notice of the job finds it.
async fn orderer_of(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
) -> Option<(Value, agency_server::queue::orderer::Orderer)> {
  let (member, _) = job(db, id).await.ok()?;
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;

  Some((member, orderer))
}

/// The prefix of the key a job's check is owed under, its item's number after it.
pub const CHECK_OWED: &str = "job-review:";

// A job whose check is owed to its orderer.
pub(super) const CHECK_DUE: &str = r#""state" = 'reviewing' AND "review_check" IS NOT NULL AND "review_step" IS NULL
  AND "review_question" IS NULL"#;

// The jobs a check was told of whose notice the outbox does not hold.
pub(super) fn told_unowed() -> String {
  format!(
    r#"SELECT "id", "review_told" FROM "jobs" WHERE {CHECK_DUE} AND "review_told" IS NOT NULL
         AND NOT EXISTS (SELECT 1 FROM "notices" WHERE "route" <> 'withdrawal'
           AND "key" = '{CHECK_OWED}' || "jobs"."item_id"::text)
       ORDER BY "id""#
  )
}

/// What the words a check is told with are: the report, the worker's answer to the orderer's question, or the
/// owner's word (docs/job-review.md, 「The checks」).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Heard {
  Report,
  Answer,
  Ruling,
}

impl Heard {
  // What the review line says of the words under review where they are not the report.
  fn note(self) -> &'static str {
    match self {
      Self::Report => "",
      Self::Answer => &JOB_REVIEW.review_note_answer,
      Self::Ruling => &JOB_REVIEW.review_note_ruling,
    }
  }
}

/// What a due check is told of, kept on the job as the check comes due, so the sender owes the check where a stop
/// cut its row off (docs/job-review.md, 「The checks」).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Told {
  pub(super) heard: Heard,
  /// When the check came due, in epoch milliseconds.
  at: i64,
  /// What the send that brought the words made of the word that its work is done: unsaid for the owner's word.
  #[serde(default)]
  pub(super) said: Said,
  /// How the job's checkouts stood as a send came back without the word that its work is done.
  #[serde(default)]
  stood: Option<BTreeMap<String, String>>,
  /// Whether this report came back after an answer without the word, with every checkout standing as it did then.
  #[serde(default)]
  pub(super) still: bool,
}

impl Told {
  pub(super) fn now(heard: Heard, said: Said) -> String {
    Self::new(heard, said).written()
  }

  // What a send's words are told with: `stood` is how the checkouts stand now, `before` the row's earlier telling.
  pub(super) fn after(
    before: Option<&str>,
    heard: Heard,
    said: Said,
    stood: Option<BTreeMap<String, String>>,
  ) -> String {
    let before = before.and_then(|told| serde_json::from_str::<Self>(told).ok());
    let still = heard == Heard::Report
      && said.left_undone()
      && stood.is_some()
      && before
        .is_some_and(|told| told.heard == Heard::Answer && told.said.left_undone() && told.stood == stood);

    Self {
      stood,
      still,
      ..Self::new(heard, said)
    }
    .written()
  }

  fn new(heard: Heard, said: Said) -> Self {
    Self {
      heard,
      at: agency_server::now_ms(),
      said,
      stood: None,
      still: false,
    }
  }

  fn written(&self) -> String {
    serde_json::to_string(self).unwrap_or_default()
  }
}

// The checks owed once the change is live that the words running stages on named: each stage's latest whole word
// stands, told in the order the stages ran, and a check two stages named is told once.
pub(crate) fn kept_checks(kept: &BTreeMap<i64, Vec<String>>) -> Vec<String> {
  let mut all: Vec<String> = Vec::new();

  for checks in kept.values() {
    for check in checks {
      if !all.contains(check) {
        all.push(check.clone());
      }
    }
  }

  all
}

// The checks owed once the change is live that came with the words the row's check is told with, where those
// words came with the word that the work is done.
pub(super) fn told_done(standing: &Standing) -> Option<Vec<String>> {
  match serde_json::from_str::<Told>(standing.told.as_deref()?).ok()?.said {
    Said::Stands { live_checks } => Some(live_checks),
    _ => None,
  }
}

// The checks owed once the change is live that the send's word named.
pub(super) fn named_checks(said: &Said) -> &[String] {
  match said {
    Said::Stands { live_checks } => live_checks,
    _ => &[],
  }
}

// The words written into the job's record, and the checks owed once the change is live under them where any were
// named, so that whoever reads the report there reads those too.
pub(super) fn with_live_checks(words: String, checks: &[String]) -> String {
  if checks.is_empty() {
    return words;
  }
  let checks = checks.iter().map(|check| format!("- {check}")).collect::<Vec<_>>().join("\n");

  format!("{words}{}", fill_marks(&JOB_REVIEW.live_checks_told, &[("checks", &checks)]))
}

// The check due now owed to the orderer as one line naming the check: a standing notice, told again until the
// orderer moves (docs/job-review.md, 「The checks」). The words it examines are read by the orderer from the job's
// record; the line says what they are where they are not the report, and the checks the send's word named owed once
// the change is live.
pub(super) async fn tell_check(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  heard: Heard,
  said: &Said,
) {
  if Receiver::of(vars).is_none() {
    eprintln!("job {id}: its review was not told: no receiver is named");
    return;
  }
  let Some((_, orderer)) = orderer_of(db, vars, id).await else {
    return;
  };
  let check = standing.check.clone().unwrap_or_default();
  let order = fill_marks(
    &JOB_REVIEW.review_order,
    &[
      ("item", &standing.item.to_string()),
      ("job", &id.to_string()),
      ("stage", &stage_mark(standing.stage, &standing.stages)),
      ("round", &standing.round.to_string()),
      ("check", &check),
      ("note", &format!("{}{}", heard.note(), live_note(said))),
    ],
  );
  let body = instruction(
    "job-review",
    standing.item,
    &orderer,
    format!("The job of Job#{} awaits its review's check {check}", standing.item),
    order,
  );

  if let Err(why) = outbox::owe(db, vars, Notice::instruction(body, Keep::Standing)).await {
    eprintln!("job {id}: its review's check was not owed: {why}");
  }
}

// The checks a send's word named owed once the change is live, as the review line says them; nothing where it named
// none.
fn live_note(said: &Said) -> String {
  match said {
    Said::Stands { live_checks } if !live_checks.is_empty() => {
      fill_marks(&JOB_REVIEW.self_handed_live, &[("checks", &live_checks.join("; "))])
    }
    _ => String::new(),
  }
}

// Where the work stands in the plan as the review line marks it: `2/4`, `1/1` for a job of one stage, `final`
// after the last.
fn stage_mark(stage: Option<i64>, stages: &[String]) -> String {
  match (stages.len(), stage) {
    (0 | 1, _) => JOB_REVIEW.stage_mark_one.clone(),
    (count, Some(stage)) => {
      fill_marks(&JOB_REVIEW.stage_mark, &[("stage", &stage.to_string()), ("stages", &count.to_string())])
    }
    (_, None) => JOB_REVIEW.stage_mark_final.clone(),
  }
}

/// The checks owed to an orderer let go where no job of their item stands under review with a check due, no send
/// going out and no owner's question out, however the job came to move on: what the sender's clock runs before
/// it sends, so no check is told again once it is no longer due.
pub async fn checks_owed(db: &DatabaseConnection, vars: &BTreeMap<String, String>) -> Result<(), String> {
  let owed = outbox::owed(db, CHECK_OWED).await?;

  if owed.is_empty() {
    return Ok(());
  }

  let due: std::collections::BTreeSet<String> =
    store::all(db, &format!(r#"SELECT DISTINCT "item_id" FROM "jobs" WHERE {CHECK_DUE}"#), vec![])
      .await
      .map_err(|why| why.detail)?
      .iter()
      .filter_map(|row| row.try_get::<i64>("", "item_id").ok())
      .map(|item| item.to_string())
      .collect();

  for (item, row) in owed.iter().filter(|(item, _)| !due.contains(*item)) {
    outbox::let_go_as_read(db, vars, &format!("{CHECK_OWED}{item}"), row).await?;
    println!("job review: the check owed for item #{item} let go, no longer due");
  }

  Ok(())
}

/// The checks due that no row is owed for, owed: each job standing under review with a check due, no send going
/// out and no owner's question out, whose check came due at least `owe_grace_seconds` ago and whose item has no
/// check owed — a stop of agency's cut its row off, or the store refused it. Answers how many were owed.
pub async fn unowed_checks(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  if Receiver::of(vars).is_none() || !orderer_examines(db).await {
    return Ok(0);
  }

  let grace = agency_server::notice_settings::NOTICE_OWE_GRACE_SECONDS.millis(db).await;
  let rows = store::all(db, &told_unowed(), vec![]).await.map_err(|why| why.detail)?;
  let before = agency_server::now_ms() - grace;
  let mut owed = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let told: String = row.try_get("", "review_told").map_err(|why| why.to_string())?;
    let Ok(told) = serde_json::from_str::<Told>(&told) else {
      eprintln!("job {id}: the words its check is told with were not read");
      continue;
    };

    if told.at > before {
      continue;
    }

    let standing = standing(db, id).await.map_err(|why| why.error)?;

    tell_check(db, vars, id, &standing, told.heard, &told.said).await;
    println!(
      "job {id}: its review's check {} owed, no row standing for it",
      standing.check.unwrap_or_default()
    );
    owed += 1;
  }

  Ok(owed)
}

// The check owed for a job's item as it stood before its orderer's move.
pub(super) async fn check_owed(db: &DatabaseConnection, item: i64) -> Option<outbox::Owed> {
  outbox::owed(db, &format!("{CHECK_OWED}{item}")).await.ok()?.remove("")
}

// The check owed for a job's item let go once its orderer's move is made, as it stood before the move: a move that
// owed a check afresh leaves that one standing.
pub(super) async fn check_moved(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  item: i64,
  owed: Option<outbox::Owed>,
) {
  let Some(owed) = owed else { return };

  if let Err(why) = outbox::let_go_as_read(db, vars, &format!("{CHECK_OWED}{item}"), &owed).await {
    eprintln!("job review: the check owed for item #{item} was not let go: {why}");
  }
}

/// The checks owed once the change is live that the job keeps, under the stage whose word named them.
pub(crate) async fn held_live_checks(
  db: &impl ConnectionTrait,
  id: i64,
) -> Result<BTreeMap<i64, Vec<String>>, String> {
  let row = one(db, r#"SELECT "review_live_checks" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.detail)?;
  let text = row.and_then(|row| row.try_get::<Option<String>>("", "review_live_checks").ok().flatten());

  kept(text, "review_live_checks")
}

/// The checks owed once the change is live that the word of the send at `stage` named, kept on the job beside
/// those the other stages named.
pub(crate) async fn keep_live_checks(
  db: &impl ConnectionTrait,
  id: i64,
  stage: i64,
  checks: &[String],
) -> Result<(), String> {
  let mut held = held_live_checks(db, id).await?;

  held.insert(stage, checks.to_vec());

  run(
    db,
    r#"UPDATE "jobs" SET "review_live_checks" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(&held).unwrap_or_default().into(), id.into()],
  )
  .await
  .map(drop)
  .map_err(|why| why.detail)
}
