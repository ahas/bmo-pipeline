use super::{ASK_OWED, PENDING, outcome};
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::{ConnectionTrait, QueryResult};
use std::collections::BTreeMap;
use store::{all, one, run};

/// One ask, as the store keeps it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ask {
  pub id: i64,
  pub item: i64,
  pub agent: String,
  pub place: String,
  pub question: i64,
  /// `open` while the supervisor holds it, `pending` while its `start` answer is kept; then `launched`, `waiting`,
  /// `refused` or `withdrawn`.
  pub state: String,
  pub decision: Option<String>,
  pub why: Option<String>,
  pub told_at: i64,
  pub outcome: Option<String>,
  /// The moment the item last changed, as a kept `start` answer holds it: taken as the answer was kept and moved on
  /// by each try that did not start. The answer lapses where the item's moment differs, and it is asked about again.
  pub item_changed: Option<i64>,
}

impl Ask {
  /// The key its notice is owed under: the ask's own, so one taken back never takes another seat's notice with it,
  /// and a seat whose asks go to two rooms keeps two rows.
  pub fn owed(&self) -> String {
    format!("{ASK_OWED}{}@{}", self.item, self.agent)
  }

  /// Whether a kept answer lapsed by the item's moment moving to `changed_at`. An item labelled to start now keeps
  /// it, since the label itself is such a change.
  pub fn lapsed_by(&self, changed_at: i64, start_now: bool) -> bool {
    !start_now && changed_at != self.item_changed.unwrap_or_default()
  }

  /// The kind its notice stands under in the orderer's room: the seat's own, so the asks one seat puts in turn are
  /// one notice there — an ask that comes while the notice of the seat's earlier ask has still to reach a send
  /// takes that notice's place instead of adding one (docs/agent-control.md, 「The ask is told once and replaced,
  /// never added to」).
  pub fn notice_kind(&self, room: Option<i64>) -> String {
    format!("{ASK_OWED}{}@{}", self.agent, room.unwrap_or_default())
  }
}

pub(super) fn shown(row: &QueryResult) -> Result<Ask, agency_server::Refusal> {
  Ok(Ask {
    id: row.try_get::<i64>("", "id")?,
    item: row.try_get::<i64>("", "item_id")?,
    agent: row.try_get::<String>("", "agent")?,
    place: row.try_get::<String>("", "place")?,
    question: row.try_get::<i64>("", "question_id")?,
    state: row.try_get::<String>("", "state")?,
    decision: row.try_get::<Option<String>>("", "decision")?,
    why: row.try_get::<Option<String>>("", "why")?,
    told_at: row.try_get::<i64>("", "told_at")?,
    outcome: row.try_get::<Option<String>>("", "outcome")?,
    item_changed: row.try_get::<Option<i64>>("", "item_changed")?,
  })
}

/// Every ask standing open now.
pub async fn open(db: &impl ConnectionTrait) -> Result<Vec<Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "state" = 'open' ORDER BY "item_id", "id""#,
    vec![],
  )
  .await?;

  held.iter().map(shown).collect()
}

/// Every ask the take has work to do on: one the supervisor still holds, and one whose `start` answer stands kept
/// for the block that stopped its launch to pass.
pub async fn standing_asks(db: &impl ConnectionTrait) -> Result<Vec<Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "state" IN ('open', 'pending') ORDER BY "item_id", "id""#,
    vec![],
  )
  .await?;

  held.iter().map(shown).collect()
}

/// The asks that hold an item from being asked about again at `now`, by the item each asks about: the one a seat
/// has open, and the answer that could not be taken — which holds its item for the same span an unanswered ask is
/// told of again, so a launch that keeps failing does not put a fresh question to the supervisor every look.
pub async fn holding(
  db: &impl ConnectionTrait,
  now: i64,
) -> Result<BTreeMap<i64, Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT DISTINCT ON ("item_id") * FROM "queue_asks" ORDER BY "item_id", "id" DESC"#,
    vec![],
  )
  .await?;
  let again = QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);

  held
    .iter()
    .filter(|row| holds_item(row, now, again))
    .map(|row| shown(row).map(|ask| (ask.item, ask)))
    .collect()
}

/// Whether the ask last written for an item holds it: it stands open, its `start` answer stands kept for its
/// block to pass, or its answer could not be taken and the moment has not passed since.
fn holds_item(row: &QueryResult, now: i64, again: i64) -> bool {
  let Ok(state) = row.try_get::<String>("", "state") else { return false };

  match state.as_str() {
    "open" | PENDING => true,
    "refused" => row
      .try_get::<Option<i64>>("", "answered_at")
      .ok()
      .flatten()
      .is_some_and(|answered| now - answered < again),
    _ => false,
  }
}

/// The ask written for `item` on `agent`'s name, put to the job service as `question`. `None` when another look wrote
/// an open ask on that item or on that seat first: the store's indexes decide which write stands.
pub(super) async fn put(
  db: &impl ConnectionTrait,
  item: i64,
  agent: &str,
  place: &str,
  question: i64,
  now: i64,
) -> Result<Option<Ask>, agency_server::Refusal> {
  let row = one(
    db,
    r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "asked_at", "told_at")
       VALUES ($1, $2, $3, $4, 'open', $5, $5) ON CONFLICT DO NOTHING RETURNING *"#,
    vec![item.into(), agent.into(), place.into(), question.into(), now.into()],
  )
  .await?;

  row.as_ref().map(shown).transpose()
}

/// The ask the question belongs to, open or not.
pub async fn by_question(
  db: &impl ConnectionTrait,
  question: i64,
) -> Result<Option<Ask>, agency_server::Refusal> {
  one(db, r#"SELECT * FROM "queue_asks" WHERE "question_id" = $1"#, vec![question.into()])
    .await?
    .as_ref()
    .map(shown)
    .transpose()
}

/// The answer an open ask got, written with the choice it gave, and whether this writing took the answer: an ask
/// whose answer stands written already is left to the road that wrote it, so an answer both the take's own look and
/// the event of the reply reach is carried out once. A writing older than the span an unanswered ask is told over
/// is taken again, so an answer written by a road that ended before carrying it out is not lost.
pub(super) async fn settled(
  db: &impl ConnectionTrait,
  question: i64,
  decision: &str,
  why: Option<&str>,
  now: i64,
) -> Result<bool, agency_server::Refusal> {
  let again = now - QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);
  let wrote = run(
    db,
    r#"UPDATE "queue_asks" SET "decision" = $2, "why" = $3, "answered_at" = $4
       WHERE "question_id" = $1 AND "state" = 'open'
         AND ("decision" IS NULL OR "answered_at" IS NULL OR "answered_at" < $5)"#,
    vec![question.into(), decision.into(), why.into(), now.into(), again.into()],
  )
  .await?;

  Ok(wrote > 0)
}

/// The ask taken back: its item moved, its seat went, or its notice never reached anybody. An answer already
/// given is withdrawn beside its question's being settled, so both the open ask and the kept one come off.
pub(super) async fn let_go(
  db: &impl ConnectionTrait,
  ask: i64,
  why: Option<&str>,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = 'withdrawn', "outcome" = 'withdrawn',
         "why" = COALESCE($2, "why"), "answered_at" = COALESCE("answered_at", $3)
       WHERE "id" = $1 AND "state" IN ('open', 'pending')"#,
    vec![ask.into(), why.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The answer `start` kept for its block to pass: the ask stands `pending`, holds no lease and no checkout, and
/// remembers the moment the item last changed, from which its lapse is read.
pub(super) async fn kept_answer(
  db: &impl ConnectionTrait,
  ask: i64,
  said: &str,
  item_changed: i64,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = 'pending', "why" = $2, "item_changed" = $3,
         "answered_at" = COALESCE("answered_at", $4)
       WHERE "id" = $1 AND "state" = 'open'"#,
    vec![ask.into(), said.into(), item_changed.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The kept answer still holds: its block has not passed, and the sentence says what stands in the way; the moment
/// the item last changed is the one the try left it at.
pub(super) async fn held_on(
  db: &impl ConnectionTrait,
  ask: i64,
  said: &str,
  item_changed: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "why" = $2, "item_changed" = $3 WHERE "id" = $1 AND "state" = 'pending'"#,
    vec![ask.into(), said.into(), item_changed.into()],
  )
  .await?;

  Ok(())
}

/// The answered ask recorded as carried out, or as answered in words that could not be taken, with the sentence
/// that says why.
pub(super) async fn carried(
  db: &impl ConnectionTrait,
  ask: i64,
  into: &str,
  why: Option<&str>,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = $2, "outcome" = $2, "why" = COALESCE($3, "why"),
         "answered_at" = COALESCE("answered_at", $4)
       WHERE "id" = $1"#,
    vec![ask.into(), into.into(), why.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The open ask whose question ended unanswered, recorded as refused at `now`, from which what it asked about rests.
/// False where the ask stands open no longer.
pub(super) async fn unanswered(
  db: &impl ConnectionTrait,
  ask: i64,
  why: &str,
  now: i64,
) -> Result<bool, agency_server::Refusal> {
  let wrote = run(
    db,
    r#"UPDATE "queue_asks" SET "state" = $2, "outcome" = $2, "why" = $3, "answered_at" = $4
       WHERE "id" = $1 AND "state" = 'open'"#,
    vec![ask.into(), outcome::REFUSED.into(), why.into(), now.into()],
  )
  .await?;

  Ok(wrote > 0)
}

/// The moment the ask was told at last.
pub(super) async fn retold(
  db: &impl ConnectionTrait,
  ask: i64,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "told_at" = $1 WHERE "id" = $2"#,
    vec![now.into(), ask.into()],
  )
  .await?;

  Ok(())
}
