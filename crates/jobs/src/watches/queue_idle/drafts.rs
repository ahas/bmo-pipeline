use super::readiness::notices_off;
use super::tell::kept_marks;
use super::{DRAFT_TOLD_PREFIX, parent_of, room_of};
use agency_server::Refusal;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::queue::orderer::ORDERED_BY;
use agency_server::queue::orderer::{JobService, Orderer, ordered_by_of};
use agency_server::queue::settings;
use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// A draft as the pass reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Draft {
  pub id: i64,
  /// Who raised it: the item it was raised from, else its requester.
  pub raised_by: Option<String>,
  /// The item it was raised from, where it names one: its `raisedBy`, else its `raised-by` label.
  pub parent: Option<i64>,
  /// The repository its work is in, its `assigneeName`.
  pub repository: Option<String>,
  /// The room it was asked in, where it names one itself.
  pub room: Option<i64>,
  /// The supervisor its `ordered-by` label names, where it names one: the voice its notice takes.
  pub ordered_by: Option<String>,
}

impl Draft {
  /// The draft as the orderer's resolver reads it, its ordering supervisor kept under the label it reads.
  pub fn as_item(&self) -> Value {
    json!({
      "id": self.id,
      "roomId": self.room,
      "raisedBy": self.parent,
      "labels": { (ORDERED_BY): self.ordered_by },
    })
  }
}

/// A job service item read as a draft; none for a member that carries no number.
pub fn draft_of(item: &Value) -> Option<Draft> {
  let parent = parent_of(item);
  let requester = item["requesterName"].as_str().map(str::trim).filter(|name| !name.is_empty());

  Some(Draft {
    id: item["id"].as_i64()?,
    raised_by: parent.map(|parent| format!("Job#{parent}")).or(requester.map(str::to_owned)),
    parent,
    repository: item["assigneeName"].as_str().map(str::to_owned),
    room: room_of(item),
    ordered_by: ordered_by_of(item),
  })
}

/// The drafts the orderer is yet to be told of.
pub fn drafts_due<'a>(drafts: &'a [Draft], told: &BTreeSet<i64>) -> Vec<&'a Draft> {
  drafts.iter().filter(|draft| !told.contains(&draft.id)).collect()
}

/// The instruction a draft awaiting approval is queued with for its orderer.
pub fn approval_instruction(draft: &Draft, orderer: &Orderer) -> Value {
  let number = draft.id.to_string();
  let order = fill_marks(
    &QUEUE_IDLE.draft_order,
    &[
      ("item", &number),
      ("raised_by", draft.raised_by.as_deref().unwrap_or("no one named")),
      ("repository", draft.repository.as_deref().unwrap_or("none, host work")),
    ],
  );

  agency_server::outbox::instruction(
    "item-awaits-approval",
    draft.id,
    orderer,
    format!("Job#{} awaits approval", draft.id),
    order,
  )
}

/// A held item as the standing lists it (docs/agent-control.md, 「The queue's standing, and why each item waits」): its number, its title, why it is held and the moments its hold waits for, as the notices say them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldItem {
  pub id: i64,
  pub title: String,
  pub reason: String,
  /// Each moment its hold waits for as `waited_moment` gives it, joined; empty where its hold names none.
  pub waits: String,
}

/// A job service item read as a held one; none for a member that carries no number.
pub fn held_item_of(item: &Value) -> Option<HeldItem> {
  Some(HeldItem {
    id: item["id"].as_i64()?,
    title: item["title"].as_str().unwrap_or_default().to_owned(),
    reason: item["hold"]["reason"].as_str().unwrap_or_default().to_owned(),
    waits: crate::job_notices::waited_moments(item),
  })
}

/// The job service's held items, an item whose notices are off left out, by their number.
pub async fn held_items(service: &JobService) -> Result<Vec<HeldItem>, String> {
  Ok(
    service
      .every_page("/items", &[("state", "held")])
      .await?
      .iter()
      .filter(|item| !notices_off(item))
      .filter_map(held_item_of)
      .collect(),
  )
}

/// Each draft awaiting approval told to its orderer, once: the told rows of items no longer a draft let go, and
/// a row kept for each told now.
pub async fn tell_drafts(db: &DatabaseConnection, vars: &BTreeMap<String, String>) -> Result<(), String> {
  let (Some(service), Some(_)) = (JobService::of(vars), Receiver::of(vars)) else {
    return Ok(());
  };
  let fault = |why: Refusal| why.detail;
  let drafts: Vec<Draft> = service
    .every_page("/items", &[("state", "draft")])
    .await?
    .iter()
    .filter(|item| !notices_off(item))
    .filter_map(draft_of)
    .collect();
  let standing: BTreeSet<i64> = drafts.iter().map(|draft| draft.id).collect();
  let told = kept_marks(db, DRAFT_TOLD_PREFIX, &standing).await?;

  for draft in drafts_due(&drafts, &told) {
    let orderer = service.orderer_of(&draft.as_item()).await?;

    outbox::owe(db, vars, Notice::instruction(approval_instruction(draft, &orderer), Keep::Once)).await?;
    settings::set(db, &format!("{DRAFT_TOLD_PREFIX}{}", draft.id), &agency_server::now_ms().to_string())
      .await
      .map_err(fault)?;
    println!("queue: draft #{} awaits approval, owed to its orderer", draft.id);
  }

  Ok(())
}
