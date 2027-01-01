//! What an item's merge waits for, as its `merge-after` label names it, and what its orderer is told of a wait
//! that cannot hold its merge (agency's docs/job-review.md, 「The close's send」).

use std::collections::{BTreeMap, BTreeSet};

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::job_notices;
use crate::queue::stage_waits::{self, StageWait};
use crate::queue::take::{WAITING_FOR_LABEL, Wait, waits_of};
use crate::watches::closes::{self, Close};
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, instruction};
use agency_server::queue::merge_order::{LABEL, Part, parts};
use agency_server::queue::orderer::JobService;

/// The label of an item whose change merged, its value the moment it was written: the record of closes that told
/// it is emptied once the change is live.
pub const MERGED_LABEL: &str = "change-merged";
/// The event of the notice of a wait that cannot hold its merge.
pub const EVENT: &str = "job-merge-wait";
/// The event of the notice that work sent back out of its merge wait passed again, so only its merge is left.
const LEFT_EVENT: &str = "job-merge-left";

/// Why a part can never come about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Never {
  Gone(i64),
  Dropped(i64),
  /// The item ended with nothing merged.
  Unmerged(i64),
  /// These items wait for one another.
  Cycle(Vec<i64>),
  Unreadable(String),
}

impl Never {
  fn said(&self) -> String {
    let other = |words: &str, other: i64| fill_marks(words, &[("other", &other.to_string())]);

    match self {
      Never::Gone(item) => other(&JOB_NOTICES.merge_wait_gone, *item),
      Never::Dropped(item) => other(&JOB_NOTICES.merge_wait_dropped, *item),
      Never::Unmerged(item) => other(&JOB_NOTICES.merge_wait_unmerged, *item),
      Never::Cycle(items) => {
        let items: Vec<String> = items
          .iter()
          .map(|item| fill_marks(&JOB_NOTICES.merge_wait_cycle_item, &[("item", &item.to_string())]))
          .collect();

        fill_marks(&JOB_NOTICES.merge_wait_cycle, &[("items", &items.join(", "))])
      }
      Never::Unreadable(part) => fill_marks(&JOB_NOTICES.merge_wait_unreadable, &[("part", part)]),
    }
  }
}

/// Where one part stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
  Come,
  Pending,
  Never(Never),
}

/// An item's `merge-after` label judged part by part.
#[derive(Debug)]
pub struct Judged {
  pub label: String,
  pub parts: Vec<(Part, State)>,
}

impl Judged {
  /// Whether the merge is held: a part has not come about.
  pub fn holds(&self) -> bool {
    self.parts.iter().any(|(_, state)| *state != State::Come)
  }

  /// What the held job says it waits for.
  pub fn waits_said(&self) -> String {
    self
      .parts
      .iter()
      .filter(|(_, state)| *state != State::Come)
      .map(|(part, _)| match part {
        Part::Item(item) => fill_marks(&JOB_NOTICES.merge_wait_item, &[("item", &item.to_string())]),
        Part::Release => JOB_NOTICES.merge_wait_release.clone(),
        Part::Unreadable(part) => Never::Unreadable(part.clone()).said(),
      })
      .collect::<Vec<_>>()
      .join("; ")
  }

  /// Why the parts that can never come about cannot.
  pub fn reasons(&self) -> Vec<String> {
    self
      .parts
      .iter()
      .filter_map(|(_, state)| match state {
        State::Never(why) => Some(why.said()),
        _ => None,
      })
      .collect()
  }
}

/// Whether every close of a record has merged.
fn all_merged(closes: &[Close]) -> bool {
  !closes.is_empty() && closes.iter().all(Close::awaits)
}

// Whether the change of the item `id` merged, as the item read under it tells.
pub(crate) fn state_of(id: i64, item: Option<&Value>) -> State {
  let Some(item) = item else { return State::Never(Never::Gone(id)) };

  if item["state"] == "dropped" {
    return State::Never(Never::Dropped(id));
  }

  let closes = closes::of(item);

  if closes.iter().any(|close| close.open() || close.testing()) {
    State::Pending
  } else if all_merged(&closes) || item["labels"][MERGED_LABEL].is_string() {
    State::Come
  } else if matches!(item["state"].as_str(), Some("done" | "merged")) {
    State::Never(Never::Unmerged(id))
  } else {
    State::Pending
  }
}

// The item `id` names, followed to the one it was merged into.
async fn followed(service: &JobService, mut id: i64) -> Result<(i64, Option<Value>), String> {
  let mut seen = BTreeSet::new();

  loop {
    let item = service.item(id).await?;

    match item.as_ref().and_then(|item| item["mergedInto"].as_i64()) {
      Some(into) if seen.insert(id) => id = into,
      _ => return Ok((id, item)),
    }
  }
}

// The items `item` waits for in any way it can wait for one.
pub(crate) fn awaited(item: &Value, stages: &[StageWait]) -> Vec<i64> {
  let files = stages
    .iter()
    .filter(|wait| item["id"].as_i64() == Some(wait.item))
    .flat_map(|wait| wait.files.iter().flatten())
    .map(|file| file.item);

  awaited_beyond_files(item, stages).into_iter().chain(files).collect()
}

// The items `item` waits for in any way but the same-file order.
fn awaited_beyond_files(item: &Value, stages: &[StageWait]) -> Vec<i64> {
  let label = |key: &str| item["labels"][key].as_str();
  let merges = label(LABEL).map(parts).unwrap_or_default().into_iter().filter_map(|part| match part {
    Part::Item(id) => Some(id),
    _ => None,
  });
  let holds = item["hold"]["waitsFor"]
    .as_array()
    .into_iter()
    .flatten()
    .filter(|wait| wait["outcome"].as_str().is_none_or(|outcome| outcome == "waiting"))
    .filter_map(|wait| wait["item"].as_i64());
  let own_stages = stages
    .iter()
    .filter(|wait| item["id"].as_i64() == Some(wait.item))
    .filter_map(|wait| wait.waiting_for.as_deref());
  let named = label(WAITING_FOR_LABEL).into_iter().chain(own_stages).flat_map(waits_of).filter_map(
    |wait| match wait {
      Wait::ItemEnd(id) | Wait::ItemDeploy(id) => Some(id),
      _ => None,
    },
  );

  merges.chain(holds).chain(named).collect()
}

// The items through which `first`, not yet merged, waits back for `of`, where it does.
pub(crate) async fn cycle(
  service: &JobService,
  stages: &[StageWait],
  of: i64,
  first: (i64, Value),
) -> Result<Option<Vec<i64>>, String> {
  let mut seen = BTreeSet::from([first.0]);
  let mut stack = vec![(vec![of, first.0], first.1)];

  while let Some((path, item)) = stack.pop() {
    for next in awaited(&item, stages) {
      let (next, found) = followed(service, next).await?;

      if next == of {
        return Ok(Some(path));
      }

      let pending = state_of(next, found.as_ref()) == State::Pending;

      if seen.insert(next)
        && pending
        && let Some(found) = found
      {
        let mut path = path.clone();

        path.push(next);
        stack.push((path, found));
      }
    }
  }

  Ok(None)
}

// Whether the item's own label keeps its merge back for something that does not come by itself.
async fn label_held(service: &JobService, id: i64, item: &Value) -> Result<bool, String> {
  for part in item["labels"][LABEL].as_str().map(parts).unwrap_or_default() {
    let never = match part {
      Part::Release | Part::Unreadable(_) => true,
      Part::Item(named) => {
        let (named, found) = followed(service, named).await?;

        named == id || matches!(state_of(named, found.as_ref()), State::Never(_))
      }
    };

    if never {
      return Ok(true);
    }
  }

  Ok(false)
}

/// Whether the merge of the pending item `first` is held: by its own label, by an item it waits for whose merge is
/// held, or by items waiting for one another. An item whose close is under way has passed its label.
pub(crate) async fn held(
  db: &DatabaseConnection,
  service: &JobService,
  stages: &[StageWait],
  first: (i64, Value),
) -> Result<bool, String> {
  // Each entry is an item to look into, or, with none, the end of the ones it waits for.
  let mut stack = vec![(first.0, Some(first.1))];
  let mut path = BTreeSet::new();
  let mut seen = BTreeSet::new();

  while let Some((id, item)) = stack.pop() {
    let Some(item) = item else {
      path.remove(&id);
      continue;
    };

    if path.contains(&id) {
      return Ok(true);
    }

    let closing = closes::of(&item).iter().any(|close| close.open() || close.testing());

    if !seen.insert(id) || closing || close_handed(db, id).await? {
      continue;
    }

    if label_held(service, id, &item).await? {
      return Ok(true);
    }

    path.insert(id);
    stack.push((id, None));

    for next in awaited_beyond_files(&item, stages) {
      let (next, found) = followed(service, next).await?;

      if state_of(next, found.as_ref()) == State::Pending {
        stack.push((next, found));
      }
    }
  }

  Ok(false)
}

/// The label of the item `of` judged; an error where something it names could not be read.
pub async fn judge(
  db: &DatabaseConnection,
  service: &JobService,
  of: i64,
  label: &str,
) -> Result<Judged, String> {
  let stages = stage_waits::every(db).await?;
  let mut judged = Vec::new();

  for part in parts(label) {
    let state = match &part {
      Part::Release => State::Pending,
      Part::Unreadable(words) => State::Never(Never::Unreadable(words.clone())),
      Part::Item(id) => match followed(service, *id).await? {
        (id, _) if id == of => State::Never(Never::Cycle(vec![of])),
        (id, item) => match (state_of(id, item.as_ref()), item) {
          (State::Pending, Some(item)) => cycle(service, &stages, of, (id, item))
            .await?
            .map_or(State::Pending, |items| State::Never(Never::Cycle(items))),
          (state, _) => state,
        },
      },
    };

    judged.push((part, state));
  }

  Ok(Judged {
    label: label.to_owned(),
    parts: judged,
  })
}

/// `change-merged` written on an item that does not carry it yet.
pub async fn mark_merged(service: &JobService, item: &Value) -> Result<(), String> {
  let Some(id) = item["id"].as_i64().filter(|_| !item["labels"][MERGED_LABEL].is_string()) else {
    return Ok(());
  };
  let now = server_base::now_ms().to_string();

  service.merge_labels(&[id], &[(MERGED_LABEL, Some(&now))]).await
}

/// `change-merged` written where every close of the item's record has merged.
pub async fn mark_where_merged(service: &JobService, item: &Value) -> Result<(), String> {
  match all_merged(&closes::of(item)) {
    true => mark_merged(service, item).await,
    false => Ok(()),
  }
}

/// What the key of a held job's settings row begins with, its number after it.
pub(crate) const SAID_PREFIX: &str = "job_merge_wait:";

/// The settings row what a held job waits for stands under, until its merge is let go or it ends.
pub(crate) fn said_key(job: i64) -> String {
  format!("{SAID_PREFIX}{job}")
}

/// The settings row standing from a held job's work going out again until it is told that only its merge is left.
pub(crate) fn back_key(job: i64) -> String {
  format!("job_merge_back:{job}")
}

fn notice_key(item: i64) -> String {
  format!("{EVENT}:{item}")
}

/// The notice of an item's merge wait let go.
pub async fn withdraw(db: &DatabaseConnection, vars: &BTreeMap<String, String>, item: i64) {
  job_notices::let_go(db, vars, item, &notice_key(item), "merge wait").await;
}

/// The orderer of `item` told why its merge wait cannot hold its merge, once for the same label and reasons; with
/// no reason, the notice let go.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  item: &Value,
  label: &str,
  reasons: &[String],
) -> Result<(), String> {
  let Some(id) = item["id"].as_i64() else { return Ok(()) };

  if reasons.is_empty() {
    withdraw(db, vars, id).await;
    return Ok(());
  }

  let why = reasons.join("; ");
  let mark = format!("{label}: {why}");

  if outbox::owed(db, &notice_key(id))
    .await?
    .remove("")
    .is_some_and(|owed| owed.mark == mark)
  {
    return Ok(());
  }

  let orderer = service.orderer_of(item).await?;
  let order = fill_marks(
    &JOB_NOTICES.merge_wait_order,
    &[("item", &id.to_string()), ("named", label), ("why", &why)],
  );
  let summary = format!("The merge wait of Job#{id} cannot hold its merge");
  let body = instruction(EVENT, id, &orderer, summary, order);

  outbox::owe(db, vars, Notice::instruction(body, Keep::Standing).marked(mark)).await?;
  println!("job of item #{id}: its merge wait owed to its orderer: {why}");

  Ok(())
}

/// The orderer of `item` told that its work passed again and only its merge, waiting for `waits`, is left.
pub(crate) async fn tell_left(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  item: &Value,
  waits: &str,
) -> Result<(), String> {
  let Some(id) = item["id"].as_i64() else { return Ok(()) };
  let orderer = service.orderer_of(item).await?;
  let order = fill_marks(&JOB_NOTICES.merge_left_order, &[("item", &id.to_string()), ("waits", waits)]);
  let summary = format!("Only the merge of Job#{id} is left");
  let body = instruction(LEFT_EVENT, id, &orderer, summary, order);

  outbox::owe(db, vars, Notice::instruction(body, Keep::Once)).await
}

// Whether a job of the item has been handed its close, whose permission no label takes back.
async fn close_handed(db: &DatabaseConnection, item: i64) -> Result<bool, String> {
  store::one(
    db,
    r#"SELECT 1 FROM "jobs"
         WHERE "item_id" = $1 AND "review_step" = 'close' AND "state" IN ('starting', 'running', 'reviewing')
         LIMIT 1"#,
    vec![item.into()],
  )
  .await
  .map(|row| row.is_some())
  .map_err(|why| why.detail)
}

/// Whether no merge of the item is left to wait: it ended, or every close of it merged.
pub(crate) fn merge_over(item: &Value) -> bool {
  matches!(item["state"].as_str(), Some("done" | "dropped" | "merged")) || all_merged(&closes::of(item))
}

/// An item's change read for its merge wait, so a label that cannot hold the merge is told as it is set and the
/// notice is let go once it no longer stands.
pub async fn item_changed(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  data: &Value,
) -> Result<(), String> {
  let Some(id) = data["id"].as_i64() else { return Ok(()) };

  if data["labels"][LABEL].is_null() && !outbox::owed(db, &notice_key(id)).await?.contains_key("") {
    return Ok(());
  }

  // The event's own data may lag behind the item.
  let item = service.item(id).await?.filter(|item| !merge_over(item));
  let Some((item, label)) = item.as_ref().and_then(|item| Some((item, item["labels"][LABEL].as_str()?)))
  else {
    withdraw(db, vars, id).await;
    return Ok(());
  };
  let judged = judge(db, service, id, label).await?;
  let mut reasons = judged.reasons();

  if judged.holds() && close_handed(db, id).await? {
    reasons.push(JOB_NOTICES.merge_wait_late.clone());
  }

  tell(db, vars, service, item, label, &reasons).await
}
