use super::matching::job_item;
use super::{CODE_CHECKOUT, CODE_LINE, CODE_ROOM, CODE_SAME_FILES, LEASE_TTL_MS};
use crate::job_end::WAIT_REASON_LABEL;
use agency_server::control::Front;
use agency_server::queue::orderer::JobService;
use agency_server::role_agents::RoleAgent;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Whether a job of the item's repository, or of `seat`, runs now — or, where `since` names a moment, ended at or
/// after it, a job `except` not counted: the whole of what a wait that names nothing waits for.
pub(super) async fn running(
  db: &DatabaseConnection,
  repository: Option<&str>,
  seat: Option<&str>,
  since: Option<i64>,
  except: Option<i64>,
) -> Result<bool, String> {
  // Where a moment is named the question is what has ended since it; where none is, what runs now.
  let rows = crate::job_rows::of_agent(db, since, seat, except).await.map_err(|why| why.detail)?;

  let Some(repository) = repository else { return Ok(!rows.is_empty()) };
  let of = checkout_repositories(db).await?;

  Ok(rows.iter().any(|row| {
    repository_of(&of, &row.try_get::<String>("", "worker_name").unwrap_or_default()) == repository
  }))
}

/// Each checkout the store holds and the repository its work is in.
pub(super) async fn checkout_repositories(
  db: &DatabaseConnection,
) -> Result<BTreeMap<String, String>, String> {
  Ok(
    agency_server::queue::workers::workers(db)
      .await
      .map_err(|why| why.detail)?
      .iter()
      .map(|checkout| (checkout.name.clone(), checkout.repository().to_owned()))
      .collect(),
  )
}

/// The repository a job's checkout belongs to: the store's answer where it holds the checkout, and the name
/// itself besides, which is a base's own repository (docs/worker-slots.md, 「The base checkout and the support
/// checkouts」).
pub(super) fn repository_of<'a>(of: &'a BTreeMap<String, String>, checkout: &'a str) -> &'a str {
  of.get(checkout).map_or(checkout, String::as_str)
}

/// The lease, the checkout and the job of `item`, on `seat` alone, in the order a launch handed over by hand takes
/// them, with the item read from the job service itself (docs/agent-control.md, 「A free seat asks for the
/// top item of its place」).
pub(super) async fn launched(
  service: &JobService,
  front: &Arc<Front>,
  seat: &RoleAgent,
  item: &Value,
) -> Result<(), Stop> {
  let id = item["id"].as_i64().ok_or_else(|| Stop::from("the item carries no number".to_owned()))?;
  // The seat the answer named holds all three of what the launch takes, so its repository is read against the
  // seat's own side and the run goes out on that seat and no other.
  let holder = seat.name.clone();
  let mut asked = json!({
    "queueName": item["queueName"].as_str().unwrap_or_default(),
    "itemId": id,
    "holderName": holder,
    "ttlMs": LEASE_TTL_MS,
  });

  // An item with an assignee is taken only by a lease naming that assignee (the job service's docs/api.md,
  // 「Leases」).
  if let Some(assignee) = item["assigneeName"].as_str().filter(|name| !name.is_empty()) {
    asked["assigneeName"] = json!(assignee);
  }

  let lease = service
    .lease(&asked, &format!("Job#{id}"))
    .await
    .map_err(Stop::from)?
    .ok_or_else(|| Stop::from(format!("Job#{id} was taken by another hand first")))?;
  let lease_id = lease["id"]
    .as_i64()
    .ok_or_else(|| Stop::from("the lease came back with no number".to_owned()))?;

  if let Err(why) = taken_up(front, seat, item, lease_id, &holder).await {
    // The item is held no longer, whatever stopped the launch: an answer that was not carried out never leaves a
    // lease behind, and a kept answer waits with nothing held.
    service.give_back(lease_id).await;

    return Err(why);
  }

  Ok(())
}

/// The moment a kept answer holds its item at after a try that did not start, `before` being the item as the try
/// read it. The try's lease and its giving back move the item themselves, so it is read again: where nothing but
/// what those two write differs, its new moment; else the earlier one, so the answer lapses.
pub(super) async fn changed_by_try(service: &JobService, before: &Value) -> i64 {
  let was = before["changedAt"].as_i64().unwrap_or_default();
  let Some(id) = before["id"].as_i64() else { return was };

  match service.item(id).await {
    Ok(Some(after)) if beside_lease(&after) == beside_lease(before) => {
      after["changedAt"].as_i64().unwrap_or_default()
    }
    Ok(_) => was,
    Err(why) => {
      eprintln!("queue: item #{id} was not read after its launch was tried: {why}");

      was
    }
  }
}

// The item without what a lease and its giving back write on it.
fn beside_lease(item: &Value) -> Value {
  let mut rest = item.clone();

  if let Some(members) = rest.as_object_mut() {
    members.remove("changedAt");
    members.remove("leaseId");
  }

  if let Some(labels) = rest["labels"].as_object_mut() {
    labels.remove(WAIT_REASON_LABEL);
  }

  rest
}

/// A launch that did not start: the sentence that says what stopped it, and the code the boundary answered by
/// where it carries one.
pub struct Stop {
  pub said: String,
  pub code: Option<String>,
}

impl Stop {
  /// A route of this server's own boundary refused the launch: its sentence, with the code it answered by, so the
  /// supervisor and the screen are told which rule stopped it.
  fn of(item: i64, seat: &RoleAgent, why: agency_server::control::Refused) -> Self {
    let code = why.code.clone();

    Self {
      said: match code.as_deref() {
        Some(code) => format!("Job#{item} was not launched on {}: {code}: {}", seat.name, why.error),
        None => format!("Job#{item} was not launched on {}: {}", seat.name, why.error),
      },
      code,
    }
  }

  /// Whether the answer is kept for this: the machine's room, the test line, an earlier job changing the same files,
  /// or every checkout of the item's repository standing at work. Each passes by itself, and none is the supervisor's to answer twice.
  pub fn will_pass(&self) -> bool {
    self.holds_launches() || matches!(self.code.as_deref(), Some(CODE_CHECKOUT) | Some(CODE_SAME_FILES))
  }

  /// Whether what stopped it holds the launches after it too.
  pub fn holds_launches(&self) -> bool {
    matches!(self.code.as_deref(), Some(CODE_ROOM) | Some(CODE_LINE))
  }
}

impl From<String> for Stop {
  fn from(said: String) -> Self {
    Self { said, code: None }
  }
}

/// The checkout and the run of an item whose lease the take holds. Where either is refused — the machine's room
/// held (`machine-room-held`), the repository's base or a slot gone (`checkout-held`), a road or a login missing,
/// or an answer that was not read at all — the checkout is lent no longer before the sentence is given back, so a
/// launch that never started leaves neither a lease nor a slot behind.
async fn taken_up(
  front: &Arc<Front>,
  seat: &RoleAgent,
  item: &Value,
  lease_id: i64,
  holder: &str,
) -> Result<(), Stop> {
  let id = item["id"].as_i64().ok_or_else(|| Stop::from("the item carries no number".to_owned()))?;
  let held = job_item(item, &seat.name);
  let assignment = match front
    .posted(
      "/assignments",
      &json!({ "itemId": id, "holderName": holder, "roleName": seat.role, "item": held }),
    )
    .await
  {
    Ok(assignment) => assignment,
    Err(why) => return Err(Stop::of(id, seat, why)),
  };
  let assignment_id = assignment["id"]
    .as_i64()
    .ok_or_else(|| Stop::from("the assignment came back with no number".to_owned()))?;

  match front
    .posted(
      "/jobs",
      &json!({
        "assignmentId": assignment_id,
        "itemId": id,
        "leaseId": lease_id,
        "holderName": holder,
        "item": held,
      }),
    )
    .await
  {
    Ok(_) => Ok(()),
    Err(why) => {
      released(front, assignment_id).await;

      Err(Stop::of(id, seat, why))
    }
  }
}

/// The checkout a launch took up is lent no longer, so its slot and its path stand free for the next launch. Where
/// even that is refused, the fact is said on its own: the lease beneath it is still given back.
async fn released(front: &Arc<Front>, assignment: i64) {
  if let Err(why) = front
    .patched(&format!("/assignments/{assignment}"), &json!({ "state": "released" }))
    .await
  {
    eprintln!(
      "queue: the assignment {assignment} of a launch that never started was not released: {}",
      why.error
    );
  }
}
