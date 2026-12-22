use super::WAITING_FOR_LABEL;
use super::answers::job_changed;
use super::failures::{Failure, Step};
use super::held_text::{Part, Wait, waits_of};
use super::launch::running;
use super::matching::stage_wait_set;
use crate::queue::stage_waits::StageWait;
use crate::watches::queue_idle::{Open, Standing, WAITING_WHY_LABEL};
use agency_server::control::Front;
use agency_server::queue::orderer::JobService;
use sea_orm::DatabaseConnection;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use store::one;

/// Where the reading of a wait finds the item one of its parts names. A whole look at the queue reads each named
/// item at the job service as it comes to it; one answer of where items stand reads every item its page names in
/// a single call and judges each part from what that call answered, so the page costs one read of a named item
/// however many of its rows wait on it (docs/api.md, 「item states」).
pub enum Named<'a> {
  /// Each named item is read at the job service itself.
  Service(&'a JobService),
  /// Every item the read needs was read at the job service together — or that read failed, which is kept apart
  /// from an answer that holds none of them: a named thing whose read failed is unknown, not gone.
  Gathered(Option<&'a BTreeMap<i64, Value>>),
}

impl Named<'_> {
  /// The item `id` as the job service answers it; none where it holds no such item. An error is a read that could
  /// not be made.
  async fn item(&self, id: i64) -> Result<Option<Value>, String> {
    match self {
      Named::Service(service) => service.item(id).await,
      Named::Gathered(Some(items)) => Ok(items.get(&id).cloned()),
      Named::Gathered(None) => Err("the items the waits named were not read".to_owned()),
    }
  }
}

/// Whether each part of one item's `waiting-for` label has come, in the order the label holds them, for the
/// answer of where the item stands. Each part is judged by this take's own rule and no other: `since` is the
/// moment the item last changed, which is when its wait was given, and the seat whose own ask wrote the labels is
/// read as `named_over` reads it, so a consumer rewrites nothing of that rule. A part the read could not tell
/// comes back none and the rest of the answer stands; a part the grammar does not know names no thing that could
/// come, and a part naming a seat is left untold where that seat's own ask could not be read. A stage's wait
/// carries the seat it was asked at itself, `stage_asked`, which stands in for the item's own ask.
pub async fn parts_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  item: i64,
  parts: &[Part],
  since: i64,
  now: i64,
  stage_asked: Option<&str>,
) -> Vec<Option<bool>> {
  if parts.is_empty() {
    return Vec::new();
  }

  let asked = match stage_asked {
    Some(seat) => Ok(Some(seat.to_owned())),
    None => asked_seat(db, item).await,
  };
  let mut comes = Vec::with_capacity(parts.len());

  for part in parts {
    comes.push(part_come(db, named, part, since, now, &asked).await);
  }

  comes
}

/// Whether one part has come, given the seat whose own ask carried the wait as this item's read of it came back.
async fn part_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  part: &Part,
  since: i64,
  now: i64,
  asked: &Result<Option<String>, String>,
) -> Option<bool> {
  let wait = part.wait.as_ref()?;

  match (wait, asked) {
    // Whether this is the seat the wait was asked by is what tells its own rule from the plain one, so a part
    // naming a seat is left untold where that seat could not be read.
    (Wait::Seat(_), Err(_)) => None,
    (wait, Ok(asked)) => wait_come(db, named, wait, since, now, asked.as_deref(), None).await.ok(),
    (wait, Err(_)) => wait_come(db, named, wait, since, now, None, None).await.ok(),
  }
}

/// Whether one named thing has come — or can never come any more, which ends the wait the same way, so no item
/// waits for a thing that will not happen. `asked` names the seat whose own ask carries the wait, where one does:
/// a seat asking with its own name asks to finish the job it holds first, so for it the wait has come only when no
/// job of its own stands any more — a seat that is free to take a job today and one at work on a resting job both
/// read as free to a plain seat-freeness check, which would refuse the answer as it is given and let it go at the
/// next look (docs/agent-control.md, 「A seat a wait names itself asks for nothing」). A wait naming another seat
/// keeps the plain reading: it waits for that seat to free, and any seat may take the item once it has. `named`
/// is where a part naming an item reads it, `except` a job not counted among the jobs of a seat, and a read that could not be made is not the named thing gone.
pub(super) async fn wait_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  part: &Wait,
  since: i64,
  now: i64,
  asked: Option<&str>,
  except: Option<i64>,
) -> Result<bool, String> {
  match part {
    Wait::At(at) => Ok(*at <= now),
    Wait::Seat(seat) if asked.is_some_and(|asker| asker == seat.as_str()) => {
      Ok(!seat_job_standing(db, seat, except).await?)
    }
    Wait::Seat(seat) => {
      let Some(held) = agency_server::role_agents::named(db, seat).await.map_err(|why| why.detail)? else {
        return Ok(true);
      };

      Ok(
        !held.enabled
          || agency_server::agent_capacity::carried(db, Some(seat))
            .await
            .map(|carries| carries.takes_more(seat))
            .unwrap_or(true),
      )
    }
    Wait::ItemEnd(id) => Ok(match named.item(*id).await?.as_ref() {
      None => true,
      Some(item) if ended(item) => true,
      Some(_) => job_ended(db, *id, since).await?,
    }),
    Wait::ItemDeploy(id) => {
      let Some(item) = named.item(*id).await? else { return Ok(true) };

      // Done, its close went live (or it had nothing to put live). Dropped, it can never go live: the wait ends
      // the same way. Merged and still waiting for its batch deployment, it has not gone live yet, and an open
      // item whose close waits for the batch has not either. Any other state, it has not come to its close at all.
      Ok(
        matches!(item["state"].as_str(), Some("done") | Some("dropped"))
          || (item["state"] == "merged" && !awaiting_deploy(&item)),
      )
    }
  }
}

/// Whether a job of `seat` stands: one of its rows is `starting`, `running` or `reviewing`, read by the seat name
/// the job carries, which is not the checkout the job runs in.
async fn seat_job_standing(
  db: &DatabaseConnection,
  seat: &str,
  except: Option<i64>,
) -> Result<bool, String> {
  crate::job_rows::agent_at_work(db, seat, except).await.map_err(|why| why.detail)
}

/// The seat whose ask carried out with a `wait` stands behind `item`'s waits now: the agent of the last such ask,
/// which is what wrote its two labels. None where no ask of the item was answered with a wait — a wait written by
/// hand reads as one naming only things outside the seat.
async fn asked_seat(db: &DatabaseConnection, item: i64) -> Result<Option<String>, String> {
  Ok(
    one(
      db,
      r#"SELECT "agent" FROM "queue_asks"
         WHERE "item_id" = $1 AND "outcome" = 'waiting' ORDER BY "id" DESC LIMIT 1"#,
      vec![item.into()],
    )
    .await
    .map_err(|why| why.detail)?
    .and_then(|row| row.try_get::<String>("", "agent").ok()),
  )
}

/// Whether the item stands at an end: `done`, `dropped` or `merged`.
fn ended(item: &Value) -> bool {
  matches!(item["state"].as_str(), Some("done") | Some("dropped") | Some("merged"))
}

/// Whether the item's work is over the other way its `end` comes: a job of it ended at or after `since`, and no
/// job of it stands open. `since` is the moment its wait was given where the standing asks whether the wait has
/// filled, and the moment the answer is taken where the answer asks whether what it named has come already. A job
/// that ended before that moment is no end of work nobody had yet asked anybody to wait for, and a job still open
/// is no end at all however many of its item's earlier runs closed: a job handed to another session or relaunched
/// goes on working, and a wait for the item's work waits with it.
async fn job_ended(db: &DatabaseConnection, item: i64, since: i64) -> Result<bool, String> {
  crate::job_rows::item_jobs_ended(db, item, since).await.map_err(|why| why.detail)
}

/// Whether a merged item's commit still waits for its repository's batch deployment.
fn awaiting_deploy(item: &Value) -> bool {
  crate::watches::queue_idle::merged_awaiting_deploy(item)
}

/// The waits that have come to an end, their two labels taken off their items: an item every named thing has come
/// for, or one whose wait named nothing and has seen a job of its repository or of the seat its `agent` label
/// names end since the item last changed. A `waiting-why` written by hand with nothing named reads the same way.
/// One item the service would not answer for is left standing with the sentence of why under its number and the
/// rest go on: a queue that cannot work one item still works every other, and the failed one says so on its own
/// row (docs/agent-control.md, 「A take that cannot work an item says so」).
pub(super) async fn ends_over(
  db: &DatabaseConnection,
  service: &JobService,
  standing: &Standing,
  now: i64,
) -> (Vec<i64>, BTreeMap<i64, Failure>) {
  let mut over = Vec::new();
  let mut failed = BTreeMap::new();

  for item in standing.open.iter().filter(|item| item.waiting_why.is_some()) {
    let comes = match item.waiting_for.is_empty() {
      true => running(db, item.assignee.as_deref(), item.agent.as_deref(), Some(item.changed_at), None)
        .await
        .map_err(|why| format!("its wait could not be read: {why}")),
      false => named_over(db, service, item, now)
        .await
        .map_err(|why| format!("its wait could not be read: {why}")),
    };

    match comes {
      Ok(false) => {}
      Ok(true) => {
        let cleared = service
          .merge_labels(&[item.id], &[(WAITING_WHY_LABEL, None), (WAITING_FOR_LABEL, None)])
          .await;

        match cleared {
          Ok(()) => over.push(item.id),
          Err(why) => {
            failed.insert(
              item.id,
              Failure::of(Step::Wait, format!("its wait would not come off the item: {why}")),
            );
          }
        }
      }
      Err(why) => {
        failed.insert(item.id, Failure::of(Step::Wait, why));
      }
    }
  }

  (over, failed)
}

/// The stage waits answered `wait` whose wait has come, taken off their records so the same look asks about them
/// again: a stage every thing its answer named has come for, or one whose answer named nothing and has seen a job
/// of its repository other than its own end since the answer. A wait whose reading failed is left standing, with
/// the sentence of why under its job's number. Each stage is judged by the rule an item's wait is (`wait_come`),
/// from the moment it was answered and by the seat that was asked, its own job not counted.
pub(super) async fn stages_over(
  db: &DatabaseConnection,
  front: &Arc<Front>,
  service: &JobService,
  waits: &mut [StageWait],
  now: i64,
) -> BTreeMap<i64, Failure> {
  let mut failed = BTreeMap::new();

  for wait in waits.iter_mut() {
    let (Some(_), Some(since)) = (&wait.why, wait.waited_at) else { continue };

    match stage_come(db, service, wait, since, now).await {
      Ok(false) => {}
      Ok(true) => {
        let cleared = stage_wait_set(db, wait.job, &wait.key, |current| {
          current.waited_at = None;
          current.why = None;
          current.waiting_for = None;
          current.asked = None;
        })
        .await;

        match cleared {
          Ok(()) => {
            wait.waited_at = None;
            wait.why = None;
            wait.waiting_for = None;
            wait.asked = None;
            println!(
              "queue: the {} stage of Job#{} has waited for what its answer named, and is asked about again",
              wait.key, wait.item
            );
            job_changed(front, wait.job).await;
          }
          Err(why) => {
            failed.insert(
              wait.item,
              Failure::of(Step::Wait, format!("its stage wait would not be taken off: {why}")),
            );
          }
        }
      }
      Err(why) => {
        failed
          .insert(wait.item, Failure::of(Step::Wait, format!("its stage wait could not be read: {why}")));
      }
    }
  }

  failed
}

/// Whether what one stage's answer named has come.
async fn stage_come(
  db: &DatabaseConnection,
  service: &JobService,
  wait: &StageWait,
  since: i64,
  now: i64,
) -> Result<bool, String> {
  let named = waits_of(wait.waiting_for.as_deref().unwrap_or_default());

  if named.is_empty() {
    let repository = service
      .item(wait.item)
      .await?
      .and_then(|item| item["assigneeName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned));

    return running(db, repository.as_deref(), None, Some(since), Some(wait.job)).await;
  }

  let at_service = Named::Service(service);

  for part in &named {
    if !wait_come(db, &at_service, part, since, now, wait.asked.as_deref(), Some(wait.job)).await? {
      return Ok(false);
    }
  }

  Ok(true)
}

/// Whether every thing one item's answer named has come. Its wait was given when its `waiting-why` label went onto
/// it, which was the item's last change then, so that is the moment its own jobs are read from.
async fn named_over(
  db: &DatabaseConnection,
  service: &JobService,
  item: &Open,
  now: i64,
) -> Result<bool, String> {
  let asked = asked_seat(db, item.id).await?;
  let at_service = Named::Service(service);

  for part in &item.waiting_for {
    if !wait_come(db, &at_service, part, item.changed_at, now, asked.as_deref(), None).await? {
      return Ok(false);
    }
  }

  Ok(true)
}
