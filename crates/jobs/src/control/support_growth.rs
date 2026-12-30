//! A support checkout held for every launch (docs/worker-slots.md, 「A checkout for every launch」): a repository
//! whose base stands on this machine holds a support checkout nothing holds for the item — the one its holder last
//! worked in where that still stands free, else its lowest-numbered one — recording it where it was not, bounded
//! by the machine's room and by nothing else. Which agent carries the job is its launch's to judge.

use axum::http::StatusCode;
use policy::workers::WORKERS;
use sea_orm::TransactionTrait;
use serde_json::Value;
use store::{all, one, run};

use crate::control::work::{held, write_hold};
use crate::queue::take::CODE_ROOM;
use crate::start_room::{self, Held};
use agency_server::control::Refused;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::queue::holds::is_free;
use agency_server::queue::workers::{Worker, support_name, support_worker};
use agency_server::repositories::Repository;

/// How far back a holder's own last checkouts are read for its seat's path. A prompt prefix is warm for minutes,
/// not days, and a holder that worked elsewhere since then takes the lowest free slot as any new seat does.
const LAST_SLOTS: i64 = 12;

/// The hold a support checkout is taken under.
pub(crate) struct Holding<'a> {
  pub item_id: i64,
  pub holder: &'a str,
  pub role: &'a str,
  pub takes: Takes,
}

/// What a support checkout is held for.
pub(crate) enum Takes {
  /// A job of its own, `start_now` where its item is labelled to start now.
  NewJob { start_now: bool },
  /// A loan to a job already running, which adds no job: the machine's count of jobs and the test line do not
  /// hold it back.
  Loan,
}

/// A checkout held: the checkout, and its assignment as the routes answer it.
pub(crate) struct Grown {
  pub checkout: Worker,
  pub assignment: Value,
}

/// What a launch comes to: a checkout held, or none made here, since the repository's base stands on a node.
pub(crate) enum Growth {
  Grown(Box<Grown>),
  Not,
}

// The slot a launch takes of its own repository: the one this holder last worked in where its checkout stands
// free, else the lowest-numbered slot nothing holds. A path belongs to its slot, and the slot's folder stands in
// every agent prompt's prefix, so a seat coming back to the folder it last worked in begins on a prefix the
// engine still holds warm (docs/worker-slots.md, 「A checkout for every launch」).
async fn next_slot<C: sea_orm::ConnectionTrait>(
  db: &C,
  repository: &str,
  holder: &str,
) -> Result<(i64, bool), Refused> {
  let recorded: Vec<i64> = all(
    db,
    r#"SELECT "slot" FROM "support_checkouts" WHERE "repository" = $1"#,
    vec![repository.into()],
  )
  .await?
  .iter()
  .filter_map(|row| row.try_get::<i64>("", "slot").ok())
  .collect();

  let worked = all(
    db,
    r#"SELECT "worker_name" FROM "assignments" WHERE "holder_name" = $1 ORDER BY "id" DESC LIMIT $2"#,
    vec![holder.into(), LAST_SLOTS.into()],
  )
  .await?;

  for row in &worked {
    let Ok(checkout) = row.try_get::<String>("", "worker_name") else { continue };
    let Some(slot) = slot_of(&checkout, repository) else { continue };

    if is_free(db, &checkout).await? {
      return Ok((slot, recorded.contains(&slot)));
    }
  }

  let mut slot = WORKERS.first_support_slot;

  while !is_free(db, &support_name(repository, slot)).await? {
    slot += 1;
  }

  Ok((slot, recorded.contains(&slot)))
}

/// The slot a checkout's name says it is, where it is `repository`'s support checkout of a made slot at all.
fn slot_of(checkout: &str, repository: &str) -> Option<i64> {
  let (base, slot) = checkout.rsplit_once("-w")?;

  (base == repository)
    .then(|| slot.parse::<i64>().ok())
    .flatten()
    .filter(|slot| *slot >= WORKERS.first_support_slot)
}

/// A support checkout of a repository on this machine that nothing holds, recorded where it was not and held for
/// the item; none where the repository's base stands on a node. The holder's own last free slot of the repository
/// comes first, else the lowest-numbered free one. Refused 422 `machine-room-held` where the machine has no room,
/// and for a new job `test-line-held` where the test line holds it, naming each reason, said on the error stream
/// too.
pub(crate) async fn grow(
  ground: &Ground,
  repository: &Repository,
  holding: Holding<'_>,
) -> Result<Growth, Refused> {
  if !repository.grows() {
    return Ok(Growth::Not);
  }

  let db = &ground.db;
  let nodes = ground.peers.machines.as_ref();
  let held_by = match holding.takes {
    Takes::NewJob { start_now } => {
      let line = crate::test_line::read(ground.vars(), &ground.roots.home).await;

      start_room::read(db, nodes, line, now_ms()).await?.held(start_now)
    }
    Takes::Loan => {
      let room = agency_server::watches::machine::loan_room(db, nodes).await?;

      room.held.then(|| Held {
        code: CODE_ROOM,
        reasons: room.reasons.join("; "),
      })
    }
  };

  if let Some(held) = held_by {
    let what = match held.code {
      CODE_ROOM => "the machine is short",
      _ => "the test line is long",
    };
    let error = format!("No checkout of {} is held while {what}: {}", repository.name, held.reasons);

    eprintln!(
      "{}: no support checkout held for item #{}: {}: {error}",
      repository.name, holding.item_id, held.code
    );

    return Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, error).with_code(held.code));
  }

  // The repository's row held for the transaction, so two launches at once never take one slot twice.
  let written = db.begin().await.map_err(|why| Refused::failed(why.to_string()))?;

  one(
    &written,
    r#"SELECT 1 FROM "repositories" WHERE "name" = $1 FOR UPDATE"#,
    vec![repository.name.clone().into()],
  )
  .await?;

  let (slot, recorded) = next_slot(&written, &repository.name, holding.holder).await?;

  // A new slot's folder stands under the data root's workbench, by its name (docs/worker-slots.md, 「Names and
  // places」).
  if !recorded {
    let every = agency_server::repositories::every(&written).await?;
    let path = agency_server::places::job_trees::new_checkout_path(
      &ground.roots.data,
      &support_name(&repository.name, slot),
      repository,
      &every,
    );

    run(
      &written,
      r#"INSERT INTO "support_checkouts" ("repository", "slot", "made_at", "path") VALUES ($1, $2, $3, $4)"#,
      vec![repository.name.clone().into(), slot.into(), now_ms().into(), path.into()],
    )
    .await?;
  }

  let path = one(
    &written,
    r#"SELECT "path" FROM "support_checkouts" WHERE "repository" = $1 AND "slot" = $2"#,
    vec![repository.name.clone().into(), slot.into()],
  )
  .await?
  .and_then(|row| row.try_get::<Option<String>>("", "path").ok().flatten());
  let checkout = support_worker(&Worker::base(repository), slot, path.as_deref());
  let id = write_hold(&written, holding.item_id, holding.holder, &checkout.name, holding.role).await?;

  written.commit().await.map_err(|why| Refused::failed(why.to_string()))?;

  if !recorded {
    println!(
      "{}: support checkout {} made for item #{}",
      repository.name, checkout.name, holding.item_id
    );
  }

  Ok(Growth::Grown(Box::new(Grown {
    checkout,
    assignment: held(ground, id).await?,
  })))
}
