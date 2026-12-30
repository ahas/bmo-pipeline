//! An overrun a supervisor was warned of, closed on what it read of the records (agency's `docs/api.md`, 「A
//! supervisor closes an overrun」): by one the warning was told to or the platform's, once, a fix filed for the
//! same kind and repository not filed again.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{OverrunCloseAsk, OverrunClosed};

use agency_server::control::{Call, Refused, Route, answer};
use agency_server::outbox::Receiver;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::supervisors::{self, Supervisor};

use crate::control::{bad_request, refused, room_bound};
use crate::overruns::{self, Finding, Row};

const DONE: [&str; 5] = ["optimised", "fixed", "told-job", "filed", "left"];
const FILED: &str = "filed";

/// One overrun closed for the supervisor named in the ask.
pub struct CloseOverrun;

fn upstream(why: impl Into<String>) -> Refused {
  refused(StatusCode::BAD_GATEWAY, "upstream-failed", why)
}

fn internal(why: String) -> Refused {
  refused(StatusCode::INTERNAL_SERVER_ERROR, "internal", why)
}

// A finding says something in every part, and names a fix exactly where it filed one.
fn read_well(ask: &OverrunCloseAsk) -> Result<(), Refused> {
  for (field, said) in [("found", &ask.found), ("cause", &ask.cause), ("evidence", &ask.evidence)] {
    if said.trim().is_empty() {
      return Err(bad_request(format!("an overrun's closing: {field} is empty")));
    }
  }

  if !DONE.contains(&ask.done.as_str()) {
    return Err(bad_request(format!("an overrun's closing: done is one of {}", DONE.join(", "))));
  }

  match (ask.done == FILED, ask.fix_item, ask.separate) {
    (true, None, _) => Err(bad_request("an overrun's closing: filed names its item in fixItem")),
    (false, Some(_), _) | (false, _, true) => {
      Err(bad_request("an overrun's closing: fixItem and separate go with filed alone"))
    }
    _ => Ok(()),
  }
}

// Whether the warning reached `supervisor`: named by it, the platform's, or the voice of a room it was told in. A
// supervisor of one room closes only what that room was told.
async fn may_close(ground: &Ground, supervisor: &Supervisor, id: i64) -> Result<bool, Refused> {
  let mut heard = overruns::recipients(&ground.db, id).await.map_err(internal)?;

  if let Some(bound) = supervisor.bound_room {
    heard.retain(|(room, _)| *room == Some(bound));

    if heard.is_empty() {
      return Ok(false);
    }
  }

  let platform = supervisor.serves_platform || supervisor.owner_account.is_none();

  if platform || heard.iter().any(|(_, named)| named.as_deref() == Some(supervisor.name.as_str())) {
    return Ok(true);
  }

  // A notice naming nobody, or one who does not answer its room, is told by the room's voice.
  let Some(receiver) = Receiver::of(ground.vars()) else { return Ok(false) };

  for room in heard.iter().filter_map(|(room, _)| *room) {
    if receiver.voice(room).await.map_err(upstream)? == supervisor.name {
      return Ok(true);
    }
  }

  Ok(false)
}

// A filed fix stands unfinished, and no other is open for the same kind and repository unless the cause differs.
async fn filed_well(ground: &Ground, ask: &OverrunCloseAsk, item: i64, row: &Row) -> Result<(), Refused> {
  let service = JobService::of(ground.vars()).ok_or_else(|| upstream("no job service is named"))?;
  let held = service.item(item).await.map_err(upstream)?;

  if held.is_none_or(|held| overruns::finished(&held)) {
    return Err(bad_request(format!("an overrun's closing: item #{item} does not stand unfinished")));
  }

  room_bound::item(ground, &ask.agent_name, item).await?;

  let open = overruns::open_fixes(&ground.db, &service, row.repository.as_deref(), &row.kinds)
    .await
    .map_err(upstream)?;

  match open.first() {
    Some(standing) if !ask.separate && !open.contains(&item) => Err(refused(
      StatusCode::CONFLICT,
      "fix-already-filed",
      format!(
        "item #{standing} is open to mend the same kind of overrun on this repository; name it in fixItem, or \
         say separate for another cause"
      ),
    )),
    _ => Ok(()),
  }
}

impl Route for CloseOverrun {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/overrun-closings";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: OverrunCloseAsk = serde_json::from_value(call.body().await?)
      .map_err(|why| bad_request(format!("an overrun's closing: {why}")))?;

    read_well(&ask)?;

    let ground = call.ground();
    let id = ask.overrun_id;
    let row = overruns::row(&ground.db, id)
      .await
      .map_err(internal)?
      .ok_or_else(|| refused(StatusCode::NOT_FOUND, "no-overrun", format!("there is no overrun {id}")))?;
    let allowed = match supervisors::named(&ground.db, &ask.agent_name).await? {
      Some(supervisor) => may_close(ground, &supervisor, id).await?,
      None => false,
    };

    if !allowed {
      return Err(refused(
        StatusCode::FORBIDDEN,
        "forbidden",
        format!("overrun {id} was not told to {}", ask.agent_name),
      ));
    }

    let closed_already =
      || refused(StatusCode::CONFLICT, "conflict", format!("overrun {id} is closed already"));

    if row.closed {
      return Err(closed_already());
    }

    if let Some(item) = ask.fix_item {
      filed_well(ground, &ask, item, &row).await?;
    }

    let now = server_base::now_ms();
    let finding = Finding {
      by: &ask.agent_name,
      found: ask.found.trim(),
      cause: ask.cause.trim(),
      done: &ask.done,
      evidence: ask.evidence.trim(),
      fix_item: ask.fix_item,
    };

    if !overruns::close(&ground.db, ground.vars(), id, finding, now).await.map_err(internal)? {
      return Err(closed_already());
    }

    let closed = OverrunClosed {
      overrun_id: id,
      done: ask.done,
      fix_item: ask.fix_item,
      closed_at: now,
    };

    Ok(answer(
      StatusCode::OK,
      serde_json::to_value(closed).map_err(|why| internal(why.to_string()))?,
    ))
  }
}

agency_server::moved!(CloseOverrun {
  id: "createOverrunClosings",
  tag: "assignments-and-jobs",
  summary: "Close an overrun a supervisor was warned of: what it found, the cause, what it did and the evidence.",
  body: OverrunCloseAsk,
  answers: [200: OverrunClosed],
  codes: ["bad-request", "forbidden", "no-overrun", "conflict", "fix-already-filed", "upstream-failed"],
});
