//! A further instruction put on an item filed already (docs/api.md, 「assignments and jobs」): its own words
//! rewritten and the words of the send the instruction arrived in added to its conversation, asked of the job service
//! once. The texts a rewrite replaces become one row of the item's history there, answered
//! where no job is launched from, and the save stops nothing that runs: what it leaves to the orderer's judgement
//! is answered with it. An item asked in a room that is not its queue's own takes no words of a send, and a message
//! the call did not name is taken only from the item's own room or one linked to it.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use std::collections::BTreeMap;

use bmo_agency_client::{ConversationPiece, ItemRewriteAsk, ItemRewritten};
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};

use crate::control::item_filings::{asked_words, withheld};
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::outbox::Receiver;
use agency_server::queue::orderer::{ASKED_IN, JobService, own_room_of};

/// Why a rewrite naming none of an item's own words is refused: it would save the item exactly as it stands.
pub fn unsaid(item: i64) -> Refused {
  Refused::new(
    StatusCode::BAD_REQUEST,
    format!(
      "item #{item}'s instruction: name the goal, the background or what was found that it rewrites, or the entries `removing` takes out; naming nothing saves the item as it stands."
    ),
  )
  .with_code("bad-request")
}

fn words_alone(item: i64) -> Refused {
  Refused::new(
    StatusCode::BAD_REQUEST,
    format!(
      "item #{item} was asked in a room other than its queue's, so it takes no words of a conversation: write what \
       the instruction says in `goal` or `background`."
    ),
  )
  .with_code("bad-request")
}

/// Why the run's message the call did not name is left out: it was said in `room`, which is neither the item's own
/// room nor linked to it, or which could not be shown to be. None where it was said in one of the two.
async fn said_elsewhere(vars: &BTreeMap<String, String>, item: &Value, room: i64) -> Option<String> {
  let why = match own_room_of(item) {
    None => "the item names no room of its own".to_owned(),
    Some(own) if own == room => return None,
    Some(own) => match Receiver::of(vars) {
      None => "no receiver is named to read whether its room is linked to the item's".to_owned(),
      Some(receiver) => match receiver.program_room(room).await {
        Ok(Some(linked)) if linked == own => return None,
        Ok(_) => "it was said in a room that is neither the item's nor linked to it".to_owned(),
        Err(why) => format!("whether its room is linked to the item's could not be read: {why}"),
      },
    },
  };

  Some(format!(
    "the message was not added to the item: {why}. Where it is what asked for this instruction, call again with \
     the `goal`, `background` or `found` it changes and its number in `answering`."
  ))
}

fn upstream(why: String) -> Refused {
  Refused::new(StatusCode::BAD_GATEWAY, why).with_code("upstream-failed")
}

/// Why no rewrite can be saved where the deployment names no caller that supervises the work.
fn no_caller(item: i64) -> Refused {
  Refused::new(
    StatusCode::BAD_GATEWAY,
    format!(
      "item #{item}'s instruction waits: no supervisors' token is named to save it — name BMO_JOB_CHAT_TOKEN, or \
       BMO_JOB_CHAT_TOKEN_FILE holding a file that does."
    ),
  )
  .with_code("upstream-failed")
}

/// The job service's refusal of a save, kept as it came: its status, its code and its sentence, since the item
/// stands exactly where it stood and the orderer has the service's own words to work from.
fn refused(status: u16, answered: &Value, item: i64) -> Refused {
  let said = answered["error"].as_str().map_or_else(|| status.to_string(), str::to_owned);
  let refused = Refused::new(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), said);

  match answered["code"].as_str() {
    Some(code) => refused.with_code(code),
    None => refused.with_code("upstream-failed").with_recourse(
      None,
      Some(format!("item #{item} stands as it stood; ask again once the job service answers.")),
    ),
  }
}

/// The body the job service is asked to save with: the words the instruction names and the pieces this send added. A
/// field the instruction leaves out is written nowhere, which is what lets it stand (docs/api.md, 「assignments and
/// jobs」).
pub fn save_of(actor: &str, ask: &ItemRewriteAsk, pieces: &[ConversationPiece]) -> Value {
  let mut body = json!({ "actorName": actor });

  if let Some(goal) = ask.goal.as_deref() {
    body["goal"] = json!(goal);
  }

  if let Some(background) = ask.background.as_deref() {
    body["background"] = json!(background);
  }

  if let Some(found) = ask.found.as_deref() {
    body["found"] = json!(found);
  }

  if !pieces.is_empty() {
    body["conversation"] = json!(pieces);
  }

  if !ask.removing.is_empty() {
    body["removing"] = json!(ask.removing);
  }

  body
}

/// A further instruction on an item, for the supervisor named in the ask.
pub struct RewriteItem;

impl Route for RewriteItem {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/item-rewrites";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: ItemRewriteAsk = serde_json::from_value(call.body().await?).map_err(|why| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's further instruction: {why}"))
        .with_code("bad-request")
    })?;
    let no_words_of_its_own =
      ask.goal.is_none() && ask.background.is_none() && ask.found.is_none() && ask.removing.is_empty();

    if no_words_of_its_own && ask.conversation.is_empty() {
      return Err(unsaid(ask.item_id));
    }

    crate::control::room_bound::item(call.ground(), &ask.agent_name, ask.item_id).await?;

    if let Some(room) = ask.room {
      crate::control::room_bound::filing(call.ground(), &ask.agent_name, Some(room), &Value::Null).await?;
    }

    let vars = call.ground().vars();

    let Some(service) = JobService::of_supervisor(vars) else {
      return Err(no_caller(ask.item_id));
    };
    let unsaved =
      |why: String| upstream(format!("item #{}'s instruction was not saved: {why}", ask.item_id));
    // An item the service holds none of is left to the save to refuse.
    let held = service.item(ask.item_id).await.map_err(unsaved)?;
    let asked_elsewhere = held.as_ref().is_some_and(|item| !item["labels"][ASKED_IN].is_null());

    if asked_elsewhere && no_words_of_its_own {
      return Err(words_alone(ask.item_id));
    }

    // The words of this instruction's send are read before the save is asked, so the item takes them with the
    // rewrite rather than a later reader guessing which send asked for it.
    let unnamed = ask.conversation.is_empty() && !ask.messages.is_empty() && !ask.named;
    let stray = match (held.as_ref(), ask.room) {
      (Some(item), Some(room)) if unnamed && !asked_elsewhere => said_elsewhere(vars, item, room).await,
      _ => None,
    };
    let (pieces, words_refused) = if asked_elsewhere {
      (vec![], withheld(&ask.conversation, &ask.messages))
    } else if stray.is_some() {
      (vec![], stray)
    } else {
      asked_words(vars, &ask.conversation, ask.room, &ask.messages, ask.named).await?
    };

    // An instruction that arrived as room words and whose words could not be read has nothing left to save: the
    // item is left standing and the orderer is told which reading failed.
    if let (Some(why), true) = (words_refused.as_deref(), pieces.is_empty() && no_words_of_its_own) {
      return Err(
        Refused::new(
          StatusCode::BAD_GATEWAY,
          format!("item #{}'s instruction was not saved: {why}", ask.item_id),
        )
        .with_code("upstream-failed"),
      );
    }

    let body = save_of(&ask.agent_name, &ask, &pieces);

    let path = format!("/items/{}/rewrites", ask.item_id);
    let (status, answered) = service.asked(Method::POST, &path, Some(&body)).await.map_err(unsaved)?;

    if !(200..=299).contains(&status) {
      return Err(refused(status, &answered, ask.item_id));
    }

    let goal = agency_server::item_words::goal(&answered).to_owned();
    let owes = fill_marks(&JOB_REVIEW.rewrite_owes, &[("goal", goal.as_str())]);

    let rewritten = ItemRewritten {
      item: ask.item_id,
      title: answered["title"].as_str().unwrap_or_default().to_owned(),
      conversation: serde_json::from_value(answered["conversation"].clone()).unwrap_or_default(),
      background: agency_server::item_words::background(&answered).map(str::to_owned),
      found: agency_server::item_words::found(&answered).map(str::to_owned),
      running_work: answered["runningWork"].as_str().map(str::to_owned),
      words_refused,
      goal,
      owes,
    };

    Ok(answer(StatusCode::OK, serde_json::to_value(rewritten).unwrap_or_default()))
  }
}

agency_server::moved!(RewriteItem {
  id: "createItemRewrites",
  tag: "assignments-and-jobs",
  summary: "Put a further instruction on an item filed already: its background and goal rewritten and the messages the request names added to its conversation, in one save.",
  body: ItemRewriteAsk,
  answers: [200: ItemRewritten],
  codes: ["bad-request", "forbidden", "no-item", "conflict", "upstream-failed"],
});
