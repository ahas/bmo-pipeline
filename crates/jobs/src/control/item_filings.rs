//! An item a supervisor files (docs/api.md, 「assignments and jobs」): raised in the job service under the room it
//! was asked in, or in the queue the room's owner answers (「Hook points」), for the account the supervisor is
//! filed under and as that person's own raise, labelled with its filer where that is a supervisor, and carrying
//! the words that asked for it as the item's own conversation. The room asked in is the one the receiver says
//! holds the messages the filing names, so what the item says of where it was asked, who asked and in what words
//! is agency's record and none of it the model's to write. The model
//! writes the item's goal and, where it says them, its background and what it found, and never a `brief`; the
//! repository it names goes where a launch reads it, the item's `assigneeName`. An item a queue's owner places
//! from a room that is not the queue's own takes none of that room's words, and its `asked-in` label names the room;
//! its `told-in` label names it too where who asked cannot see the queue's room.
//! One request is filed once: an item's `asked-messages` and `asked-session` labels say what asked for it and who
//! filed it, and a filing that an unfinished item of the same supervisor answers already is refused.

use policy::machine_room::MACHINE_ROOM;
use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{ConversationPiece, ItemFiled, ItemFilingAsk};
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};

use agency_server::control::{Call, Refused, Route, answer};
use agency_server::places::Ground;
use agency_server::queue::orderer::{
  ASKED_IN, JobService, ORDERED_BY, SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE, TOLD_IN,
};
use agency_server::queue::room_queue::{RoomPlace, RoomQueue, RoomQueueAnswer, RoomQueueAsk};
use peers::named::address;
use peers::named::service_credential;
use peers::named::token;
use server_base::repositories::named_by;

use crate::control::work::{given_plan_of, launched_pipeline};
use crate::given_plan::PLAN_LABEL;

/// The label naming the account whose supervisor filed the item, agency's alone.
pub const ACCOUNT: &str = "account";

/// The label naming the room an item was asked in and the messages it answers, `<room>:<number>,…`; the filing
/// route's alone.
pub const ASKED_MESSAGES: &str = "asked-messages";

/// The label naming who asked for an item placed in an owner's queue, `<name> (<chat service>)`, several joined by
/// `, `; the filing route's alone.
const ASKED_BY: &str = "asked-by";

const NAME_MOST: usize = 64;

/// The label naming the session that filed the item; the filing route's alone.
pub const ASKED_SESSION: &str = "asked-session";

/// How long an item another session filed stands for a filing that names no message.
const SAME_WORK_MS: i64 = 2 * 60 * 60 * 1000;

/// How long the job service is waited on while the filing lock is held.
const JOB_WAIT: Duration = Duration::from_secs(30);

/// Held from the reading of the unfinished items until the new one is raised, so two filings of one request do
/// not both find it unfiled.
static FILING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Why the words named are left out of an item whose queue and scope are another room's than it was asked in,
/// whose readers are not that room's members; none where none were named.
pub(crate) fn withheld(named: &[ConversationPiece], messages: &[i64]) -> Option<String> {
  (!named.is_empty() || !messages.is_empty()).then(|| {
    "the item is in a queue other than that of the room it was asked in, so it takes none of that room's words: \
     write what the work needs of them in `goal` or `background`"
      .to_owned()
  })
}

/// A name the ask gives, trimmed; none where it is left out or blank.
fn given(name: Option<&String>) -> Option<&str> {
  name.map(|name| name.trim()).filter(|name| !name.is_empty())
}

/// Where the item goes: the repository the ask names, which a launch reads as the item's `assigneeName`, else
/// the assignee it names; none for host work. An ask naming an assignee other than its repository is refused.
pub fn assignee_of(ask: &ItemFilingAsk) -> Result<Option<&str>, String> {
  match (given(ask.repository.as_ref()), given(ask.assignee_name.as_ref())) {
    (Some(repository), Some(assignee)) if assignee != repository => {
      Err(format!("assigneeName {assignee} is not the repository {repository} the item names"))
    }
    (Some(repository), _) => Ok(Some(repository)),
    (None, assignee) => Ok(assignee),
  }
}

/// The item the job service is asked to raise: the ask as it came with its own words — the goal, the background
/// where it names one, and `conversation` as the caller or the send's messages gave them — its queue the `place`
/// the room's owner answered or the ask's own, and its scope that place's or `asked`, the room it was asked in,
/// left out where neither gives one; its `account`, `ordered-by`, `asked-in` and `told-in` labels agency's alone,
/// `asked-in` naming `asked` where the place says the item went elsewhere, `told-in` naming it where the place says who
/// asked cannot see the queue's room, and its `assigneeName` the repository it names. A
/// `brief` is written nowhere: an item raised from now holds three texts of its own, and the words that asked for
/// it are the conversation, not a summary of them (`docs/api.md`, 「assignments and jobs」). `ordered-by` is the asking agent's name; the route takes it off where that agent is no supervisor.
pub fn item_of(
  ask: &ItemFilingAsk,
  asked: Option<i64>,
  conversation: &[ConversationPiece],
  place: Option<&RoomPlace>,
) -> Result<Value, String> {
  let assignee = assignee_of(ask)?;
  let mut labels: BTreeMap<String, String> = ask
    .labels
    .iter()
    .filter(|(key, _)| {
      !matches!(
        key.as_str(),
        ACCOUNT | ORDERED_BY | ASKED_BY | ASKED_IN | TOLD_IN | ASKED_MESSAGES | ASKED_SESSION
      )
    })
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();

  let agent = ask.agent_name.trim();

  if !agent.is_empty() {
    labels.insert(ORDERED_BY.to_owned(), agent.to_owned());
  }

  if let Some(room) = asked
    && place.is_some_and(|place| place.placed.is_some())
  {
    labels.insert(ASKED_IN.to_owned(), room.to_string());
  }

  if let Some(room) = asked
    && place.is_some_and(|place| place.told_where_asked)
  {
    labels.insert(TOLD_IN.to_owned(), room.to_string());
  }

  if let Some(room) = asked {
    let numbers = ask.messages.iter().map(i64::to_string).collect::<Vec<_>>().join(",");

    labels.insert(ASKED_MESSAGES.to_owned(), format!("{room}:{numbers}"));
  }

  if let Some(session) = given(ask.session.as_ref()) {
    labels.insert(ASKED_SESSION.to_owned(), session.to_owned());
  }

  let mut item = json!({
    "title": ask.title,
    "goal": ask.goal,
    "queueName": place.map_or(&ask.queue_name, |place| &place.queue_name),
    "labels": labels,
  });

  if let Some(scope) = place.map(|place| place.scope.clone()).or_else(|| asked.map(|room| room.to_string()))
  {
    item["scope"] = Value::from(scope);
  }

  for (field, value) in [
    ("priority", ask.priority.map(Value::from)),
    ("assigneeName", assignee.map(Value::from)),
    ("requesterName", ask.requester_name.clone().map(Value::from)),
  ] {
    if let Some(value) = value {
      item[field] = value;
    }
  }

  if let Some(background) = ask.background.as_deref().map(str::trim).filter(|said| !said.is_empty()) {
    item["background"] = json!(background);
  }

  if let Some(found) = ask.found.as_deref().map(str::trim).filter(|said| !said.is_empty()) {
    item["found"] = json!(found);
  }

  if !conversation.is_empty() {
    item["conversation"] = json!(conversation);
  }

  Ok(item)
}

// Settles the labels of `item` its asking decides: `ordered-by` off where the filer is no supervisor, since the job
// service takes no other name there, and `asked-by` where an owner's queue takes an item asked in `room`. `senders`
// are those already read with the words, none where the words were not read.
async fn label_asking(
  vars: &BTreeMap<String, String>,
  ask: &ItemFilingAsk,
  room: Option<i64>,
  senders: Option<Vec<String>>,
  by_supervisor: bool,
  item: &mut Value,
) {
  if !by_supervisor && let Some(labels) = item["labels"].as_object_mut() {
    labels.remove(ORDERED_BY);
  }

  let Some(room) = room else { return };
  let senders = match senders {
    Some(senders) => senders,
    None => senders_of(vars, room, &ask.messages).await,
  };
  let mut askers: Vec<&str> = vec![];

  for sender in &senders {
    if !askers.contains(&sender.as_str()) {
      askers.push(sender);
    }
  }

  if !askers.is_empty() {
    item["labels"][ASKED_BY] = Value::from(askers.join(", "));
  }
}

// Who sent the messages, as the receiver keeps them. One that cannot be read is said in the log and passed over,
// since the item is filed either way.
async fn senders_of(vars: &BTreeMap<String, String>, room: i64, messages: &[i64]) -> Vec<String> {
  let Some(receiver) = agency_server::outbox::Receiver::of(vars) else {
    return vec![];
  };
  let mut numbers = messages.to_vec();
  let mut senders = vec![];

  numbers.sort_unstable();

  for number in numbers {
    match receiver.message(room, number).await {
      Ok(Some(message)) => senders.push(asker(&message)),
      Ok(None) => {}
      Err(why) => eprintln!("an item's filing: who sent message {number} could not be read: {why}"),
    }
  }

  senders
}

fn asker(message: &Value) -> String {
  let field = |name: &str| message[name].as_str().map(plain).filter(|said| !said.is_empty());
  let name = field("agentName")
    .or_else(|| field("senderName"))
    .unwrap_or_else(|| "someone".to_owned());

  match field("via") {
    Some(service) => format!("{name} ({service})"),
    None => name,
  }
}

// A name is a stranger's text: kept to one short line, without what could hide, reorder or split the label's value.
fn plain(text: &str) -> String {
  let kept: String = text
    .chars()
    .map(|c| if c.is_control() { ' ' } else { c })
    .filter(|c| {
      !matches!(c, ',' | '(' | ')' | '\u{00ad}' | '\u{061c}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}')
        && !matches!(c, '\u{2060}'..='\u{2069}' | '\u{feff}')
    })
    .collect();
  let line = kept.split_whitespace().collect::<Vec<_>>().join(" ");

  line.chars().take(NAME_MOST).collect::<String>().trim_end().to_owned()
}

// The room and message numbers an item's `asked-messages` label names; none where it carries none.
pub(crate) fn asked_of(item: &Value) -> Option<(i64, Vec<i64>)> {
  let (room, numbers) = item["labels"][ASKED_MESSAGES].as_str()?.split_once(':')?;

  Some((
    room.parse().ok()?,
    numbers.split(',').filter_map(|number| number.parse().ok()).collect(),
  ))
}

/// The item among the unfinished `open` ones that holds the request `ask` files as `item`: one of the room
/// `asked` answering a message the ask answers, or, for an ask answering none, one another session filed within
/// the last two hours, as a session opened on a talk's summary or a handoff would file it again: for that room,
/// or, asked in no room, in the same queue for the same assignee.
pub fn filed_already<'a>(
  ask: &ItemFilingAsk,
  asked: Option<i64>,
  item: &Value,
  open: &'a [Value],
  now: i64,
) -> Option<&'a Value> {
  let handed_on = |held: &Value| {
    let theirs = held["labels"][ASKED_SESSION].as_str();

    given(ask.session.as_ref()).zip(theirs).is_some_and(|(mine, theirs)| mine != theirs)
      && held["createdAt"].as_i64().is_some_and(|at| now - at < SAME_WORK_MS)
  };

  open.iter().find(|held| {
    let Some(room) = asked else {
      return ["queueName", "assigneeName"].iter().all(|field| held[field] == item[field])
        && handed_on(held);
    };
    let Some((_, numbers)) = asked_of(held).filter(|(asked_in, _)| *asked_in == room) else {
      return false;
    };

    if !ask.messages.is_empty() {
      return ask.messages.iter().any(|number| numbers.contains(number));
    }

    handed_on(held)
  })
}

// The refusal of a filing `held` answers already; its sentence carries the whole of what the filer does next, the
// one field every caller is handed.
fn already_filed(held: &Value, ask: &ItemFilingAsk, asked: Option<i64>) -> Refused {
  let id = held["id"].as_i64().unwrap_or_default();
  let title = held["title"].as_str().unwrap_or_default();
  let why = match asked {
    _ if !ask.messages.is_empty() => "it was filed for a message this call answers",
    Some(_) => "another session filed it for this room within the last two hours",
    None => "another session filed it in this queue for the same repository within the last two hours",
  };

  Refused::new(
    StatusCode::CONFLICT,
    format!(
      "nothing was filed: item #{id} \"{title}\" stands unfinished and {why}. Where it is this work, leave it, or \
       put what it lacks on it with `rewrite_item`; where this is other work, file again with `separate` true."
    ),
  )
  .with_code("already-filed")
}

/// The room the item was asked in: where the filing names messages or `askedIn`, the one the receiver says holds
/// them for the supervisor, the turn's room being no guess at it; else none, save for a supervisor bound to one
/// room, which files for `bound_room`.
async fn asked_room(
  vars: &BTreeMap<String, String>,
  ask: &ItemFilingAsk,
  bound_room: Option<i64>,
) -> Result<Option<i64>, Refused> {
  if ask.messages.is_empty() && ask.asked_in.is_none() {
    return Ok(bound_room);
  }

  let unread = |why: String| {
    Refused::new(
      StatusCode::BAD_GATEWAY,
      format!("nothing was filed: the room it was asked in could not be read: {why}"),
    )
    .with_code("upstream-failed")
  };
  let receiver = agency_server::outbox::Receiver::of(vars).ok_or_else(|| {
    unread("no receiver is named — set BMO_RECEIVER_URL and BMO_RECEIVER_TOKEN".to_owned())
  })?;
  let rooms = receiver
    .asked_rooms(
      ask.agent_name.trim(),
      &ask.messages,
      ask.room,
      given(ask.session.as_ref()),
      ask.asked_in,
    )
    .await
    .map_err(unread)?;

  if let [room] = rooms[..] {
    return Ok(Some(room));
  }

  let listed = |numbers: &[i64]| numbers.iter().map(i64::to_string).collect::<Vec<_>>().join(", ");
  let messages = listed(&ask.messages);
  let (code, why) = match ask.asked_in {
    _ if !rooms.is_empty() => (
      "room-ambiguous",
      format!(
        "several rooms fit message {messages}: {}. Name in `askedIn` the one it was asked in.",
        listed(&rooms)
      ),
    ),
    Some(room) if ask.messages.is_empty() => (
      "unknown-room",
      format!(
        "`askedIn` names {room}, a room you do not answer. Name the number at the head of a line \
         (`[chat:<number>]`), or leave `askedIn` out."
      ),
    ),
    _ => (
      "unknown-message",
      format!(
        "no room{} holds every message {messages}. Name in `answering` numbers standing at the head of lines of \
         one room, or set `answersNone` where the item answers none.",
        ask.asked_in.map(|room| format!(" {room}")).unwrap_or_default()
      ),
    ),
  };

  Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("nothing was filed: {why}")).with_code(code))
}

/// The label passes the limits on new work, so no job labels what it files (docs/api.md, 「assignments and jobs」).
fn start_label_allowed(by_supervisor: bool, labels: &Value, agent: &str) -> Result<(), Refused> {
  if by_supervisor || !crate::start_room::start_now(labels) {
    return Ok(());
  }

  let said = format!(
    "the label {} is a supervisor's to set, and {agent} is none",
    MACHINE_ROOM.start_now.label
  );

  Err(Refused::new(StatusCode::FORBIDDEN, said).with_code("start-now-supervisors"))
}

// What the queue's owner answers for a filing: a place, or none where no owner's queue is the item's.
async fn queue_place(ground: &Ground, asked: RoomQueueAsk) -> Result<Option<RoomPlace>, Refused> {
  match ground.hooks.ask::<RoomQueue>(asked).await {
    RoomQueueAnswer::Place(place) => Ok(Some(place)),
    RoomQueueAnswer::Nowhere => Ok(None),
    RoomQueueAnswer::Declined(declined) => Err(
      Refused::new(StatusCode::UNPROCESSABLE_ENTITY, declined.error)
        .with_code(declined.code)
        .with_recourse(None, declined.next),
    ),
    RoomQueueAnswer::Unanswered => Err(
      Refused::new(StatusCode::BAD_GATEWAY, "the room's owner did not answer which queue the item goes to")
        .with_code("upstream-failed"),
    ),
  }
}

// Refuses work asked in no room that names neither a repository nor a project, filed from a turn in a room whose
// owner has a queue: nothing says whose it is, and filed as asked it would silently leave that queue.
async fn project_unnamed(ground: &Ground, asked: RoomQueueAsk) -> Result<(), Refused> {
  let turn = RoomQueueAsk {
    room: asked.turn_room,
    ..asked
  };

  match ground.hooks.ask::<RoomQueue>(turn).await {
    RoomQueueAnswer::Nowhere => Ok(()),
    RoomQueueAnswer::Place(_) | RoomQueueAnswer::Declined(_) => Err(
      Refused::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "nothing was filed: it was asked in no room and names no repository, so nothing says it is this room's \
         project's work. Name `project` and file again: the project's id, or `none` where the work is no \
         project's.",
      )
      .with_code("project-unnamed"),
    ),
    RoomQueueAnswer::Unanswered => Err(
      Refused::new(
        StatusCode::BAD_GATEWAY,
        "the room's owner did not answer which queue the item goes to",
      )
      .with_code("upstream-failed"),
    ),
  }
}

// The unfinished items the supervisor `agent` filed, every page of them.
async fn unfinished_of(vars: &BTreeMap<String, String>, agent: &str) -> Result<Vec<Value>, String> {
  let service = JobService::of_supervisor(vars)
    .or_else(|| JobService::of(vars))
    .ok_or_else(|| "no job service is named".to_owned())?;
  let label = format!("{ORDERED_BY}={agent}");
  let query = [("label", label.as_str()), ("state", "draft,open,leased,held")];

  tokio::time::timeout(JOB_WAIT, service.every_page("/items", &query))
    .await
    .map_err(|_| "the job service did not answer in time".to_owned())?
}

/// Why a filing naming an item's one older text is refused, and what the filer writes instead: nothing writes a
/// `brief` any more, so the words go where the item keeps them — its goal, its background, its conversation.
pub fn refuse_brief(named: bool) -> Option<Refused> {
  named.then(|| {
    Refused::new(
      StatusCode::BAD_REQUEST,
      "an item's filing names a `brief`, which nothing writes any more: an item says what its work is to reach in \
       `goal`, what stands around it in `background`, and the words it was asked in stand in `conversation`, which \
       agency writes from this send".to_owned(),
    )
    .with_code("bad-request")
    .with_recourse(None, Some("File `goal` (and `background` where the goal cannot hold it all).".to_owned()))
  })
}

/// The words an item was asked in, as the send that asked said them.
///
/// Pieces the caller names stand as it gave them. Left to agency, the messages the ask names are read from the
/// receiver in the room it names, in the order they were numbered, each piece its message's number, its speaker,
/// the moment it was said and its words as said; an agent's own answer is copied under the name it is archived
/// under, and a message whose words the record cleared carries no piece. A number the call named that the room
/// does not hold is refused 422 `unknown-message`; one the run held and the call did not name is passed over.
/// Where the ask names no room or no
/// messages, or the receiver gave nothing to read them at, the pieces come back empty, with the sentence saying
/// which it was where the reading failed: the item is filed either way, and its filer is told
/// (`docs/api.md`, 「assignments and jobs」).
pub async fn asked_words(
  vars: &BTreeMap<String, String>,
  handed: &[ConversationPiece],
  room: Option<i64>,
  messages: &[i64],
  named: bool,
) -> Result<(Vec<ConversationPiece>, Option<String>), Refused> {
  let (pieces, refused, _) = words_and_senders(vars, handed, room, messages, named).await?;

  Ok((pieces, refused))
}

// As `asked_words`, with who sent the messages where they were read, none where they were not.
async fn words_and_senders(
  vars: &BTreeMap<String, String>,
  handed: &[ConversationPiece],
  room: Option<i64>,
  messages: &[i64],
  named: bool,
) -> Result<(Vec<ConversationPiece>, Option<String>, Option<Vec<String>>), Refused> {
  if !handed.is_empty() {
    return Ok((handed.to_vec(), None, None));
  }

  let Some(room) = room.filter(|_| !messages.is_empty()) else {
    return Ok((vec![], None, None));
  };

  let Some(receiver) = agency_server::outbox::Receiver::of(vars) else {
    return Ok((
      vec![],
      Some("no receiver is named to read the send's messages from — set BMO_RECEIVER_URL and BMO_RECEIVER_TOKEN".to_owned()),
      None,
    ));
  };

  let mut numbers = messages.to_vec();

  numbers.sort_unstable();

  let mut pieces = Vec::new();
  let mut missed = Vec::new();
  let mut unknown = Vec::new();
  let mut senders = Vec::new();

  for number in numbers {
    match receiver.message(room, number).await {
      Ok(Some(message)) => {
        senders.push(asker(&message));

        if let Some(said) = piece(&message) {
          pieces.push(ConversationPiece {
            message_id: Some(number),
            ..said
          });
        }
      }
      Ok(None) if named => unknown.push(number.to_string()),
      Ok(None) => continue,
      Err(why) => missed.push(format!("{number}: {why}")),
    }
  }

  if !unknown.is_empty() {
    return Err(
      Refused::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        format!(
          "nothing was written: the room {room} holds no message {}. Name in `answering` only the numbers standing \
           at the head of lines of this room.",
          unknown.join(", ")
        ),
      )
      .with_code("unknown-message"),
    );
  }

  if missed.is_empty() {
    return Ok((pieces, None, Some(senders)));
  }

  let said = format!("the send's messages were not all read: {}", missed.join("; "));

  Ok((pieces, Some(said), Some(senders)))
}

// One message of a room as a conversation piece: its speaker (the agent whose own answer the receiver archived,
// else the sender as the room knows them), the moment it was said and its words. None where it carries no words.
fn piece(message: &Value) -> Option<ConversationPiece> {
  let text = message["text"].as_str().map(str::trim).filter(|said| !said.is_empty())?;

  Some(ConversationPiece {
    message_id: None,
    speaker_name: message["agentName"]
      .as_str()
      .or_else(|| message["senderName"].as_str())
      .unwrap_or("someone")
      .to_owned(),
    at: message["sentAt"].as_i64(),
    text: text.to_owned(),
  })
}

/// The item for the account the filing supervisor is filed under, where it is filed under one: the job
/// service's `account`, whose owner relation it writes, and the label of the same name; an item of a
/// supervisor of the platform's carries neither.
pub fn with_account(mut item: Value, account: Option<i64>) -> Value {
  if let Some(account) = account {
    item["account"] = Value::from(account);
    item["labels"][ACCOUNT] = Value::from(account.to_string());
  }

  item
}

/// What a filing or a launch whose model has no candidate is answered with (docs/repositories.md, 「An agent an
/// item names」): where agents of the role run the model and none is one the launch of `account` may take, each of
/// them with why; else that no agent of the role runs it.
pub async fn no_candidate(
  ground: &Ground,
  item: &str,
  role: &str,
  model: &str,
  account: Option<i64>,
  place: &str,
) -> Result<String, Refused> {
  let agents = agency_server::role_agents::listing(&ground.db, role).await?;
  let untaken = agency_server::role_agents::untaken(ground, role, model, account, place).await?;
  let wording = if untaken.is_empty() {
    &JOB_REVIEW.no_candidate
  } else {
    &JOB_REVIEW.no_candidate_untaken
  };
  let sentence = fill_marks(
    wording,
    &[
      ("item", item),
      ("model", model),
      ("role", role),
      ("agents", &agents),
      ("untaken", &untaken),
    ],
  );

  Ok(sentence)
}

/// One item filed for the supervisor named in the ask.
pub struct FileItem;

impl Route for FileItem {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/item-filings";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: ItemFilingAsk = serde_json::from_value(call.body().await?).map_err(|why| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's filing: {why}")).with_code("bad-request")
    })?;

    if let Some(refused) = refuse_brief(ask.brief.is_some()) {
      return Err(refused);
    }

    let labels = serde_json::to_value(&ask.labels).unwrap_or_default();

    crate::control::room_bound::filing(call.ground(), &ask.agent_name, ask.room, &labels).await?;

    let unfit = |why: String| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's filing: {why}")).with_code("bad-request")
    };
    let project = given(ask.project.as_ref());
    let goes_to = assignee_of(&ask).map_err(unfit)?;

    if let Some(repository) = given(ask.repository.as_ref())
      && server_base::repositories::named(&call.ground().db, repository).await?.is_none()
    {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no repository is named {repository}"))
          .with_code("unknown-repository"),
      );
    }

    // The repositories a change reaching several is lent at its launch, each one the store holds and no more than
    // one job's bound of checkouts (docs/api.md, 「assignments and jobs」).
    let lent = server_base::repositories::named_repositories(&labels);
    let own = given(ask.repository.as_ref());

    for name in &lent {
      if server_base::repositories::named(&call.ground().db, name).await?.is_none() {
        return Err(
          Refused::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("no repository is named {name}, in repositories"),
          )
          .with_code("unknown-repository"),
        );
      }
    }

    let checkouts = lent.iter().filter(|name| Some(name.as_str()) != own).count() + 1;

    // A supervisor files work on the repositories of its own account alone, and a supervisor of the platform's side
    // on the platform's (docs/api.md, 「assignments and jobs」).
    let supervisor = agency_server::supervisors::named(&call.ground().db, &ask.agent_name).await?;
    let account = supervisor.as_ref().and_then(|supervisor| supervisor.owner_account);

    start_label_allowed(supervisor.is_some(), &labels, &ask.agent_name)?;

    for name in goes_to.into_iter().chain(lent.iter().map(String::as_str)) {
      agency_server::access::works_on(call.ground(), account, name).await?;
    }

    if !lent.is_empty() && checkouts > policy::workers::WORKERS.job_checkouts_most {
      return Err(crate::control::loans::too_many(policy::workers::WORKERS.job_checkouts_most));
    }

    let upstream = |why: String| Refused::new(StatusCode::BAD_GATEWAY, why).with_code("upstream-failed");
    let vars = call.ground().vars();
    let asked =
      asked_room(vars, &ask, supervisor.as_ref().and_then(|supervisor| supervisor.bound_room)).await?;

    crate::control::room_bound::filing(call.ground(), &ask.agent_name, asked, &labels).await?;

    // Which queue a filing belongs to is its owner's to answer.
    let filing = RoomQueueAsk {
      room: asked,
      turn_room: ask.room,
      account,
      repository: goes_to.map(str::to_owned),
      repositories: lent.clone(),
      by_repository: true,
      project: project.map(str::to_owned),
      bound_room: supervisor.as_ref().and_then(|supervisor| supervisor.bound_room),
      messages: ask.messages.clone(),
    };
    let place = queue_place(call.ground(), filing.clone()).await?;

    if place.is_none()
      && asked.is_none()
      && ask.room.is_some()
      && goes_to.is_none()
      && lent.is_empty()
      && project.is_none()
    {
      project_unnamed(call.ground(), filing).await?;
    }

    let placed = place.as_ref().and_then(|place| place.placed.clone());
    // The words the item was asked in are read before it is raised, so the item stands with them or is filed
    // without them saying why they did not come.
    let (conversation, words_refused, senders) = if placed.is_some() {
      (vec![], withheld(&ask.conversation, &ask.messages), None)
    } else {
      words_and_senders(vars, &ask.conversation, asked, &ask.messages, ask.named).await?
    };
    let raised_from = conversation.is_empty().then(|| ConversationPiece {
      message_id: None,
      speaker_name: ask.agent_name.clone(),
      at: Some(server_base::now_ms()),
      text: ask.goal.clone(),
    });
    let item = item_of(&ask, asked, &conversation, place.as_ref()).map_err(unfit)?;
    let mut item = with_account(item, account);
    label_asking(vars, &ask, asked.filter(|_| place.is_some()), senders, supervisor.is_some(), &mut item)
      .await;

    let (Some(url), Some(credential)) = (address(vars, "BMO_JOB_URL"), filing_credential(vars)) else {
      return Err(Refused::failed("no job service is named").with_code("upstream-failed"));
    };

    // An item asking for another's investigation as its plan is filed only where that plan can be made, so none is
    // raised onto a launch that would be refused.
    if let Some(said) = named_by(&item["labels"], PLAN_LABEL) {
      let pipeline = launched_pipeline(&call.ground().db, &item).await?;
      let unprocessable = StatusCode::UNPROCESSABLE_ENTITY;

      if given_plan_of(call.ground(), &item, &pipeline, unprocessable).await?.is_none() {
        let why = format!("{PLAN_LABEL} names {said}, which is no item number");

        return Err(Refused::new(unprocessable, why).with_code("no-plan"));
      }
    }

    let _filing = FILING.lock().await;

    if supervisor.is_some() && !ask.separate {
      let open = unfinished_of(vars, ask.agent_name.trim())
        .await
        .map_err(|why| upstream(format!("whether this was filed already could not be read: {why}")))?;

      if let Some(held) = filed_already(&ask, asked, &item, &open, server_base::now_ms()) {
        return Err(already_filed(held, &ask, asked));
      }
    }

    let request = agency_server::transport_road::client(&url)
      .post(format!("{url}/items"))
      .timeout(JOB_WAIT);
    // The item is raised as the account owner's own word, so it opens at once.
    let request = match account {
      Some(person) => request.header(bmo_job_client::ACTING_HEADER, person.to_string()),
      None => request,
    };
    let answered = credential
      .send(request.json(&item))
      .await
      .map_err(|why| upstream(format!("the job service: {why}")))?;
    let status = answered.status();
    let body: Value = answered.json().await.unwrap_or(Value::Null);

    if !status.is_success() {
      let said = body["error"].as_str().map_or_else(|| status.to_string(), str::to_owned);

      // A refusal of the item itself, a label naming what agency does not hold among them (docs/agent-control.md,
      // 「A label agency does not hold is refused as it is set」), is the caller's to mend, and keeps its status
      // and its code.
      if status.is_client_error() {
        let refused = Refused::new(status, format!("the job service refused the item: {said}"));

        return Err(match body["code"].as_str() {
          Some(code) => refused.with_code(code),
          None => refused,
        });
      }

      return Err(upstream(format!("the job service refused the item: {said}")));
    }

    let id = body["id"].as_i64().unwrap_or_default();
    let filed = ItemFiled {
      id,
      state: body["state"].as_str().unwrap_or_default().to_owned(),
      scope: body["scope"].as_str().map(str::to_owned),
      labels: body["labels"].clone(),
      conversation,
      raised_from,
      words_refused,
      placed,
    };

    Ok(answer(StatusCode::CREATED, serde_json::to_value(filed).unwrap_or_default()))
  }
}

/// The credential an item is filed under: agency's key, with an old token behind it that a refusal of the key is
/// asked again under, the supervisors' own where the deployment names one and the deployment's shared token else.
pub fn filing_credential(vars: &BTreeMap<String, String>) -> Option<credential::Credential> {
  let (variable, file) = if token(vars, SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE).is_some() {
    (SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE)
  } else {
    ("BMO_JOB_TOKEN", "BMO_JOB_TOKEN_FILE")
  };

  service_credential(vars, agency_server::queue::orderer::JOB_SERVICE, variable, file)
}

agency_server::moved!(FileItem {
  id: "createItemFilings",
  tag: "assignments-and-jobs",
  summary: "File an item in the job service as a supervisor asks: the room it was asked in as the item's scope unless a queue's owner answers another, the repository it names as its assigneeName, ordered-by its own name, its supervisor's account as its account, and raised as that person's own word, so it opens at once.",
  body: ItemFilingAsk,
  answers: [201: ItemFiled],
  codes: [
    "bad-request",
    "forbidden",
    "unknown-repository",
    "unknown-message",
    "unknown-room",
    "room-ambiguous",
    "project-unnamed",
    "agent-unnamed",
    "unknown-agent",
    "seat-refused",
    "agent-ambiguous",
    "no-candidate",
    "upstream-failed",
  ],
});
