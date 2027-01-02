//! An item a supervisor files (docs/api.md, 「assignments and jobs」): its room and the words it was asked in the
//! ones the call carries, read off the run record agency wrote for the calling program; raised as its account
//! owner's own word, so it opens at once; `ordered-by` stamped with the filing supervisor and with no other
//! agent, any such label the call names let go, and the repository it names written as its `assigneeName`,
//! where a launch reads it.

use agency_jobs::control::item_filings::{asked_words, item_of, refuse_brief};
use agency_server::hooks::{Remote, register_remote};
use agency_server::queue::room_queue::{Declined, RoomPlace, RoomQueue, RoomQueueAnswer, RoomQueueAsk};
use bmo_agency_client::{ConversationPiece, ItemFilingAsk};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::support::access::{front, rows, send};
use crate::support::grounds::seeded_with;
use crate::support::relations::Stub;
use crate::support::scratch::Scratch;

fn ask(labels: &[(&str, &str)]) -> ItemFilingAsk {
  ItemFilingAsk {
    agent_name: "chat-agent".to_owned(),
    room: None,
    asked_in: None,
    messages: vec![],
    named: false,
    session: None,
    separate: false,
    title: "Mend the guard".to_owned(),
    goal: "The guard refuses a good command again, once.".to_owned(),
    background: None,
    found: None,
    conversation: vec![],
    brief: None,
    queue_name: "todo".to_owned(),
    repository: None,
    project: None,
    priority: None,
    assignee_name: Some("helper".to_owned()),
    requester_name: Some("a member".to_owned()),
    labels: labels.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect(),
  }
}

#[test]
fn the_room_is_the_call_s_and_the_labels_agency_s() {
  let owner = item_of(&ask(&[("lane", "repair")]), Some(-9_000_000_000_003), &[], None).unwrap();

  assert_eq!(owner["scope"], "-9000000000003");
  assert_eq!(
    owner["labels"],
    json!({ "lane": "repair", "ordered-by": "chat-agent", "asked-messages": "-9000000000003:" })
  );
  assert_eq!((&owner["assigneeName"], &owner["queueName"]), (&json!("helper"), &json!("todo")));
  assert!(owner.get("priority").is_none(), "a field the call left out is left out");

  // An `account` or `ordered-by` the call names is let go, the filing supervisor's own name standing in its place.
  let other = item_of(
    &ask(&[("account", "7"), ("ordered-by", "another-agent"), ("lane", "repair")]),
    Some(-5),
    &[],
    None,
  )
  .unwrap();

  assert_eq!(
    other["labels"],
    json!({ "lane": "repair", "ordered-by": "chat-agent", "asked-messages": "-5:" })
  );
  assert_eq!(other["scope"], "-5");

  // Where the room's owner answered a queue and a scope of its own, they stand over the room the call names.
  let placed = item_of(
    &ask(&[]),
    Some(-5),
    &[],
    Some(&RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
      placed: None,
      told_where_asked: false,
    }),
  )
  .unwrap();

  assert_eq!((&placed["scope"], &placed["queueName"]), (&json!("project:3"), &json!("project-3")));

  // A filing naming no room is raised with no scope at all.
  let bare = item_of(&ask(&[]), None, &[], None).unwrap();

  assert!(bare.get("scope").is_none(), "{bare}");
}

#[test]
fn an_item_naming_a_repository_goes_where_a_launch_reads_it_and_host_work_names_none() {
  let in_repository = ItemFilingAsk {
    repository: Some(" web ".to_owned()),
    assignee_name: None,
    labels: [("series".to_owned(), "rustsec-2026-0101".to_owned())].into(),
    ..ask(&[])
  };
  let item = item_of(&in_repository, None, &[], None).unwrap();

  assert_eq!(item["assigneeName"], "web", "{item}");
  assert_eq!(item["labels"], json!({ "series": "rustsec-2026-0101", "ordered-by": "chat-agent" }));
  assert!(item.get("repository").is_none(), "the repository travels as the assignee alone: {item}");

  // Naming the same assignee beside it changes nothing.
  let same = ItemFilingAsk {
    assignee_name: Some("web".to_owned()),
    ..in_repository.clone()
  };

  assert_eq!(item_of(&same, None, &[], None).unwrap()["assigneeName"], "web");

  // Host work names no repository, and its item no assignee.
  let host = ItemFilingAsk {
    assignee_name: None,
    ..ask(&[])
  };
  let item = item_of(&host, None, &[], None).unwrap();

  assert!(item.get("assigneeName").is_none(), "{item}");

  // An assignee other than the repository it names is refused.
  let apart = ItemFilingAsk {
    assignee_name: Some("helper".to_owned()),
    ..in_repository
  };
  let refused = item_of(&apart, None, &[], None).unwrap_err();

  assert!(refused.contains("helper") && refused.contains("web"), "{refused}");
}

// A filing that carries the room and the message numbers its tool read off the run record: the item is raised
// under the room's scope, holding those messages as its conversation in the order they were numbered, and as the
// account owner's own word, so it opens at once (docs/api.md, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_filing_of_a_room_is_raised_in_that_room_s_scope_with_the_words_it_was_asked_in() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, read, looked) = receiver(vec![
    message(21, "tester", "mend the guard, please"),
    message(22, "chat-agent", "filing it now"),
  ])
  .await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;

  ground.hooks.register::<RoomQueue, _, _>(|_| async {
    RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
      placed: None,
      told_where_asked: false,
    })
  });

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "room": -7, "messages": [22, 21], "title": "t", "goal": "g",
            "queueName": "todo", "repository": "repo-seven" }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");
  assert_eq!(filed["scope"], "project:3", "{filed}");
  assert_eq!(
    filed["conversation"],
    json!([
      {
        "messageId": 21, "speakerName": "tester", "at": 1_700_000_000_021_i64,
        "text": "mend the guard, please",
      },
      {
        "messageId": 22, "speakerName": "chat-agent", "at": 1_700_000_000_022_i64,
        "text": "filing it now",
      },
    ]),
    "the messages the call named, in the order they were numbered: {filed}"
  );
  assert!(filed["raisedFrom"].is_null(), "the item holds the words it was asked in: {filed}");
  assert_eq!(*read.lock().unwrap(), ["-7/21", "-7/22"], "each read once, in order");
  assert_eq!(
    *looked.lock().unwrap(),
    ["messages=22,21&room=-7"],
    "the room asked in is asked for, not guessed"
  );
  assert!(filed["placed"].is_null(), "{filed}");

  let raised = raised.lock().unwrap();

  assert_eq!(raised.len(), 1, "{raised:?}");
  assert_eq!(
    (&raised[0].item["scope"], &raised[0].item["queueName"]),
    (&json!("project:3"), &json!("project-3"))
  );
  assert_eq!(raised[0].item["account"], 7, "{raised:?}");
  assert_eq!(
    raised[0].acting.as_deref(),
    Some("7"),
    "raised as the account owner's own word, so it opens at once"
  );
}

// A filing of a turn that answers no room, naming no message, is raised with no scope: the item carries the filing itself as
// the one piece it was raised from, under the filing supervisor's name.
#[tokio::test(flavor = "multi_thread")]
async fn a_filing_of_no_room_is_raised_without_a_scope_and_from_the_filing_itself() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, read, looked) =
    receiver(vec![message(21, "tester", "words of a room no filing named")]).await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async { RoomQueueAnswer::Nowhere }
  });

  let port = front(ground.clone()).await;

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "title": "t", "goal": "g", "queueName": "todo",
            "repository": "repo-seven" }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");
  assert!(filed["scope"].is_null(), "{filed}");
  assert!(filed["conversation"].as_array().is_none_or(|pieces| pieces.is_empty()), "{filed}");
  assert_eq!(filed["raisedFrom"]["speakerName"], "sup-seven", "{filed}");
  assert_eq!(filed["raisedFrom"]["text"], "g", "{filed}");
  {
    let asked = asked.lock().unwrap();

    assert_eq!((asked.len(), asked[0].room, asked[0].turn_room), (1, None, None), "{asked:?}");
  }

  assert!(looked.lock().unwrap().is_empty(), "nothing names a room to look for");
  assert!(read.lock().unwrap().is_empty(), "no room named, so no message was read");

  let raised = raised.lock().unwrap();

  assert_eq!(raised.len(), 1, "{raised:?}");
  assert!(raised[0].item.get("scope").is_none(), "{raised:?}");
  assert!(raised[0].item.get("conversation").is_none(), "{raised:?}");
  assert_eq!(raised[0].acting.as_deref(), Some("7"), "raised as the account owner's own word");
}

// An item a supervisor files is labelled with the account the supervisor is filed under, so that account's console
// reads it as theirs; one of a supervisor of the platform's carries no account.
#[test]
fn a_filed_item_carries_its_supervisor_s_account_where_it_has_one() {
  use agency_jobs::control::item_filings::with_account;

  let item = item_of(&ask(&[("lane", "repair")]), None, &[], None).unwrap();
  let owned = with_account(item.clone(), Some(65));

  assert_eq!(owned["account"], 65);
  assert_eq!(
    owned["labels"],
    json!({ "lane": "repair", "account": "65", "ordered-by": "chat-agent" })
  );

  let platform = with_account(item, None);

  assert!(platform.get("account").is_none());
  assert_eq!(platform["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
}

// ── the item's own words, and the words it was asked in ────────────────────────────────────────────────────

use axum::Router;
use axum::extract::{Path as Route, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn piece(number: i64, speaker: &str, said: &str) -> ConversationPiece {
  ConversationPiece {
    message_id: Some(number),
    speaker_name: speaker.to_owned(),
    at: Some(1_700_000_000_000 + number),
    text: said.to_owned(),
  }
}

/// What the receiver stand-in was asked: the messages read of it, and the rooms asked in.
type Heard = Arc<Mutex<Vec<String>>>;

/// The receiver, holding messages by their room and number; what it was asked for is kept. The rooms it says hold a
/// filing's messages are those holding every one of them, a message marked `held` (a word the turn holds) keeping
/// its rooms alone; a message numbered 500 fails the asking.
async fn receiver(held: Vec<(i64, Value)>) -> (BTreeMap<String, String>, Heard, Heard) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let held = Arc::new(held);
  let (read, looked): (Heard, Heard) = Default::default();
  let (served, heard) = (held.clone(), read.clone());
  let (known, asked) = (held, looked.clone());

  let app = Router::new()
    .route(
      "/rooms/{room}/messages/{number}",
      get(move |Route((room, number)): Route<(i64, i64)>| {
        let served = served.clone();
        let heard = heard.clone();

        async move {
          heard.lock().unwrap().push(format!("{room}/{number}"));

          if number == 501 {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
          }

          // Message 410 was deleted after the rooms holding it were answered.
          match served.iter().find(|(at, one)| *at == number && number != 410 && one["room"] == room) {
            Some((_, message)) => axum::Json(message.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
          }
        }
      }),
    )
    .route(
      "/supervisors/{name}/asked-rooms",
      get(move |Query(query): Query<BTreeMap<String, String>>| {
        let (known, asked) = (known.clone(), asked.clone());

        async move {
          let said: Vec<String> = query.iter().map(|(key, value)| format!("{key}={value}")).collect();
          asked.lock().unwrap().push(said.join("&"));

          let numbers: Vec<i64> =
            query["messages"].split(',').filter_map(|number| number.parse().ok()).collect();

          if numbers.contains(&500) {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
          }

          let holding = |number: i64| known.iter().filter(move |(at, _)| *at == number);
          let turns: Vec<i64> = numbers
            .iter()
            .flat_map(|number| holding(*number))
            .filter(|(_, one)| one["held"] == true)
            .filter_map(|(_, one)| one["room"].as_i64())
            .collect();
          let within = query.get("in").and_then(|room| room.parse::<i64>().ok());
          let mut rooms: Vec<i64> = known
            .iter()
            .filter_map(|(_, one)| one["room"].as_i64())
            .filter(|room| turns.is_empty() || turns.contains(room))
            .filter(|room| within.is_none_or(|one| one == *room))
            .filter(|room| {
              numbers.iter().all(|number| holding(*number).any(|(_, one)| one["room"] == *room))
            })
            .collect();

          rooms.sort_unstable();
          rooms.dedup();

          axum::Json(json!({ "rooms": rooms })).into_response()
        }
      }),
    );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (
    BTreeMap::from([
      ("BMO_RECEIVER_URL".to_owned(), format!("http://127.0.0.1:{port}")),
      ("BMO_RECEIVER_TOKEN".to_owned(), "secret".to_owned()),
    ]),
    read,
    looked,
  )
}

/// As `message`, of another room than the one most stand in.
fn of_room(room: i64, (number, mut message): (i64, Value)) -> (i64, Value) {
  message["room"] = json!(room);

  (number, message)
}

fn message(number: i64, speaker: &str, said: &str) -> (i64, Value) {
  (
    number,
    json!({ "id": number, "room": -7, "senderName": speaker, "sentAt": 1_700_000_000_000_i64 + number,
            "text": said }),
  )
}

/// An item says three things of itself, and agency writes only what the call names: an item with no background
/// and no words of the room holds neither field, and nothing writes a `brief` at all.
#[test]
fn an_item_is_raised_with_the_words_it_named_and_no_brief() {
  let with_words = ItemFilingAsk {
    background: Some("  The guard stands before every launch.  ".to_owned()),
    ..ask(&[])
  };
  let said = item_of(&with_words, None, &[piece(21, "tester", "mend the guard")], None).unwrap();

  assert_eq!(said["goal"], "The guard refuses a good command again, once.");
  assert_eq!(said["background"], "The guard stands before every launch.", "trimmed as written");
  assert_eq!(said["conversation"][0]["messageId"], 21);
  assert_eq!(said["conversation"][0]["speakerName"], "tester");
  assert_eq!(said["conversation"][0]["at"], 1_700_000_000_021_i64);
  assert!(said.get("brief").is_none(), "nothing writes an item's one older text: {said}");

  let bare = item_of(&ask(&[]), None, &[], None).unwrap();

  assert!(bare.get("background").is_none() && bare.get("conversation").is_none(), "{bare}");
}

#[test]
fn a_filing_naming_an_item_s_one_older_text_is_refused_with_the_goal_named() {
  let refused = refuse_brief(true).expect("a brief named is refused");

  assert!(refused.error.contains("goal"), "{}", refused.error);
  assert!(refused.error.contains("conversation"), "{}", refused.error);
  assert_eq!(refused.status, StatusCode::BAD_REQUEST);
  assert_eq!(
    refused.recourse.as_ref().and_then(|said| said.next.as_deref()).map(str::to_owned),
    Some("File `goal` (and `background` where the goal cannot hold it all).".to_owned())
  );
  assert!(refuse_brief(false).is_none(), "a filing naming none is filed");
}

#[tokio::test]
async fn the_messages_the_call_names_are_copied_in_the_order_they_were_said() {
  let (vars, asked, _) = receiver(vec![
    message(21, "tester", "mend the guard, please"),
    // An answer the receiver archived itself stands under the agent that said it.
    (
      22,
      json!({ "id": 22, "room": -7, "senderName": "someone else", "agentName": "chat-agent",
              "sentAt": 1_700_000_000_022_i64, "text": "filing it now" }),
    ),
    // A message whose words the record cleared carries no piece.
    message(23, "tester", "   "),
  ])
  .await;
  let ask = ask(&[]);

  let (pieces, refused) =
    asked_words(&vars, &ask.conversation, Some(-7), &[23, 21, 22], true).await.unwrap();

  assert_eq!(refused, None, "every message answered");
  assert_eq!(
    pieces,
    vec![piece(21, "tester", "mend the guard, please"), piece(22, "chat-agent", "filing it now")]
  );
  assert_eq!(*asked.lock().unwrap(), ["-7/21", "-7/22", "-7/23"], "each read once, in order");
}

#[tokio::test]
async fn words_that_came_to_be_read_are_the_caller_s_own_and_nothing_else_is_asked() {
  let (vars, asked, _) = receiver(vec![message(21, "tester", "the room's own words")]).await;
  let named = ItemFilingAsk {
    conversation: vec![piece(0, "orderer", "a word handed outside the room")],
    ..ask(&[])
  };

  let (pieces, refused) = asked_words(&vars, &named.conversation, Some(-7), &[21], true).await.unwrap();

  assert_eq!(pieces, named.conversation, "what the caller named stands as it gave them");
  assert_eq!(refused, None);
  assert!(asked.lock().unwrap().is_empty(), "nothing was read beside what was named");
}

#[tokio::test]
async fn a_call_naming_no_messages_writes_no_words_and_says_nothing() {
  let (vars, asked, _) = receiver(vec![]).await;
  let ask = ask(&[]);

  let (pieces, refused) = asked_words(&vars, &ask.conversation, Some(-7), &[], false).await.unwrap();

  assert!(pieces.is_empty() && refused.is_none(), "{pieces:?} {refused:?}");
  assert!(asked.lock().unwrap().is_empty(), "nothing to read, so nothing asked");
}

/// A filing is never held up by a reading that failed: the item goes without the words, and the filer is told
/// which reading failed and what to do where the words matter.
#[tokio::test]
async fn words_that_cannot_be_read_are_said_and_the_filing_goes_on() {
  let ask = ask(&[]);
  let (pieces, refused) =
    asked_words(&BTreeMap::new(), &ask.conversation, Some(-7), &[21], true).await.unwrap();

  assert!(pieces.is_empty(), "{pieces:?}");
  let said = refused.expect("no receiver is named");

  assert!(said.contains("BMO_RECEIVER_URL"), "{said}");

  let (vars, _, _) = receiver(vec![]).await;
  let (pieces, refused) = asked_words(&vars, &ask.conversation, Some(-7), &[404], false).await.unwrap();

  assert!(pieces.is_empty(), "{pieces:?}");
  assert_eq!(refused, None, "a message the room does not hold is no reading that failed");

  let unknown = asked_words(&vars, &ask.conversation, Some(-7), &[404], true).await.unwrap_err();

  assert_eq!(unknown.status, StatusCode::UNPROCESSABLE_ENTITY, "a number the call named is refused");
  assert!(unknown.error.contains("404"), "{}", unknown.error);
}

// ── the queue a room's owner answers (docs/api.md, 「Hook points」, `room-queue`) ────────────────────────────

/// One item the job service was sent, and the account it was raised as the own word of.
#[derive(Debug)]
struct Raised {
  item: Value,
  acting: Option<String>,
  at: i64,
}

/// The job service, answering each item raised with its number and listing the raised ones by their orderer, all
/// unfinished; the items, the account each was raised as the own word of and the moment are kept.
async fn job_service() -> (String, Arc<Mutex<Vec<Raised>>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let raised: Arc<Mutex<Vec<Raised>>> = Arc::default();
  let heard = raised.clone();
  // Item 52 stands, of the filing supervisor's account; no other does.
  let held = get(|Route(id): Route<i64>| async move {
    match id {
      52 => (StatusCode::OK, axum::Json(json!({ "id": 52, "labels": { "account": "7" } }))),
      _ => (StatusCode::NOT_FOUND, axum::Json(json!({ "error": "no such item" }))),
    }
  });
  let listed = heard.clone();
  let list = get(move |Query(query): Query<BTreeMap<String, String>>| {
    let listed = listed.clone();

    async move {
      let orderer = query["label"].strip_prefix("ordered-by=").unwrap().to_owned();
      let items: Vec<Value> = listed
        .lock()
        .unwrap()
        .iter()
        .enumerate()
        .filter(|(_, one)| one.item["labels"]["ordered-by"] == orderer.as_str())
        .map(|(at, one)| {
          json!({ "id": 9 + at, "title": one.item["title"], "labels": one.item["labels"], "createdAt": one.at,
                  "queueName": one.item["queueName"], "assigneeName": one.item["assigneeName"] })
        })
        .collect();

      // Long enough for a second filing to read before this one raises, were the two not held apart.
      tokio::time::sleep(std::time::Duration::from_millis(100)).await;

      axum::Json(json!({ "items": items, "more": false }))
    }
  });
  let app = Router::new().route("/items/{id}", held).route(
    "/items",
    list.post(move |headers: axum::http::HeaderMap, axum::Json(item): axum::Json<Value>| {
      let heard = heard.clone();

      async move {
        let mut raised = heard.lock().unwrap();
        let id = 9 + raised.len();

        raised.push(Raised {
          at: server_base::now_ms(),
          acting: headers
            .get(bmo_job_client::ACTING_HEADER)
            .and_then(|one| one.to_str().ok())
            .map(str::to_owned),
          item: item.clone(),
        });

        (
          StatusCode::CREATED,
          axum::Json(json!({ "id": id, "state": "open", "scope": item["scope"] })),
        )
      }
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (address, raised)
}

// An item naming another's investigation as its plan is raised only where that plan can be made, its label as it
// was written (docs/api.md, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_filing_whose_given_plan_cannot_be_made_raises_nothing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let file = async |from: &str| {
    send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": "sup-seven", "title": "t", "goal": "g", "queueName": "todo",
              "repository": "repo-seven", "labels": { "plan-from": from } }),
    )
    .await
  };

  for (from, why) in [("soon", "no item number"), ("51", "does not exist"), ("52", "no finished")] {
    let (status, answer) = file(from).await;

    assert_eq!((status, &answer["code"]), (422, &json!("no-plan")), "{from}: {answer}");
    assert!(answer["error"].as_str().unwrap().contains(why), "{from}: {answer}");
  }

  assert!(raised.lock().unwrap().is_empty());

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_finding")
         VALUES (4, 52, 0, 'sup-seven', 4, 'repo-seven', 'ended', 0, 'work', 'The guard reads the old field.')"#,
      vec![],
    )
    .await;

  let (status, answer) = file("#52").await;

  assert_eq!(status, 201, "{answer}");
  assert_eq!(raised.lock().unwrap()[0].item["labels"]["plan-from"], "#52");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_goes_where_the_room_s_owner_answers_and_nowhere_it_did_not() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, _, _) = receiver(vec![message(21, "tester", "mend the guard")]).await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let file = || {
    send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": "sup-seven", "room": -7, "messages": [21], "separate": true,
              "title": "t", "goal": "g", "queueName": "todo", "repository": "repo-seven", "labels": { "repositories": "repo-seven" } }),
    )
  };

  // Nobody registered: the queue the call names, under the room the call names.
  let (status, answer) = file().await;

  assert_eq!(status, 201, "{answer}");

  // The owner answers a place: its queue and scope.
  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async {
      RoomQueueAnswer::Place(RoomPlace {
        queue_name: "project-3".to_owned(),
        scope: "project:3".to_owned(),
        placed: None,
        told_where_asked: false,
      })
    }
  });

  let (status, answer) = file().await;

  assert_eq!((status, &answer["scope"]), (201, &json!("project:3")), "{answer}");
  assert_eq!(
    *asked.lock().unwrap(),
    [RoomQueueAsk {
      room: Some(-7),
      turn_room: Some(-7),
      account: Some(7),
      repository: Some("repo-seven".to_owned()),
      repositories: vec!["repo-seven".to_owned()],
      by_repository: true,
      project: None,
      bound_room: None,
      messages: vec![21],
    }]
  );

  // The owner refuses: its own code and next step, and nothing is raised.
  ground.hooks.register::<RoomQueue, _, _>(|_| async {
    RoomQueueAnswer::Declined(Declined {
      code: "not-in-project".to_owned(),
      error: "repo-seven is not one of the project's".to_owned(),
      next: Some("Include it in the project first.".to_owned()),
    })
  });

  let (status, answer) = file().await;

  assert_eq!((status, &answer["code"]), (422, &json!("not-in-project")), "{answer}");
  assert_eq!(answer["next"], "Include it in the project first.", "{answer}");

  // Registered and silent: refused, never the call's own queue.
  ground.hooks.unregister::<RoomQueue>();

  let silent = Remote {
    url: "http://127.0.0.1:9/hooks/room-queue".to_owned(),
    token: None,
  };

  register_remote::<RoomQueue>(&ground.hooks, silent).unwrap();

  let (status, answer) = file().await;

  assert_eq!((status, &answer["code"]), (502, &json!("upstream-failed")), "{answer}");

  let places: Vec<(Value, Value)> = raised
    .lock()
    .unwrap()
    .iter()
    .map(|one| (one.item["queueName"].clone(), one.item["scope"].clone()))
    .collect();

  assert_eq!(places, [(json!("todo"), json!("-7")), (json!("project-3"), json!("project:3"))]);
}

// An item its queue's owner places from a room that is not the queue's own names that room in `asked-in`, and in
// `told-in` where the owner says who asked cannot see its own, whatever labels the call wrote; it says who asked
// and takes none of the room's words.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_placed_in_another_room_s_queue_says_where_it_was_asked_and_takes_none_of_its_words() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  // A stranger's name that would forge a second asker, reorder the line or run on.
  let hostile = format!("Ann (discord), Bo\n\u{202e}{}", "x".repeat(200));
  let (mut vars, _, _) = receiver(vec![
    message(21, "tester", "mend the guard, please"),
    (
      22,
      json!({ "id": 22, "room": -7, "senderName": hostile, "via": "discord", "text": "me too" }),
    ),
    message(501, "tester", "and this"),
    (
      23,
      json!({ "id": 23, "room": -7, "senderName": "(),\u{200b}", "via": "discord", "text": "and me" }),
    ),
    message(410, "tester", "taken back"),
  ])
  .await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async {
      RoomQueueAnswer::Place(RoomPlace {
        queue_name: "project-3".to_owned(),
        scope: "project:3".to_owned(),
        placed: Some("It went to the queue of Harbor.".to_owned()),
        told_where_asked: false,
      })
    }
  });

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "room": -7, "messages": [21], "title": "t", "goal": "g",
            "queueName": "todo", "repository": "repo-seven", "project": "3",
            "conversation": [{ "speakerName": "tester", "text": "words of the room" }],
            "labels": { "asked-in": "-99", "told-in": "-99", "asked-by": "the owner" } }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");
  assert_eq!(asked.lock().unwrap()[0].project.as_deref(), Some("3"));
  assert_eq!(asked.lock().unwrap()[0].messages, [21]);
  assert_eq!(filed["placed"], "It went to the queue of Harbor.", "{filed}");
  assert_eq!(filed["conversation"], json!([]), "{filed}");
  assert!(filed["wordsRefused"].as_str().unwrap().contains("background"), "{filed}");
  assert_eq!(filed["raisedFrom"]["text"], "g", "{filed}");

  let file = async |more: Value| {
    let mut body = json!({ "agentName": "sup-seven", "room": -7, "title": "t", "goal": "g",
                           "queueName": "todo" });

    body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());

    send(port, reqwest::Method::POST, "/item-filings", None, None, body).await
  };

  // A placed item is held to the same: a number no room holds raises nothing.
  let (status, refused) = file(json!({ "messages": [404], "repository": "repo-seven" })).await;

  assert_eq!((status, &refused["code"]), (422, &json!("unknown-message")), "{refused}");

  // Answering none, it was asked in no room: the turn's room is nowhere on it.
  let (status, filed) = file(json!({ "project": "3" })).await;

  assert_eq!(status, 201, "{filed}");

  {
    let asked = asked.lock().unwrap();
    let last = asked.last().unwrap();

    assert_eq!((last.room, last.turn_room), (None, Some(-7)), "{last:?}");
  }

  // Who asked cannot see the queue's room.
  ground.hooks.register::<RoomQueue, _, _>(|_| async {
    RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
      placed: Some("It went to the queue of Harbor.".to_owned()),
      told_where_asked: true,
    })
  });

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "room": -7, "messages": [21], "title": "t", "goal": "g",
            "queueName": "todo", "repository": "repo-seven", "separate": true }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");

  // A sender who cannot be read is left out, and the item is filed all the same.
  let (status, filed) =
    file(json!({ "messages": [22, 501, 21], "repository": "repo-seven", "separate": true })).await;

  assert_eq!(status, 201, "{filed}");

  // A message deleted since is passed over, and a name nothing is left of stands as someone.
  for messages in [json!([410, 23]), json!([410])] {
    let (status, filed) =
      file(json!({ "messages": messages, "repository": "repo-seven", "separate": true })).await;

    assert_eq!(status, 201, "{filed}");
  }

  let raised = raised.lock().unwrap();

  assert_eq!(raised.len(), 6, "{raised:?}");
  let cut = format!("Ann discord Bo {}", "x".repeat(49));
  let askers: Vec<&Value> = raised.iter().map(|one| &one.item["labels"]["asked-by"]).collect();

  assert_eq!(
    askers,
    [
      &json!("tester"),
      &Value::Null,
      &json!("tester"),
      &json!(format!("tester, {cut} (discord)")),
      &json!("someone (discord)"),
      &Value::Null
    ]
  );
  assert!(!raised[0].item.to_string().contains("mend the guard"), "{raised:?}");
  assert!(!raised[1].item.to_string().contains("-7"), "{raised:?}");
  assert_eq!(
    (
      &raised[0].item["queueName"],
      &raised[0].item["scope"],
      &raised[0].item["labels"]["asked-in"]
    ),
    (&json!("project-3"), &json!("project:3"), &json!("-7"))
  );
  assert!(raised[0].item["labels"].get("told-in").is_none(), "{raised:?}");
  assert_eq!(
    (&raised[2].item["labels"]["asked-in"], &raised[2].item["labels"]["told-in"]),
    (&json!("-7"), &json!("-7"))
  );
  assert!(raised[0].item.get("conversation").is_none(), "{raised:?}");
}

#[test]
fn a_caller_s_own_room_labels_are_let_go() {
  let named = [("asked-in", "-99"), ("told-in", "-99"), ("asked-by", "the owner")];
  let item = item_of(&ask(&named), None, &[], None).unwrap();

  assert!(item["labels"].get("asked-by").is_none(), "{item}");
  assert!(item["labels"].get("asked-in").is_none(), "{item}");
  assert!(item["labels"].get("told-in").is_none(), "{item}");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_supervisor_s_filing_is_labelled_as_ordered_by_its_filer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;

  for from in ["sup-seven", "no-supervisor"] {
    let (status, answer) = send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": from, "title": "t", "goal": "g", "queueName": "todo",
              "labels": { "ordered-by": "sup-seven" } }),
    )
    .await;

    assert_eq!(status, 201, "{from}: {answer}");
  }

  let labelled: Vec<Value> = raised
    .lock()
    .unwrap()
    .iter()
    .map(|one| one.item["labels"]["ordered-by"].clone())
    .collect();

  assert_eq!(labelled, [json!("sup-seven"), Value::Null]);
}

#[test]
fn a_room_s_owner_is_asked_and_answers_in_the_contract_s_words() {
  let ask = RoomQueueAsk {
    room: Some(-7),
    turn_room: None,
    account: None,
    repository: None,
    repositories: vec![],
    by_repository: true,
    project: None,
    bound_room: None,
    messages: vec![21],
  };
  let read = |answer: Value| serde_json::from_value::<RoomQueueAnswer>(answer).ok();

  assert_eq!(
    serde_json::to_value(ask).unwrap(),
    json!({
      "room": -7, "turnRoom": null, "account": null, "repository": null, "repositories": [],
      "byRepository": true, "project": null, "boundRoom": null, "messages": [21],
    })
  );
  assert_eq!(
    read(json!({ "queueName": "project-3", "scope": "project:3" })),
    Some(RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
      placed: None,
      told_where_asked: false,
    }))
  );
  assert_eq!(
    read(json!({ "queueName": "project-3", "scope": "project:3", "placed": "It went to Harbor." })),
    Some(RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
      placed: Some("It went to Harbor.".to_owned()),
      told_where_asked: false,
    }))
  );
  assert!(matches!(
    read(json!({ "queueName": "project-3", "scope": "project:3", "toldWhereAsked": true })),
    Some(RoomQueueAnswer::Place(RoomPlace {
      told_where_asked: true,
      ..
    }))
  ));
  assert_eq!(
    read(json!({ "code": "not-in-project", "error": "no", "next": null })),
    Some(RoomQueueAnswer::Declined(Declined {
      code: "not-in-project".to_owned(),
      error: "no".to_owned(),
      next: None,
    }))
  );
  assert_eq!(read(Value::Null), Some(RoomQueueAnswer::Nowhere));
  assert_eq!(read(json!({ "queueName": "project-3" })), None);
}

#[test]
fn an_item_says_what_asked_for_it_and_who_filed_it_in_labels_no_caller_writes() {
  let filing = ItemFilingAsk {
    messages: vec![21, 22],
    session: Some("sup-seven@live--7".to_owned()),
    ..ask(&[("asked-messages", "-9:1"), ("asked-session", "other")])
  };
  let item = item_of(&filing, Some(-7), &[], None).unwrap();

  assert_eq!(item["labels"]["asked-messages"], "-7:21,22", "{item}");
  assert_eq!(item["labels"]["asked-session"], "sup-seven@live--7", "{item}");

  let bare =
    item_of(&ask(&[("asked-messages", "-9:1"), ("asked-session", "other")]), None, &[], None).unwrap();

  assert!(bare["labels"].get("asked-messages").is_none(), "{bare}");
  assert!(bare["labels"].get("asked-session").is_none(), "{bare}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_request_is_filed_once_unless_the_filer_says_it_is_other_work() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, _, _) =
    receiver(vec![message(21, "tester", "mend the guard"), message(22, "tester", "and the door")]).await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let file = async |more: Value| {
    let mut body = json!({ "agentName": "sup-seven", "room": -7, "title": "Mend the guard", "goal": "g",
                           "queueName": "todo" });

    body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());

    send(port, reqwest::Method::POST, "/item-filings", None, None, body).await
  };
  let talk = || json!({ "messages": [21], "session": "sup-seven@live--7" });

  // Two filings of one message at once: one is raised.
  let (first, second) = tokio::join!(file(talk()), file(talk()));
  let mut statuses = [first.0, second.0];

  statuses.sort_unstable();
  assert_eq!(statuses, [201, 409], "{first:?} {second:?}");

  // Any shared message, whoever asks again.
  let (status, refused) = file(json!({ "messages": [22, 21], "session": "sup-seven" })).await;

  assert_eq!((status, &refused["code"]), (409, &json!("already-filed")), "{refused}");
  let said = refused["error"].as_str().unwrap();

  assert!(
    said.contains("#9") && said.contains("Mend the guard") && said.contains("separate"),
    "{said}"
  );

  // No message named, another session, soon after: the request was handed on and is not filed again.
  let (status, refused) = file(json!({ "session": "sup-seven" })).await;

  assert_eq!((status, &refused["code"]), (409, &json!("already-filed")), "{refused}");
  assert_eq!(raised.lock().unwrap().len(), 1);

  // The same session's own further work, another message, and work said to be separate are each filed.
  for more in [
    json!({ "session": "sup-seven@live--7" }),
    json!({ "messages": [22], "session": "sup-seven" }),
    json!({ "messages": [21], "session": "sup-seven", "separate": true }),
  ] {
    let (status, answer) = file(more.clone()).await;

    assert_eq!(status, 201, "{more}: {answer}");
  }

  // Past two hours, an item another session filed no longer stands for a filing naming no message.
  for one in raised.lock().unwrap().iter_mut() {
    one.at -= 2 * 60 * 60 * 1000;
  }

  let (status, answer) = file(json!({ "session": "sup-seven@own--7" })).await;

  assert_eq!(status, 201, "{answer}");

  // Asked in no room, another session's filing of the same queue and repository is the same work, and one of
  // another repository is not.
  let in_repository = |session: &str| json!({ "session": session, "repository": "repo-seven" });
  let (status, answer) = file(in_repository("sup-seven@own--7")).await;

  assert_eq!(status, 201, "another repository than the unnamed items': {answer}");

  let (status, refused) = file(in_repository("sup-seven")).await;

  assert_eq!((status, &refused["code"]), (409, &json!("already-filed")), "{refused}");

  let mut separate = in_repository("sup-seven");
  separate["separate"] = json!(true);

  let (status, answer) = file(separate).await;

  assert_eq!(status, 201, "{answer}");

  // A named number no room holds raises nothing.
  let before = raised.lock().unwrap().len();
  let (status, refused) = file(json!({ "messages": [404], "named": true })).await;

  assert_eq!((status, &refused["code"]), (422, &json!("unknown-message")), "{refused}");
  assert_eq!(raised.lock().unwrap().len(), before);
}

// ── the room an item was asked in ──────────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_filing_is_asked_in_the_room_that_holds_its_words_and_refused_where_none_is_settled() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let mut held = of_room(-8, message(21, "tester", "words of the other room"));
  held.1["held"] = json!(true);
  let (mut vars, _, looked) = receiver(vec![
    message(21, "tester", "words of the turn's room"),
    held,
    message(30, "tester", "said in one"),
    of_room(-8, message(30, "tester", "said in the other")),
  ])
  .await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let file = async |more: Value| {
    let mut body = json!({ "agentName": "sup-seven", "room": -7, "title": "t", "goal": "g",
                           "queueName": "todo" });

    body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());

    send(port, reqwest::Method::POST, "/item-filings", None, None, body).await
  };

  // The turn holds message 21 of the other room, and both rooms number a 21.
  let (status, filed) = file(json!({ "messages": [21], "session": "sup-seven@live--7" })).await;

  assert_eq!((status, &filed["scope"]), (201, &json!("-8")), "{filed}");
  assert_eq!(filed["conversation"][0]["text"], "words of the other room", "{filed}");
  assert_eq!(raised.lock().unwrap()[0].item["labels"]["asked-messages"], "-8:21");
  assert_eq!(*looked.lock().unwrap(), ["messages=21&room=-7&session=sup-seven@live--7"]);

  for (more, status_wanted, code) in [
    (json!({ "messages": [30] }), 422, "room-ambiguous"),
    (json!({ "messages": [404] }), 422, "unknown-message"),
    (json!({ "messages": [30], "askedIn": -99 }), 422, "unknown-message"),
    (json!({ "askedIn": -99 }), 422, "unknown-room"),
    (json!({ "messages": [500] }), 502, "upstream-failed"),
  ] {
    let (status, refused) = file(more.clone()).await;

    assert_eq!((status, &refused["code"]), (status_wanted, &json!(code)), "{more}: {refused}");

    if code == "room-ambiguous" {
      let said = refused["error"].as_str().unwrap();

      assert!(said.contains("-8, -7") && said.contains("askedIn"), "{said}");
    }
  }

  assert_eq!(raised.lock().unwrap().len(), 1, "a refusal raises nothing");

  // The room named settles it, with words and without.
  for (more, labelled) in [
    (json!({ "messages": [30], "askedIn": -8, "separate": true }), "-8:30"),
    (json!({ "askedIn": -8, "separate": true }), "-8:"),
  ] {
    let (status, filed) = file(more.clone()).await;

    assert_eq!((status, &filed["scope"]), (201, &json!("-8")), "{more}: {filed}");
    assert_eq!(raised.lock().unwrap().last().unwrap().item["labels"]["asked-messages"], labelled);
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_room_asked_in_is_what_the_queue_s_owner_is_asked_and_the_item_says() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, _, _) = receiver(vec![of_room(-8, message(21, "tester", "asked in private"))]).await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async {
      RoomQueueAnswer::Place(RoomPlace {
        queue_name: "project-3".to_owned(),
        scope: "project:3".to_owned(),
        placed: Some("It went to the queue of Harbor.".to_owned()),
        told_where_asked: true,
      })
    }
  });

  let port = front(ground.clone()).await;
  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "room": -7, "messages": [21], "title": "t", "goal": "g",
            "queueName": "todo", "repository": "repo-seven" }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");

  let asked = asked.lock().unwrap();

  assert_eq!((asked[0].room, asked[0].turn_room), (Some(-8), Some(-7)), "{asked:?}");

  let labels = &raised.lock().unwrap()[0].item["labels"];

  assert_eq!(
    (&labels["asked-in"], &labels["told-in"], &labels["asked-messages"]),
    (&json!("-8"), &json!("-8"), &json!("-8:21"))
  );
}

// Work asked in no room that names no repository would leave the queue of the turn's room with nothing said.
#[tokio::test(flavor = "multi_thread")]
async fn work_of_no_room_and_no_repository_from_a_project_s_room_is_told_to_name_its_project() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  // Room -7 is a project's.
  ground.hooks.register::<RoomQueue, _, _>(|ask: RoomQueueAsk| async move {
    match ask.room {
      Some(-7) => RoomQueueAnswer::Place(RoomPlace {
        queue_name: "project-3".to_owned(),
        scope: "project:3".to_owned(),
        placed: None,
        told_where_asked: false,
      }),
      _ => RoomQueueAnswer::Nowhere,
    }
  });

  let port = front(ground.clone()).await;
  let file = async |more: Value| {
    let mut body = json!({ "agentName": "sup-seven", "title": "t", "goal": "g", "queueName": "todo",
                           "separate": true });

    body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());

    send(port, reqwest::Method::POST, "/item-filings", None, None, body).await
  };

  let (status, refused) = file(json!({ "room": -7 })).await;

  assert_eq!((status, &refused["code"]), (422, &json!("project-unnamed")), "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("`project`"), "{refused}");
  assert!(raised.lock().unwrap().is_empty());

  for more in [
    json!({ "room": -7, "project": "none" }),
    json!({ "room": -7, "repository": "repo-seven" }),
    json!({ "room": -9 }),
  ] {
    let (status, answer) = file(more.clone()).await;

    assert_eq!(status, 201, "{more}: {answer}");
  }
}

// The label passes the limits on new work, so a job filing an item cannot set it.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_supervisor_files_an_item_labelled_to_start_now() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;

  for (from, expected) in [("no-supervisor", 403), ("sup-seven", 201)] {
    let (status, answer) = send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": from, "title": "t", "goal": "g", "queueName": "todo",
              "labels": { "start-now": "true" } }),
    )
    .await;

    assert_eq!(status, expected, "{from}: {answer}");
  }

  assert_eq!(raised.lock().unwrap().len(), 1, "the refused filing raised nothing");
}
