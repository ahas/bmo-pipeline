//! A further instruction put on an item filed already (docs/api.md, 「assignments and jobs」): one save writes the
//! item's own words and the words the instruction was said in; what it names alone moves, what it leaves stands, and
//! the answer carries the judgement the save cannot make.

use agency_jobs::control::item_rewrites::{save_of, unsaid};
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use bmo_agency_client::{ConversationPiece, ItemRewriteAsk};
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

use crate::support::access::{front, rows, send};
use crate::support::grounds::seeded_with;
use crate::support::relations::Stub;
use crate::support::scratch::Scratch;

fn ask(named: &[(&str, &str)]) -> ItemRewriteAsk {
  let words = |key: &str| named.iter().find(|(at, _)| *at == key).map(|(_, said)| (*said).to_owned());

  ItemRewriteAsk {
    agent_name: "chat-agent".to_owned(),
    room: None,
    messages: vec![],
    item_id: 4546,
    goal: words("goal"),
    background: words("background"),
    found: words("found"),
    conversation: vec![],
    named: false,
    removing: vec![],
  }
}

fn piece(number: i64, said: &str) -> ConversationPiece {
  ConversationPiece {
    message_id: Some(number),
    speaker_name: "tester".to_owned(),
    at: Some(1_700_000_000_000 + number),
    text: said.to_owned(),
  }
}

/// The instruction's own words and the pieces this send added go in one body, and the actor is the supervisor the
/// send was carried by — never a name the model wrote; a field left out is written nowhere, so it stands.
#[test]
fn its_words_and_its_send_s_messages_are_one_save_and_what_it_leaves_out_stands() {
  let given = ask(&[
    ("goal", "The console shows the three first."),
    ("background", "It shows them at a phone's width."),
    ("found", "The console sorts by name in its list view."),
  ]);
  let body = save_of("chat-agent", &given, &[piece(31, "show the three first")]);

  assert_eq!(body["actorName"], "chat-agent");
  assert_eq!(body["goal"], "The console shows the three first.");
  assert_eq!(body["background"], "It shows them at a phone's width.");
  assert_eq!(body["found"], "The console sorts by name in its list view.");
  assert_eq!(body["conversation"][0]["messageId"], 31);

  let bare = save_of("chat-agent", &ask(&[]), &[]);

  assert_eq!(bare, json!({ "actorName": "chat-agent" }), "only the actor is said: {bare}");
}

// An item asked in a room other than its queue's takes a rewrite of its own words and none of the conversation.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_of_an_item_asked_elsewhere_saves_its_words_and_no_conversation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let jobs = format!("http://{}", listener.local_addr().unwrap());
  let saved: Arc<Mutex<Vec<Value>>> = Arc::default();
  let heard = saved.clone();
  let app = Router::new()
    .route(
      "/items/{id}",
      get(|| async { Json(json!({ "id": 52, "labels": { "asked-in": "-7" } })) }),
    )
    .route(
      "/items/{id}/rewrites",
      post(move |Json(body): Json<Value>| {
        heard.lock().unwrap().push(body);

        async { Json(json!({ "title": "t", "goal": "g2", "conversation": [] })) }
      }),
    );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let rewrite = async |words: Value| {
    let mut body = json!({ "agentName": "sup-seven", "itemId": 52, "room": -7,
      "conversation": [{ "speakerName": "tester", "text": "words of the room" }] });

    body.as_object_mut().unwrap().extend(words.as_object().unwrap().clone());

    send(port, reqwest::Method::POST, "/item-rewrites", None, None, body).await
  };

  let (status, answer) = rewrite(json!({})).await;

  assert_eq!((status, &answer["code"]), (400, &json!("bad-request")), "{answer}");
  assert!(saved.lock().unwrap().is_empty(), "nothing was saved");

  let (status, answer) = rewrite(json!({ "goal": "g2" })).await;

  assert_eq!(status, 200, "{answer}");
  assert!(answer["wordsRefused"].as_str().unwrap().contains("background"), "{answer}");
  assert_eq!(*saved.lock().unwrap(), [json!({ "actorName": "sup-seven", "goal": "g2" })]);

  let (status, answer) = rewrite(json!({ "conversation": [], "removing": [{ "messageId": 31 }] })).await;

  assert_eq!(status, 200, "{answer}");
  assert_eq!(saved.lock().unwrap()[1]["removing"], json!([{ "messageId": 31 }]));
}

// A message the call did not name is taken only from the item's own room or one linked to it, and the entries a
// rewrite takes out go with the save.
#[tokio::test(flavor = "multi_thread")]
async fn an_unnamed_message_is_added_only_from_the_item_s_room_or_one_linked_to_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let saved: Arc<Mutex<Vec<Value>>> = Arc::default();
  let heard = saved.clone();
  // Item 52 belongs to room -7, to which room -8 is linked; room -9 is linked to none.
  let app = Router::new()
    .route(
      "/items/{id}",
      get(|| async { Json(json!({ "id": 52, "scope": "project:1", "roomId": -7, "labels": {} })) }),
    )
    .route(
      "/items/{id}/rewrites",
      post(move |Json(body): Json<Value>| {
        heard.lock().unwrap().push(body);

        async { Json(json!({ "title": "t", "goal": "g2", "conversation": [] })) }
      }),
    )
    .route(
      "/rooms/{room}/program-room",
      get(|Path(room): Path<i64>| async move {
        Json(json!({ "programRoom": if room == -8 { Some(-7) } else { None } }))
      }),
    )
    .route(
      "/rooms/{room}/messages/{id}",
      get(|Path((_, id)): Path<(i64, i64)>| async move {
        match id {
          404 => Err(StatusCode::NOT_FOUND),
          _ => Ok(Json(json!({ "senderName": "tester", "text": "said", "sentAt": 1 }))),
        }
      }),
    );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let rewrite = async |room: i64, words: Value| {
    let mut body = json!({ "agentName": "sup-seven", "itemId": 52, "room": room });

    body.as_object_mut().unwrap().extend(words.as_object().unwrap().clone());

    let (status, answer) = send(port, reqwest::Method::POST, "/item-rewrites", None, None, body).await;

    assert_eq!(status, 200, "{answer}");

    (answer, saved.lock().unwrap().pop().unwrap())
  };
  let unnamed = json!({ "goal": "g2", "messages": [31] });

  let (answer, body) = rewrite(-9, unnamed.clone()).await;

  assert!(body.get("conversation").is_none(), "{body}");
  assert!(answer["wordsRefused"].as_str().unwrap().contains("answering"), "{answer}");

  for room in [-7, -8] {
    let (answer, body) = rewrite(room, unnamed.clone()).await;

    assert_eq!(body["conversation"][0]["messageId"], 31, "room {room}: {answer}");
  }

  let (_, body) = rewrite(-9, json!({ "goal": "g2", "messages": [31], "named": true })).await;

  assert_eq!(body["conversation"][0]["messageId"], 31);

  let (_, body) = rewrite(-9, json!({ "removing": [{ "messageId": 31 }] })).await;

  assert_eq!(body, json!({ "actorName": "sup-seven", "removing": [{ "messageId": 31 }] }));

  let unknown = json!({ "agentName": "sup-seven", "itemId": 52, "room": -7, "goal": "g2", "messages": [404],
                        "named": true });
  let (status, answer) = send(port, reqwest::Method::POST, "/item-rewrites", None, None, unknown).await;

  assert_eq!((status, &answer["code"]), (422, &json!("unknown-message")), "{answer}");
  assert!(saved.lock().unwrap().is_empty(), "nothing was saved");
}

#[test]
fn an_instruction_naming_nothing_says_what_to_name() {
  let refused = unsaid(4546);

  assert_eq!(refused.status, StatusCode::BAD_REQUEST);
  assert!(
    refused.error.contains("goal")
      && refused.error.contains("background")
      && refused.error.contains("found"),
    "{}",
    refused.error
  );
}

/// The rule the save leaves to its orderer is said with the goal as the save left it, and it names the three
/// judgements: the stage standing, the work behind the work, and a new item where the goal cannot hold the ask.
#[test]
fn the_answer_carries_the_judgement_the_save_cannot_make() {
  let owes =
    policy::fill_marks(&JOB_REVIEW.rewrite_owes, &[("goal", "The console shows the three first.")]);

  assert!(owes.contains("The console shows the three first."), "{owes}");
  assert!(owes.contains("stage under way stands"), "{owes}");
  assert!(owes.contains("stop_job"), "{owes}");
  assert!(owes.contains("new item"), "{owes}");
  assert!(owes.contains("widens no step"), "a note is told as well: {owes}");
  assert!(!owes.contains('{'), "every mark is filled: {owes}");
}
