//! An item a supervisor files (docs/api.md, 「assignments and jobs」): its room the turn's, raised as its account's own
//! word only where the turn is that person's, `ordered-by` stamped with the filing supervisor, any such label the
//! call names let go, the repository it names written as its `assigneeName`, where a launch reads it, and no item for an
//! agent carrying no turn.

use agency_jobs::control::item_filings::{item_of, refuse_brief, turn_words};
use agency_server::hooks::{Remote, register_remote};
use agency_server::mcp::tools;
use agency_server::openapi::openapi;
use agency_server::queue::room_queue::{Declined, RoomPlace, RoomQueue, RoomQueueAnswer, RoomQueueAsk};
use agency_server::turn_marks;
use agency_server::turn_marks::Mark;
use bmo_agency_client::{ConversationPiece, ItemFilingAsk};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::support::access::{front, rows, send};
use crate::support::grounds::seeded_with;
use crate::support::relations::Stub;
use crate::support::scratch::Scratch;
use crate::support::standing;

fn ask(labels: &[(&str, &str)]) -> ItemFilingAsk {
  ItemFilingAsk {
    agent_name: "chat-agent".to_owned(),
    place: None,
    title: "Mend the guard".to_owned(),
    goal: "The guard refuses a good command again, once.".to_owned(),
    background: None,
    found: None,
    conversation: vec![],
    brief: None,
    queue_name: "todo".to_owned(),
    repository: None,
    priority: None,
    assignee_name: Some("helper".to_owned()),
    requester_name: Some("a member".to_owned()),
    labels: labels.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect(),
  }
}

#[test]
fn the_room_is_the_turn_s_and_the_labels_agency_s() {
  let owner = item_of(
    &ask(&[("lane", "repair")]),
    Mark {
      chat_id: -9_000_000_000_003,
      privileged: true,
      answers: Vec::new(),
    },
    &[],
    None,
  )
  .unwrap();

  assert_eq!(owner["scope"], "-9000000000003");
  assert_eq!(owner["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
  assert_eq!((&owner["assigneeName"], &owner["queueName"]), (&json!("helper"), &json!("todo")));
  assert!(owner.get("priority").is_none(), "a field the call left out is left out");

  // An `account` or `ordered-by` the call names is let go, the filing supervisor's own name standing in its place.
  let other = item_of(
    &ask(&[("account", "7"), ("ordered-by", "another-agent"), ("lane", "repair")]),
    Mark {
      chat_id: -5,
      privileged: false,
      answers: Vec::new(),
    },
    &[],
    None,
  )
  .unwrap();

  assert_eq!(other["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
  assert_eq!(other["scope"], "-5");
}

const TURN: Mark = Mark {
  chat_id: -5,
  privileged: false,
  answers: Vec::new(),
};

#[test]
fn an_item_naming_a_repository_goes_where_a_launch_reads_it_and_host_work_names_none() {
  let in_repository = ItemFilingAsk {
    repository: Some(" web ".to_owned()),
    assignee_name: None,
    labels: [("series".to_owned(), "rustsec-2026-0101".to_owned())].into(),
    ..ask(&[])
  };
  let item = item_of(&in_repository, TURN, &[], None).unwrap();

  assert_eq!(item["assigneeName"], "web", "{item}");
  assert_eq!(item["labels"], json!({ "series": "rustsec-2026-0101", "ordered-by": "chat-agent" }));
  assert!(item.get("repository").is_none(), "the repository travels as the assignee alone: {item}");

  // Naming the same assignee beside it changes nothing.
  let same = ItemFilingAsk {
    assignee_name: Some("web".to_owned()),
    ..in_repository.clone()
  };

  assert_eq!(item_of(&same, TURN, &[], None).unwrap()["assigneeName"], "web");

  // Host work names no repository, and its item no assignee.
  let host = ItemFilingAsk {
    assignee_name: None,
    ..ask(&[])
  };
  let item = item_of(&host, TURN, &[], None).unwrap();

  assert!(item.get("assigneeName").is_none(), "{item}");

  // An assignee other than the repository it names is refused.
  let apart = ItemFilingAsk {
    assignee_name: Some("helper".to_owned()),
    ..in_repository
  };
  let refused = item_of(&apart, TURN, &[], None).unwrap_err();

  assert!(refused.contains("helper") && refused.contains("web"), "{refused}");
}

#[test]
fn the_file_item_tool_takes_the_repository_and_its_skill_says_how_work_across_repositories_is_filed() {
  let listed = tools(Some("chat-agent"), None);
  let file_item = listed.iter().find(|tool| tool.name == "file_item").expect("file_item is listed");
  let input = &openapi()["components"]["schemas"]["FileItem"];

  let skill =
    std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../agency/skills/bmo-agency/SKILL.md"))
      .unwrap();

  assert!(input["properties"]["repository"].is_object(), "{input}");
  assert!(file_item.description.contains("File an item"), "{}", file_item.description);
  assert!(
    skill.contains("its label `repositories` naming every one"),
    "the skill says how work across repositories is filed"
  );
}

#[test]
fn a_turn_s_mark_stands_until_that_turn_ends_and_a_newer_one_stands_past_an_older_end() {
  let mark = Mark {
    chat_id: 7,
    privileged: true,
    answers: vec![41, 42],
  };

  turn_marks::carrying("marked-agent", "run-1", mark.clone());
  assert_eq!(turn_marks::of("marked-agent"), Some(mark.clone()));

  turn_marks::carrying(
    "marked-agent",
    "run-2",
    Mark {
      privileged: false,
      ..mark.clone()
    },
  );
  turn_marks::ended("marked-agent", "run-1");
  assert_eq!(
    turn_marks::of("marked-agent"),
    Some(Mark {
      privileged: false,
      ..mark.clone()
    })
  );

  turn_marks::ended("marked-agent", "run-2");
  assert_eq!(turn_marks::of("marked-agent"), None);
}

// A room's own program and the supervisor's main one carry their turns at once, each kept by its place, so
// neither turn starting or ending touches the other's, and a call answers for the program it came from
// (docs/supervisors.md, 「A room with a program of its own」).
#[test]
fn a_rooms_own_program_and_the_main_one_carry_their_turns_apart() {
  let agent = "two-program-agent";
  let own =
    agency_server::herdr_backend::program_place(agent, &agent_session::Scope::OwnRoom("-129".into()));
  let main = agency_server::herdr_backend::program_place(agent, &agent_session::Scope::Room("-129".into()));
  let private = Mark {
    chat_id: 56,
    privileged: true,
    answers: vec![1],
  };
  let room = Mark {
    chat_id: -129,
    privileged: false,
    answers: vec![2],
  };

  assert_eq!((own.as_str(), main.as_str()), ("own--129_two-program-agent", agent));

  turn_marks::carrying(&main, "run-private", private.clone());
  turn_marks::carrying(&own, "run-room", room.clone());

  assert_eq!(turn_marks::of_caller(agent, None), Some(private.clone()));
  assert_eq!(turn_marks::of_caller(agent, Some(&own)), Some(room.clone()));
  assert_eq!(
    turn_marks::of_caller(agent, Some("own--129_another-agent")),
    None,
    "another supervisor's room program carries no turn of this one's"
  );
  assert_eq!(
    turn_marks::of_caller(agent, Some("apart-elsewhere")),
    Some(private.clone()),
    "a place that is no room's own answers for the main program"
  );

  turn_marks::ended(&own, "run-room");
  assert_eq!(
    turn_marks::of_caller(agent, None),
    Some(private.clone()),
    "the room's end left the main turn"
  );
  assert_eq!(turn_marks::of_caller(agent, Some(&own)), None);

  turn_marks::carrying(&own, "run-room-2", room.clone());
  turn_marks::ended(&main, "run-private");
  assert_eq!(
    turn_marks::of_caller(agent, Some(&own)),
    Some(room),
    "the main end left the room's turn"
  );
  assert_eq!(turn_marks::of_caller(agent, None), None);

  turn_marks::ended(&own, "run-room-2");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_carrying_no_turn_files_no_item() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();

  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{}/item-filings", server.port))
    .bearer_auth(token)
    .json(&ask(&[]))
    .send()
    .await
    .unwrap();
  let status = answer.status().as_u16();
  let body: Value = answer.json().await.unwrap_or(Value::Null);

  assert_eq!((status, body["code"].as_str()), (409, Some("no-turn")), "{body}");
}

// An item a supervisor files is labelled with the account the supervisor is filed under, so that account's console
// reads it as theirs; one of a supervisor of the platform's carries no account (docs/api.md, 「agent filings」).
#[test]
fn a_filed_item_carries_its_supervisor_s_account_where_it_has_one() {
  use agency_jobs::control::item_filings::with_account;

  let item = item_of(&ask(&[("lane", "repair")]), TURN, &[], None).unwrap();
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

// A filing acts for the account's person only on a turn that is that person's own word, so the job service opens
// it at once as theirs; any other turn, and a supervisor of the platform's, acts for nobody (docs/api.md,
// 「agent filings」).
#[test]
fn a_filing_acts_for_its_account_only_on_that_person_s_own_turn() {
  use agency_jobs::control::item_filings::acting_for;

  let own = Mark {
    privileged: true,
    ..TURN
  };

  assert_eq!(acting_for(&own, Some(65)), Some(65));
  assert_eq!(acting_for(&TURN, Some(65)), None);
  assert_eq!(acting_for(&own, None), None);
}

// ── the item's own words, and the words of the turn that asked for it ──────────────────────────────────────

use axum::Router;
use axum::extract::Path as Route;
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

fn marked(answers: &[i64]) -> Mark {
  Mark {
    chat_id: -7,
    privileged: false,
    answers: answers.to_vec(),
  }
}

/// The receiver, holding the room's messages by their numbers; what it was asked for is kept.
async fn receiver(held: Vec<(i64, Value)>) -> (BTreeMap<String, String>, Arc<Mutex<Vec<String>>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let held = Arc::new(Mutex::new(held));
  let asked = Arc::new(Mutex::new(Vec::new()));
  let (served, heard) = (held.clone(), asked.clone());

  let app = Router::new().route(
    "/rooms/{room}/messages/{number}",
    get(move |Route((room, number)): Route<(i64, i64)>| {
      let served = served.clone();
      let heard = heard.clone();

      async move {
        heard.lock().unwrap().push(format!("{room}/{number}"));

        match served.lock().unwrap().iter().find(|(at, _)| *at == number).map(|(_, one)| one.clone()) {
          Some(message) => axum::http::Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(serde_json::to_string(&message).unwrap()))
            .unwrap(),
          None => StatusCode::NOT_FOUND.into_response(),
        }
      }
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (
    BTreeMap::from([
      ("BMO_RECEIVER_URL".to_owned(), format!("http://127.0.0.1:{port}")),
      ("BMO_RECEIVER_TOKEN".to_owned(), "secret".to_owned()),
    ]),
    asked,
  )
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
  let said = item_of(&with_words, TURN, &[piece(21, "tester", "mend the guard")], None).unwrap();

  assert_eq!(said["goal"], "The guard refuses a good command again, once.");
  assert_eq!(said["background"], "The guard stands before every launch.", "trimmed as written");
  assert_eq!(said["conversation"][0]["messageId"], 21);
  assert_eq!(said["conversation"][0]["speakerName"], "tester");
  assert_eq!(said["conversation"][0]["at"], 1_700_000_000_021_i64);
  assert!(said.get("brief").is_none(), "nothing writes an item's one older text: {said}");

  let bare = item_of(&ask(&[]), TURN, &[], None).unwrap();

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
async fn the_turn_s_own_messages_are_copied_in_the_order_they_were_said() {
  let (vars, asked) = receiver(vec![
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

  let (pieces, refused) = turn_words(&vars, &ask.conversation, &marked(&[23, 21, 22])).await;

  assert_eq!(refused, None, "every message answered");
  assert_eq!(
    pieces,
    vec![piece(21, "tester", "mend the guard, please"), piece(22, "chat-agent", "filing it now")]
  );
  assert_eq!(*asked.lock().unwrap(), ["-7/21", "-7/22", "-7/23"], "each read once, in order");
}

#[tokio::test]
async fn words_that_came_to_be_read_are_the_caller_s_own_and_nothing_else_is_asked() {
  let (vars, asked) = receiver(vec![message(21, "tester", "the room's own words")]).await;
  let named = ItemFilingAsk {
    conversation: vec![piece(0, "orderer", "a word handed outside the room")],
    ..ask(&[])
  };

  let (pieces, refused) = turn_words(&vars, &named.conversation, &marked(&[21])).await;

  assert_eq!(pieces, named.conversation, "what the caller named stands as it gave them");
  assert_eq!(refused, None);
  assert!(asked.lock().unwrap().is_empty(), "nothing was read beside what was named");
}

#[tokio::test]
async fn a_turn_with_nothing_to_answer_writes_no_words_and_says_nothing() {
  let (vars, asked) = receiver(vec![]).await;
  let ask = ask(&[]);

  let (pieces, refused) = turn_words(&vars, &ask.conversation, &marked(&[])).await;

  assert!(pieces.is_empty() && refused.is_none(), "{pieces:?} {refused:?}");
  assert!(asked.lock().unwrap().is_empty(), "nothing to read, so nothing asked");
}

/// A filing is never held up by a reading that failed: the item goes without the words, and the filer is told
/// which reading failed and what to do where the words matter.
#[tokio::test]
async fn words_that_cannot_be_read_are_said_and_the_filing_goes_on() {
  let ask = ask(&[]);
  let (pieces, refused) = turn_words(&BTreeMap::new(), &ask.conversation, &marked(&[21])).await;

  assert!(pieces.is_empty(), "{pieces:?}");
  let said = refused.expect("no receiver is named");

  assert!(said.contains("BMO_RECEIVER_URL"), "{said}");

  let (vars, _) = receiver(vec![]).await;
  let (pieces, refused) = turn_words(&vars, &ask.conversation, &marked(&[404])).await;

  assert!(pieces.is_empty(), "{pieces:?}");
  assert_eq!(refused, None, "a message the room does not hold is no reading that failed");
}

// ── the queue a room's owner answers (docs/api.md, 「Hook points」, `room-queue`) ────────────────────────────

/// The job service, answering each item raised with what it was sent; the items are kept.
async fn job_service() -> (String, Arc<Mutex<Vec<Value>>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let raised: Arc<Mutex<Vec<Value>>> = Arc::default();
  let heard = raised.clone();
  let app = Router::new().route(
    "/items",
    axum::routing::post(move |axum::Json(item): axum::Json<Value>| {
      let heard = heard.clone();

      async move {
        heard.lock().unwrap().push(item.clone());

        (
          StatusCode::CREATED,
          axum::Json(json!({ "id": 9, "state": "draft", "scope": item["scope"] })),
        )
      }
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (address, raised)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_goes_where_the_room_s_owner_answers_and_nowhere_it_did_not() {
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

  let port = front(ground.clone()).await;
  let file = || {
    send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": "sup-seven", "title": "t", "goal": "g", "queueName": "todo",
              "repository": "repo-seven", "labels": { "repositories": "repo-seven" } }),
    )
  };

  turn_marks::carrying("sup-seven", "run-room-queue", marked(&[]));

  // Nobody registered: the queue the call names, under the turn's room.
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
      })
    }
  });

  let (status, answer) = file().await;

  assert_eq!((status, &answer["scope"]), (201, &json!("project:3")), "{answer}");
  assert_eq!(
    *asked.lock().unwrap(),
    [RoomQueueAsk {
      room: -7,
      account: Some(7),
      repository: Some("repo-seven".to_owned()),
      repositories: vec!["repo-seven".to_owned()],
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
    .map(|item| (item["queueName"].clone(), item["scope"].clone()))
    .collect();

  assert_eq!(places, [(json!("todo"), json!("-7")), (json!("project-3"), json!("project:3"))]);

  turn_marks::ended("sup-seven", "run-room-queue");
}

#[test]
fn a_room_s_owner_is_asked_and_answers_in_the_contract_s_words() {
  let ask = RoomQueueAsk {
    room: -7,
    account: None,
    repository: None,
    repositories: vec![],
  };
  let read = |answer: Value| serde_json::from_value::<RoomQueueAnswer>(answer).ok();

  assert_eq!(
    serde_json::to_value(ask).unwrap(),
    json!({ "room": -7, "account": null, "repository": null, "repositories": [] })
  );
  assert_eq!(
    read(json!({ "queueName": "project-3", "scope": "project:3" })),
    Some(RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
    }))
  );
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
