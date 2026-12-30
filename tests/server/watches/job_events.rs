//! The job service's events told to an item's orderer (docs/agent-control.md, 「An item's change is told to its
//! orderer」): an item closed by somebody other than its orderer, a question naming the account that answers it
//! told in that account's private room, a run's question asked and withdrawn once a
//! reply settles it, a question past its due time told to the question's orderer, each once; a job's question the
//! job service put to the owner once the supervisor's minute passed told to its orderer once, by the change that
//! moved it; a question settled
//! on its recommendation told to its orderer and one a person or the supervisor settled not; and a pass
//! with no cursor, or one past the window, telling nothing of what it passed but the commits still waiting to go
//! live; a commit waiting for its deployment told once for each commit, never again on another change, a start or
//! the sender's retelling; a question past its due time taken again owing its parked job's notice again; and a
//! note added to the item of a running job kept for that job before the cursor moves past it, and offered to its
//! working send; a held item's ended wait told once to its orderer; and an item's title asked of the gate as the
//! item is raised or changed.

use std::sync::Arc;

use agency_jobs::watches::deploy_flush::{LAST_KEY, flush};
use agency_jobs::watches::job_events::{CURSOR_KEY, DEPLOY_OWED, QUESTION_OWED};
use agency_server::control::Front;
use agency_server::outbox::owed;
use agency_server::queue::settings;
use serde_json::{Value, json};

use crate::server::after_work::Held;
use crate::server::watches::deploy_flush::StandIn;
use crate::server::watches::goal_waits::{deploying, goal, ordered_by, under};
use crate::support::grounds::FRONT_TOKEN;
use crate::support::peers::{Peers, item, stand};
use crate::support::rows::{repository, supervisor};
use crate::support::scratch::Scratch;

// The pass with no gate deployed, so a word for a job goes as written. The front stands on a home of the pass's
// own, taken down with it: an ask's answer is carried across the server's own boundary.
async fn pass(
  db: &sea_orm::DatabaseConnection,
  vars: &std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  agency_jobs::watches::job_events::pass(db, vars, &crate::support::gates::none(), &front).await
}

fn event(id: i64, kind: &str, data: Value) -> Value {
  json!({ "id": id, "kind": kind, "at": id, "data": data })
}

fn closed(id: i64, item_id: i64, by: Option<&str>) -> Value {
  event(
    id,
    "item.changed",
    item(item_id, "done", json!({ "previousState": "leased", "changedBy": by, "raisedBy": 70 })),
  )
}

#[tokio::test]
async fn a_pass_with_no_cursor_tells_nothing_it_passed_and_keeps_the_last_number() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  peers.lock().unwrap().events = vec![closed(3, 71, Some("someone")), closed(4, 72, Some("someone"))];

  pass(db, &vars).await.unwrap();

  assert!(peers.lock().unwrap().instructed().is_empty());
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("4"));

  let asked = peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .find(|call| call.path == "/events")
    .unwrap()
    .query
    .clone();

  assert!(
    asked.contains("kinds=item.created%2Citem.changed%2Citem.wait-ended%2Cnote.created%2Cquestion.created"),
    "{asked}"
  );
  assert!(!asked.contains("after="), "no cursor reads from the oldest: {asked}");

  // An empty window starts the cursor at nothing, so what comes next is told.
  let scratch = Scratch::new().await;
  let (_, empty) = stand().await;

  pass(scratch.db(), &empty).await.unwrap();
  assert_eq!(settings::get(scratch.db(), CURSOR_KEY).await.unwrap().as_deref(), Some("0"));
}

#[tokio::test]
async fn an_item_closed_by_somebody_else_is_told_once_to_its_orderer_and_its_own_close_is_not() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  supervisor(db, "chat", &[]).await;
  settings::set(db, CURSOR_KEY, "10").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    // 70 holds the room: its requester is the person the work was asked for, its `ordered-by` label the
    // supervisor that speaks a notice of it.
    held.items.insert(
      70,
      item(
        70,
        "done",
        json!({
          "scope": "-700",
          "requesterName": "agent-a",
          "labels": { "ordered-by": "supervisor-a" },
        }),
      ),
    );
    held.events = vec![
      closed(11, 71, Some("someone")),
      closed(12, 72, Some("agent-a")),
      closed(13, 73, Some("chat")),
      closed(16, 76, Some("agency")),
      event(
        14,
        "item.changed",
        item(74, "held", json!({ "previousState": "open", "changedBy": "x" })),
      ),
      event(15, "item.changed", item(75, "done", json!({ "previousState": null, "changedBy": "x" }))),
    ];
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "only the close by somebody else, once: {told:?}");
  assert_eq!(
    told[0]["ridesForGood"], true,
    "a close with nothing kept to do rides with the next round"
  );
  assert_eq!(
    (
      &told[0]["kind"],
      &told[0]["events"],
      &told[0]["room"],
      &told[0]["sort"],
      &told[0]["agentName"]
    ),
    (
      &json!("item-closed:71"),
      &json!(["item-closed:#71"]),
      &json!(-700),
      &json!("job"),
      &json!("supervisor-a")
    ),
    "the notice of the parent's room is spoken by the supervisor that ordered that item"
  );
  assert_eq!(told[0]["said"]["order"], "Job#71 closed: done");
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("16"));
}

// The job service tells a held item's ended wait as the item waited on changes: the event is owed once to the held
// item's orderer with its reason and its moments, and one whose notices are off, or that no longer stands held,
// owes nothing.
#[tokio::test]
async fn an_orderer_s_own_close_is_told_only_for_what_it_keeps_to_do_after_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let home = tempfile::TempDir::new().unwrap();
  let mut ground = crate::support::grounds::ground_on(db.clone(), home.path());

  ground.peers.brain = Arc::new(Held::holding(&[(71, 11, "Tell the owner"), (73, 12, "Tell again")]));

  let front = Arc::new(Front::new(FRONT_TOKEN.to_owned(), Arc::new(ground)).unwrap());

  supervisor(db, "chat", &[]).await;
  settings::set(db, CURSOR_KEY, "10").await.unwrap();
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "ended_at", "prompt")
         VALUES (1, 73, 9, 'agent-a', 1, 'w1', 'ended', 0, 1, '')"#,
      vec![],
    )
    .await;
  peers.lock().unwrap().events = [(11, 71), (12, 72), (13, 73)]
    .map(|(id, item_id)| {
      let changed =
        json!({ "previousState": "leased", "changedBy": "chat", "labels": { "ordered-by": "chat" } });

      event(id, "item.changed", item(item_id, "done", changed))
    })
    .into();

  agency_jobs::watches::job_events::pass(db, &vars, &crate::support::gates::none(), &front)
    .await
    .unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "a close with nothing kept tells its own orderer nothing: {told:?}");
  assert_eq!(told[0]["kind"], "item-closed:71");
  assert_eq!(
    told[0]["ridesForGood"],
    Value::Null,
    "what is kept to do after a close no job worked wakes"
  );
  assert_eq!(told[1]["kind"], "item-closed:73");
  assert_eq!(told[1]["ridesForGood"], true, "what is kept to do after a close a job worked rides");

  let said = told[0]["said"]["order"].as_str().unwrap();

  assert!(said.starts_with("Job#71 closed: done; "), "{said}");
  assert!(said.contains("memory 11: Tell the owner"), "{said}");
}

#[tokio::test]
async fn a_held_item_s_ended_wait_is_told_once_to_its_orderer_as_the_job_service_tells_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "10").await.unwrap();

  {
    let mut held = peers.lock().unwrap();
    let hold = json!({ "reason": "starts once #4745 is live", "callerName": "lead", "at": 1,
      "waitsFor": [{ "item": 4745, "until": "live", "outcome": "met", "endedAt": 9 }] });

    held.events = vec![
      event(
        11,
        "item.wait-ended",
        item(4755, "held", json!({ "scope": "-4700", "hold": hold.clone() })),
      ),
      event(
        12,
        "item.wait-ended",
        item(
          4756,
          "held",
          json!({ "scope": "-4700", "hold": hold.clone(), "noticesOff": { "reason": "x" } }),
        ),
      ),
      event(13, "item.wait-ended", item(4757, "open", json!({ "scope": "-4700", "hold": null }))),
    ];
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "the held item whose notices are on, once: {told:?}");
  assert_eq!((&told[0]["kind"], &told[0]["room"]), (&json!("item-wait-ended:4755"), &json!(-4700)));

  let order = told[0]["said"]["order"].as_str().unwrap();

  assert!(
    order.contains("starts once #4745 is live") && order.contains("Job#4745 to go live (it came)"),
    "{order}"
  );
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("13"));
}

// An item opened, its lease taken or given back by somebody else, and its lease run out are each told once to its
// orderer; the orderer's own move and a lease a job of agency's holds tell nothing.
#[tokio::test]
async fn an_item_opened_or_its_lease_moved_by_somebody_else_is_told_once_to_its_orderer() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let moved = |id: i64, item_id: i64, state: &str, was: &str, by: &str| {
    event(
      id,
      "item.changed",
      item(item_id, state, json!({ "previousState": was, "changedBy": by, "raisedBy": 70 })),
    )
  };

  settings::set(db, CURSOR_KEY, "10").await.unwrap();
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt")
         VALUES (1, 85, 9, 'agent-a', 1, 'w1', 'running', 0, '')"#,
      vec![],
    )
    .await;

  {
    let mut held = peers.lock().unwrap();

    held
      .items
      .insert(70, item(70, "done", json!({ "scope": "-700", "requesterName": "agent-a" })));
    held.events = vec![
      moved(11, 81, "open", "draft", "someone"),
      moved(12, 82, "open", "draft", "agent-a"),
      moved(13, 83, "leased", "open", "someone"),
      moved(14, 84, "open", "leased", "bmo-job"),
      moved(15, 85, "open", "leased", "bmo-job"),
      moved(17, 87, "open", "draft", "agency"),
      event(
        16,
        "item.created",
        item(86, "open", json!({ "previousState": null, "changedBy": "someone", "raisedBy": 70 })),
      ),
    ];
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told: Vec<Value> =
    peers.lock().unwrap().instructed().iter().map(|told| told["kind"].clone()).collect();

  assert_eq!(
    told,
    [
      json!("item-opened:81"),
      json!("item-lease-changed:83"),
      json!("item-lease-expired:84"),
      json!("item-opened:86")
    ],
    "the orderer's own approval, agency's own move and a lease a running job holds tell nothing"
  );

  let rides: Vec<Value> = peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .map(|told| told["ridesForGood"].clone())
    .collect();

  assert_eq!(
    rides,
    [json!(true), json!(true), Value::Null, json!(true)],
    "a lease that ran out wakes the orderer, the other moves ride"
  );
}

#[tokio::test]
async fn a_question_is_told_to_its_orderer_withdrawn_once_settled_and_told_to_its_orderer_again_when_due() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "20").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(80, item(80, "done", json!({ "scope": "-800" })));
    held.items.insert(81, item(81, "leased", json!({ "labels": { "raised-by": "80" } })));
    held.events = vec![
      event(
        21,
        "question.created",
        json!({ "id": 5, "itemId": 81, "text": "which one?", "choices": ["a", "b"] }),
      ),
      event(
        22,
        "question.created",
        json!({ "id": 6, "scope": "-900", "text": "on its own", "choices": [] }),
      ),
      event(
        22,
        "question.created",
        json!({ "id": 7, "itemId": 81, "text": "put by its asker", "choices": ["a", "b"], "toldByAsker": true }),
      ),
      event(
        23,
        "question.due",
        json!({ "id": 6, "scope": "-900", "text": "on its own", "choices": [] }),
      ),
      event(
        24,
        "reply.created",
        json!({ "id": 1, "questionId": 5, "settles": false, "text": "a word" }),
      ),
    ];
  }

  pass(db, &vars).await.unwrap();

  {
    let held = peers.lock().unwrap();
    let told = held.instructed();

    assert_eq!(told.len(), 3, "{told:?}");
    assert_eq!(
      (&told[0]["kind"], &told[0]["events"], &told[0]["room"]),
      (&json!("question-awaits-answer:5"), &json!(["question-awaits-answer:#5"]), &json!(-800)),
      "the question's item's orderer, up the chain"
    );
    assert_eq!(told[0]["said"]["order"], "#5 on Job#81 awaits an answer");
    assert_eq!(told[1]["room"], json!(-900), "a question on its own: the room its scope names");
    assert_eq!(
      (&told[2]["kind"], &told[2]["events"], &told[2]["room"], &told[2]["sort"]),
      (
        &json!("job-question-due:6"),
        &json!(["job-question-due:#6"]),
        &json!(-900),
        &json!("job")
      ),
      "a question past its due time: an instruction to the question's orderer"
    );
    assert!(held.withdrawn().is_empty(), "a word that settles nothing withdraws nothing");
  }

  let question = owed(db, &format!("{QUESTION_OWED}5")).await.unwrap().remove("").unwrap();

  assert!(question.told_at.is_some(), "the question's row kept, told");

  peers.lock().unwrap().events.push(event(
    25,
    "reply.created",
    json!({ "id": 2, "questionId": 5, "settles": true, "choice": "a" }),
  ));
  pass(db, &vars).await.unwrap();
  assert!(owed(db, &format!("{QUESTION_OWED}5")).await.unwrap().is_empty(), "its row let go");

  let held = peers.lock().unwrap();

  assert_eq!(held.withdrawn(), ["1"], "the settled question's instruction withdrawn");
  assert_eq!(held.instructed().len(), 3, "nothing told twice");
}

#[tokio::test]
async fn a_question_naming_the_account_that_answers_is_told_in_that_account_s_private_room() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "20").await.unwrap();
  supervisor(db, "sv-4", &[("owner_account", 4i64.into())]).await;

  {
    let mut held = peers.lock().unwrap();

    held.private_rooms.insert(4, -400);
    held.items.insert(80, item(80, "leased", json!({ "scope": "-800" })));
    held.events = vec![
      event(
        21,
        "question.created",
        json!({ "id": 5, "itemId": 80, "addresseeAccount": "4", "text": "on the owner's machine", "choices": ["a"] }),
      ),
      event(
        22,
        "question.created",
        json!({ "id": 6, "itemId": 80, "addresseeAccount": "9", "text": "of a roomless account", "choices": ["a"] }),
      ),
    ];
  }

  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "{told:?}");
  assert_eq!(
    told[0]["room"],
    json!(-400),
    "the private room of the account that answers, not the item's orderer"
  );
  assert_eq!(told[0]["agentName"], "sv-4", "in the voice of that account's supervisor");
  assert_eq!(told[1]["room"], json!(-800), "an account keeping no private room: the item's orderer");

  // A receiver that cannot say the account's room holds the question for the next pass, never sends it elsewhere.
  settings::set(db, CURSOR_KEY, "22").await.unwrap();
  {
    let mut held = peers.lock().unwrap();

    held.failing.insert("/accounts/4/private-room".to_owned());
    held.events.push(event(
      23,
      "question.created",
      json!({ "id": 7, "itemId": 80, "addresseeAccount": "4", "text": "asked again", "choices": ["a"] }),
    ));
  }

  assert!(pass(db, &vars).await.is_err());
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("22"));
  assert_eq!(peers.lock().unwrap().instructed().len(), 2, "nothing told while the room is unknown");

  peers.lock().unwrap().failing.clear();
  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(
    (told.len(), &told[2]["room"]),
    (3, &json!(-400)),
    "told in the account's room once it answers"
  );
}

// A question the supervisor moved to the owner tells nobody: the supervisor tells him itself. The job service never
// moves one to him on its own.
#[tokio::test]
async fn a_supervisor_s_move_of_a_question_to_the_owner_owes_no_instruction() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "50").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(90, item(90, "leased", json!({ "scope": "-950" })));
    held.events = vec![event(
      51,
      "question.changed",
      json!({ "id": 10, "itemId": 90, "text": "x", "choices": ["a", "b"], "addressee": "person",
              "readdressedBy": "chat", "readdressedAt": 51 }),
    )];
  }

  pass(db, &vars).await.unwrap();

  assert!(peers.lock().unwrap().instructed().is_empty());
}

#[tokio::test]
async fn a_question_settled_on_its_recommendation_owes_its_orderer_one_instruction_and_a_person_s_settle_none()
 {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "90").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(95, item(95, "leased", json!({ "scope": "-950" })));
    held.questions.push(json!({ "id": 40, "itemId": 95, "state": "answered" }));
    held.questions.push(json!({ "id": 41, "itemId": 96, "state": "answered" }));
    held.events = vec![
      event(
        91,
        "reply.created",
        json!({
          "id": 3, "questionId": 40, "settles": true, "choice": "b", "text": "b", "actorName": "due time",
          "source": "recommendation", "why": "b keeps the contract"
        }),
      ),
      event(
        92,
        "reply.created",
        json!({
          "id": 4, "questionId": 41, "settles": true, "choice": null, "text": "write it fresh",
          "actorName": "due time", "source": "recommendation", "why": "nothing to keep"
        }),
      ),
      event(
        93,
        "reply.created",
        json!({ "id": 5, "questionId": 42, "settles": true, "choice": "a", "actorName": "tester", "source": "person" }),
      ),
      event(
        94,
        "reply.created",
        json!({ "id": 6, "questionId": 43, "settles": true, "choice": "a", "actorName": "qa-admin", "source": "supervisor" }),
      ),
    ];
  }

  pass(db, &vars).await.unwrap();

  let held = peers.lock().unwrap();
  let told = held.instructed();

  assert_eq!(
    told.len(),
    2,
    "one for each settle on a recommendation, none for a person's or a supervisor's"
  );
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (
      &json!("job-question-settled:40"),
      &json!(["job-question-settled:#40"]),
      &json!(-950),
      &json!("job")
    ),
    "in the room of the question's item's orderer"
  );
  assert_eq!(
    (&told[1]["kind"], &told[1]["room"]),
    (&json!("job-question-settled:41"), &Value::Null),
    "an item the job service does not answer for: the owner's private room"
  );
}

#[tokio::test]
async fn a_cursor_past_the_window_reads_again_from_the_oldest_telling_nothing_it_passed() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "5").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.window_from = 30;
    held.events = vec![closed(30, 71, Some("someone")), closed(31, 72, Some("someone"))];
  }

  pass(db, &vars).await.unwrap();

  assert!(peers.lock().unwrap().instructed().is_empty());
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("31"));
}

#[tokio::test]
async fn an_event_whose_notice_could_not_be_owed_holds_the_cursor_before_it_until_it_is() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "40").await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(82, item(82, "leased", json!({ "scope": "-820" })));
    // The item the second question stands on cannot be read: its orderer is not found.
    held.failing.insert("/items/83".to_owned());
    held.events = vec![
      event(41, "question.created", json!({ "id": 8, "itemId": 82, "text": "first", "choices": [] })),
      event(
        42,
        "question.created",
        json!({ "id": 9, "itemId": 83, "text": "second", "choices": [] }),
      ),
      closed(43, 84, Some("someone")),
    ];
  }

  assert!(pass(db, &vars).await.is_err());
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("41"));
  assert_eq!(peers.lock().unwrap().instructed().len(), 1, "only the event before it told");

  peers.lock().unwrap().failing.clear();
  pass(db, &vars).await.unwrap();

  let kinds: Vec<Value> =
    peers.lock().unwrap().instructed().iter().map(|told| told["kind"].clone()).collect();

  assert_eq!(
    kinds,
    [
      json!("question-awaits-answer:8"),
      json!("question-awaits-answer:9"),
      json!("item-closed:84")
    ]
  );
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("43"));
}

#[tokio::test]
async fn a_commit_waiting_to_go_live_stays_owed_until_its_item_no_longer_waits() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let waiting = |id: i64, commit: &str| {
    event(
      id,
      "item.changed",
      item(
        90,
        "leased",
        json!({
          "previousState": "leased",
          "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": commit }],
        }),
      ),
    )
  };

  settings::set(db, CURSOR_KEY, "50").await.unwrap();
  peers.lock().unwrap().events = vec![waiting(51, "abc"), waiting(52, "abc"), waiting(53, "def")];
  pass(db, &vars).await.unwrap();

  peers.lock().unwrap().events.push(event(
    54,
    "item.changed",
    item(90, "leased", json!({ "previousState": "leased", "closeRecord": [] })),
  ));
  pass(db, &vars).await.unwrap();

  assert!(agency_server::outbox::owed(db, DEPLOY_OWED).await.unwrap().is_empty());
  assert_eq!(peers.lock().unwrap().withdrawn(), ["2"], "the copy told last withdrawn");
}

#[tokio::test]
async fn work_closed_in_two_repositories_is_owed_for_every_waiting_entry_until_none_waits() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let changed = |id: i64, record: Value| {
    event(
      id,
      "item.changed",
      item(95, "leased", json!({ "previousState": "leased", "closeRecord": record })),
    )
  };

  settings::set(db, CURSOR_KEY, "70").await.unwrap();
  peers.lock().unwrap().events = vec![changed(
    71,
    json!([
      { "repository": "drive", "phase": "waiting-batch", "commit": "def" },
      { "repository": "web", "phase": "waiting-batch", "commit": "abc" },
    ]),
  )];
  pass(db, &vars).await.unwrap();

  assert_eq!(owed(db, DEPLOY_OWED).await.unwrap()["95"].mark, "drive=def,web=abc");

  let told = peers.lock().unwrap().instructed();
  let said = told[0]["said"]["order"].as_str().unwrap();

  for part in ["abc into web main", "def into drive main"] {
    assert!(said.contains(part), "{part} in {said}");
  }

  // The web batch went live and its entry was taken back: no commit is added, so nothing is told again.
  peers.lock().unwrap().events.push(changed(
    72,
    json!([{ "repository": "drive", "phase": "waiting-batch", "commit": "def" }]),
  ));
  pass(db, &vars).await.unwrap();

  assert_eq!(owed(db, DEPLOY_OWED).await.unwrap()["95"].mark, "drive=def,web=abc");
  assert_eq!(
    peers.lock().unwrap().instructed().len(),
    1,
    "part of the commits going live tells nothing"
  );

  // A commit added to those that wait is told afresh.
  peers.lock().unwrap().events.push(changed(
    73,
    json!([
      { "repository": "drive", "phase": "waiting-batch", "commit": "def" },
      { "repository": "web", "phase": "waiting-batch", "commit": "xyz" },
    ]),
  ));
  pass(db, &vars).await.unwrap();

  assert_eq!(owed(db, DEPLOY_OWED).await.unwrap()["95"].mark, "drive=def,web=xyz");
  assert_eq!(peers.lock().unwrap().instructed().len(), 2);

  // The drive batch went live too: nothing waits, so the notice is let go.
  peers.lock().unwrap().events.push(changed(74, json!({})));
  pass(db, &vars).await.unwrap();

  assert!(owed(db, DEPLOY_OWED).await.unwrap().is_empty());
}

// A job of the item at work, as its end and its merge find the item.
async fn at_work(scratch: &Scratch, job: i64, item: i64) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt")
         VALUES ($1, $2, 0, 'harness', $1, 'w1', 'reviewing', 1, 'work')"#,
      vec![job.into(), item.into()],
    )
    .await;
}

#[tokio::test]
async fn a_merge_while_a_job_works_the_item_is_held_and_one_nobody_works_goes_out_at_once() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "300").await.unwrap();
  at_work(&scratch, 3100, 310).await;
  peers.lock().unwrap().events = vec![deploy_waiting(301, 310, "m1"), deploy_waiting(302, 311, "m2")];
  pass(db, &vars).await.unwrap();

  let held = |key: &'static str| {
    scratch.count(
      r#"SELECT COUNT(*) FROM "notices" WHERE "key" = $1 AND "told_at" IS NULL AND "due_at" > $2"#,
      vec![key.into(), (agency_server::now_ms() + 60_000).into()],
    )
  };

  assert_eq!(held("item-awaits-deploy:310").await, 1, "held while its job works");
  assert_eq!(held("item-awaits-deploy:311").await, 0);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["kind"], "item-awaits-deploy:311");
}

#[tokio::test]
async fn a_merge_and_the_end_of_the_job_that_made_it_are_one_line_whichever_comes_first() {
  use agency_jobs::job_end::delivered_with;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let ended = json!({
    "id": 3200, "itemId": 320, "state": "ended", "outcome": null, "leaseId": 0, "runId": 1,
  });

  settings::set(db, CURSOR_KEY, "320").await.unwrap();
  at_work(&scratch, 3200, 320).await;

  // The merge comes first and is held; the end then carries it and writes the held notice as told.
  let in_web = |id: i64| {
    event(
      id,
      "item.changed",
      item(
        320,
        "leased",
        json!({
          "previousState": "leased",
          "closeRecord": [{ "repository": "web", "phase": "waiting-batch", "commit": "abc123456789ffff" }],
        }),
      ),
    )
  };

  peers.lock().unwrap().events = vec![in_web(321)];
  peers.lock().unwrap().items.insert(320, in_web(321)["data"].clone());
  pass(db, &vars).await.unwrap();
  assert!(peers.lock().unwrap().instructed().is_empty(), "held while the job works");

  delivered_with(db, &vars, &agency_server::peers::brain::NoBrain, &ended).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["kind"], "job-ended:320");
  assert_eq!(
    told[0]["said"]["order"],
    "Job#320 done; merged abc123456789 into web main, may deploy now, in order: web"
  );

  let row = owed(db, DEPLOY_OWED).await.unwrap();

  assert!(row["320"].told_at.is_some(), "the merge is written as told");
  assert_eq!(row["320"].mark, "web=abc123456789ffff");

  // The item's next event names the same commit: it tells nothing more.
  peers.lock().unwrap().events = vec![in_web(322)];
  pass(db, &vars).await.unwrap();
  assert_eq!(peers.lock().unwrap().instructed().len(), 1, "one line for the merge and the end");
}

#[tokio::test]
async fn a_merge_whose_event_lags_behind_its_job_s_end_is_told_by_the_end_and_written_as_told() {
  use agency_jobs::job_end::delivered_with;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let ended = json!({
    "id": 3300, "itemId": 330, "state": "ended", "outcome": null, "leaseId": 0, "runId": 1,
  });

  settings::set(db, CURSOR_KEY, "330").await.unwrap();
  at_work(&scratch, 3300, 330).await;

  let in_web = |id: i64| {
    event(
      id,
      "item.changed",
      item(
        330,
        "leased",
        json!({
          "previousState": "leased",
          "closeRecord": [{ "repository": "web", "phase": "waiting-batch", "commit": "abc123456789ffff" }],
        }),
      ),
    )
  };

  // The merge already stands on the item, but its event has not reached a pass: the end goes out with no held row,
  // so it carries the merge itself and writes the merge's notice as told.
  peers.lock().unwrap().items.insert(330, in_web(331)["data"].clone());
  delivered_with(db, &vars, &agency_server::peers::brain::NoBrain, &ended).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["kind"], "job-ended:330");
  assert_eq!(
    told[0]["said"]["order"],
    "Job#330 done; merged abc123456789 into web main, may deploy now, in order: web"
  );

  let row = owed(db, DEPLOY_OWED).await.unwrap();

  assert!(row["330"].told_at.is_some(), "the merge the end carried is written as told");
  assert_eq!(row["330"].mark, "web=abc123456789ffff");
}

fn deploy_waiting(id: i64, item_id: i64, commit: &str) -> Value {
  event(
    id,
    "item.changed",
    item(
      item_id,
      "leased",
      json!({
        "previousState": "leased",
        "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": commit }],
      }),
    ),
  )
}

#[tokio::test]
async fn a_pass_past_the_window_owes_the_commits_its_stretch_left_waiting_and_lets_go_those_that_went_live()
{
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "10").await.unwrap();
  peers.lock().unwrap().events = vec![deploy_waiting(11, 92, "abc")];
  pass(db, &vars).await.unwrap();
  assert_eq!(owed(db, DEPLOY_OWED).await.unwrap()["92"].mark, "abc");

  // The cursor falls out of the window: 92 went live, 93 began to wait, 94 waited and went live, and a close by
  // somebody else is passed untold.
  {
    let mut held = peers.lock().unwrap();

    held.window_from = 20;
    held.events = vec![
      event(
        20,
        "item.changed",
        item(92, "done", json!({ "previousState": "leased", "changedBy": "someone" })),
      ),
      deploy_waiting(21, 93, "x1"),
      deploy_waiting(22, 94, "y1"),
      event(
        23,
        "item.changed",
        item(94, "done", json!({ "previousState": "leased", "changedBy": "someone" })),
      ),
    ];
  }

  pass(db, &vars).await.unwrap();

  let owed = owed(db, DEPLOY_OWED).await.unwrap();
  let kinds: Vec<Value> =
    peers.lock().unwrap().instructed().iter().map(|told| told["kind"].clone()).collect();

  assert_eq!(owed.keys().collect::<Vec<_>>(), ["93"], "{owed:?}");
  assert_eq!(kinds, [json!("item-awaits-deploy:92"), json!("item-awaits-deploy:93")]);
  assert_eq!(peers.lock().unwrap().withdrawn(), ["1"], "the copy of the commit gone live withdrawn");
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("23"));
}

#[tokio::test]
async fn a_question_past_its_due_time_taken_again_owes_its_parked_job_s_notice_again() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(95, item(95, "leased", json!({ "scope": "-950" })));
  // The process before parked the job and stopped before its notice's row was written.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt", "review_check", "review_question", "review_parked")
         VALUES (5, 95, 1, 'runner', 1, 'w1', 'reviewing', 1000, 'the work', 'promises', 31, true)"#,
      vec![],
    )
    .await;
  settings::set(db, CURSOR_KEY, "70").await.unwrap();
  peers.lock().unwrap().events =
    vec![event(71, "question.due", json!({ "id": 31, "itemId": 95, "text": "which?" }))];

  pass(db, &vars).await.unwrap();

  let told: Vec<(Value, Value)> = peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .map(|told| (told["kind"].clone(), told["room"].clone()))
    .collect();

  assert_eq!(
    told,
    [
      (json!("job-review-parked:95"), json!(-950)),
      (json!("job-question-due:31"), json!(-950))
    ],
    "the parked job's notice owed again, beside the question's own"
  );
}

// A blocked job's question past its due time tells nobody: the job gives its checkout up, and its question is told
// of again only once it has stood a whole retell span since it was asked or last told of.
#[tokio::test]
async fn a_blocked_question_past_its_due_time_is_told_again_only_once_a_span() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let span = policy::job_review::JOB_REVIEW.blocked_retell_seconds * 1000;

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt", "review_check", "review_question", "review_since")
         VALUES (5, 95, 1, 'runner', 1, 'w1', 'reviewing', 1000, 'the work', 'promises', 31, $1)"#,
      vec![agency_server::now_ms().into()],
    )
    .await;
  settings::set(db, CURSOR_KEY, "70").await.unwrap();

  let due = |id| event(id, "question.due", json!({ "id": 31, "itemId": 95, "supervisorOnly": true }));
  let told = || {
    let held = peers.lock().unwrap();

    held.instructed().iter().map(|told| told["kind"].clone()).collect::<Vec<_>>()
  };

  peers.lock().unwrap().events = vec![due(71), due(72)];
  pass(db, &vars).await.unwrap();

  assert_eq!(told(), Vec::<Value>::new(), "inside the span nobody is told");

  let parked = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 5 AND "review_parked""#;

  assert_eq!(scratch.count(parked, vec![]).await, 1);

  let asked = agency_server::now_ms() - span - 1000;

  scratch
    .run(r#"UPDATE "jobs" SET "review_since" = $1 WHERE "id" = 5"#, vec![asked.into()])
    .await;
  peers.lock().unwrap().events = vec![due(73), due(74)];
  pass(db, &vars).await.unwrap();

  assert_eq!(told(), [json!("question-awaits-answer:31")], "past the span it is told once");
}

#[tokio::test]
async fn a_note_added_to_a_running_job_s_item_is_kept_before_the_cursor_moves_and_reaches_its_send() {
  use agency_server::door::aside;
  use agency_server::door::resident::AsideOutcome;
  use agency_server::run_pickup::{InFlight, keep};

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  // A job running on item 8, its prompt composed with the item's notes up to the third, and its send kept in
  // flight with the door listening for words under its run.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "session_id", "room_id", "state", "started_at", "prompt", "notes_through")
         VALUES (64, 8, 9, 'harness', 10, 'worker', 'coder-01', 'job-64', 'worker@run:5', 5, 'running', $1,
           'work', 3)"#,
      vec![(agency_server::now_ms() - 60_000).into()],
    )
    .await;
  keep(
    db,
    &InFlight {
      session: "worker@run:5".into(),
      run: "job-64".into(),
      key: None,
      agent: "worker".into(),
      chat_id: Some(5),
      ledger: None,
      job: Some(64),
      seat: None,
      started_at: agency_server::now_ms(),
    },
  )
  .await;

  let listening = aside::listen("job-64");
  let note = |event_id: i64, note_id: i64, item_id: i64, text: &str| {
    event(
      event_id,
      "note.created",
      json!({ "id": note_id, "itemId": item_id, "text": text, "actorName": "chat-agent", "labels": {},
              "createdAt": agency_server::now_ms() }),
    )
  };

  settings::set(db, CURSOR_KEY, "10").await.unwrap();
  peers.lock().unwrap().events = vec![
    note(11, 5, 8, "Also cover the console's screen."),
    note(12, 6, 99, "A note on an item no job runs."),
  ];

  pass(db, &vars).await.unwrap();

  // The note is kept for the job by the time the cursor stands past it; the other is nobody's.
  assert_eq!(settings::get(db, CURSOR_KEY).await.unwrap().as_deref(), Some("12"));
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = 64 AND "note_id" = 5"#, vec![])
      .await,
    1
  );
  assert_eq!(
    scratch.count(r#"SELECT COUNT(*) FROM "job_words" WHERE "note_id" = 6"#, vec![]).await,
    0
  );
  assert!(peers.lock().unwrap().instructed().is_empty(), "a note tells nobody");

  // The send's door takes it at its next look, behind the paragraph naming it a note of the item.
  let offered = tokio::time::timeout(std::time::Duration::from_secs(30), async {
    loop {
      if let Some(offered) = listening.take() {
        break offered;
      }

      tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
  })
  .await
  .expect("the note was offered to the job's send");

  assert!(offered.words.starts_with("Job#8,"), "the note opens with the head: {}", offered.words);
  assert!(offered.words.contains("Note on the item by chat-agent,"), "{}", offered.words);
  assert!(offered.words.ends_with("Also cover the console's screen."), "{}", offered.words);
  listening.said(offered, AsideOutcome::Delivered);

  // Taken by the send, it is handed and no later send carries it again; the event read again keeps nothing new.
  for _ in 0..3000 {
    if scratch
      .count(
        r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = 64 AND "handed_at" IS NOT NULL"#,
        vec![],
      )
      .await
      == 1
    {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
  }

  assert_eq!(
    agency_jobs::job_words::carried(db, &agency_server::peers::gate::NoGate, 64).await.text,
    None
  );

  settings::set(db, CURSOR_KEY, "10").await.unwrap();
  pass(db, &vars).await.unwrap();
  assert_eq!(
    scratch.count(r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = 64"#, vec![]).await,
    1
  );
}

#[tokio::test]
async fn items_waiting_for_their_deployment_are_told_once_each_and_not_again_on_the_next_change() {
  use agency_server::outbox::{restarted, send_due};

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  settings::set(db, CURSOR_KEY, "80").await.unwrap();
  peers.lock().unwrap().events = vec![
    deploy_waiting(81, 101, "c1"),
    deploy_waiting(82, 102, "c2"),
    deploy_waiting(83, 103, "c3"),
  ];
  pass(db, &vars).await.unwrap();
  assert_eq!(peers.lock().unwrap().instructed().len(), 3, "each waiting item told once");

  // Another item of the queue changes, the waiting items' own events come again with the same commits, and the
  // sender's retelling and a start come due: nothing is told again.
  peers.lock().unwrap().events.extend([
    event(
      84,
      "item.changed",
      item(104, "leased", json!({ "previousState": Value::Null, "changedBy": "x" })),
    ),
    deploy_waiting(85, 101, "c1"),
    deploy_waiting(86, 102, "c2"),
    deploy_waiting(87, 103, "c3"),
  ]);
  pass(db, &vars).await.unwrap();
  restarted(db).await.unwrap();
  assert_eq!(send_due(db, &vars).await.unwrap(), 0, "a kept notice is due no more");

  let owed = owed(db, DEPLOY_OWED).await.unwrap();

  assert_eq!(peers.lock().unwrap().instructed().len(), 3, "told once each, not again");
  assert_eq!(owed.keys().collect::<Vec<_>>(), ["101", "102", "103"], "kept while they wait");
}

#[tokio::test]
async fn an_item_s_title_is_asked_of_the_gate_as_it_is_raised_or_its_fields_change_and_not_as_its_state_moves()
 {
  use std::sync::Arc;

  use agency_server::peers::gate::Gate;

  use crate::support::gates::Translator;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let translator = Arc::new(Translator::default());
  let gate: Arc<dyn Gate> = translator.clone();
  let titled = |id: i64, title: &str, previous: Option<&str>| {
    item(id, "open", json!({ "title": title, "previousState": previous, "changedBy": "someone" }))
  };

  settings::set(db, CURSOR_KEY, "2").await.unwrap();
  peers.lock().unwrap().events = vec![
    event(3, "item.created", titled(81, "Ουρά εργασιών", None)),
    event(4, "item.changed", titled(82, "Νέος τίτλος", None)),
    event(5, "item.changed", titled(83, "Κατάσταση", Some("leased"))),
    event(6, "item.created", titled(84, "Repair the queue", None)),
  ];

  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  agency_jobs::watches::job_events::pass(db, &vars, &gate, &front).await.unwrap();

  // The titles are asked in tasks of their own, which run once the pass lets the runtime go.
  for _ in 0..100 {
    if translator.calls().len() >= 2 {
      break;
    }

    tokio::task::yield_now().await;
  }

  let mut asked: Vec<String> =
    translator.calls().into_iter().flat_map(|(_, originals)| originals).collect();

  asked.sort();
  assert_eq!(asked, ["Νέος τίτλος", "Ουρά εργασιών"], "a moved state and a Latin title ask nothing");
}

/// The order of the merge notice sent for item `id`.
fn merge_told(peers: &Peers, id: i64) -> String {
  let told = peers.lock().unwrap().instructed();
  let kind = format!("item-awaits-deploy:{id}");
  let notice = told.iter().find(|told| told["kind"] == kind).unwrap_or_else(|| panic!("{told:#?}"));

  notice["said"]["order"].as_str().unwrap().to_owned()
}

// The item's merge read by a pass as its `item.changed` event.
async fn merged(
  scratch: &Scratch,
  peers: &Peers,
  vars: &std::collections::BTreeMap<String, String>,
  at: i64,
  mut item: Value,
) {
  item["previousState"] = json!("leased");

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(item["id"].as_i64().unwrap(), item.clone());
    held.events = vec![event(at, "item.changed", item)];
  }
  pass(scratch.db(), vars).await.unwrap();
}

/// Item 81 of goal g1 merged into web and drive, web ordered first, while item 82 of the goal is still open on web;
/// the folder of the two repositories' checkouts kept with it.
async fn first_merge_under_a_goal(
  scratch: &Scratch,
) -> (tempfile::TempDir, Peers, std::collections::BTreeMap<String, String>) {
  let (peers, vars) = stand().await;
  let (folder, checkouts) = deploying(&["web", "drive"]);

  for (name, checkout) in &checkouts {
    repository(scratch.db(), name, checkout.to_str().unwrap(), &[]).await;
  }

  goal(&peers, "g1", json!({ "account": 1 }));
  settings::set(scratch.db(), CURSOR_KEY, "1").await.unwrap();
  peers.lock().unwrap().items.insert(82, under(82, "open", "g1", "web", &[]));

  let first = under(81, "leased", "g1", "web", &[("web", "aaaa11112222"), ("drive", "bbbb11112222")]);

  merged(scratch, &peers, &vars, 2, ordered_by(first, "web>drive")).await;

  (folder, peers, vars)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_notice_says_what_its_goal_waits_for_and_the_goal_s_last_one_what_may_deploy() {
  let scratch = Scratch::new().await;
  let (_folder, peers, vars) = first_merge_under_a_goal(&scratch).await;
  let order = merge_told(&peers, 81);

  assert!(order.contains("web waits for goal goal g1: Job#82"), "{order}");
  assert!(order.contains("drive waits for goal goal g1: Job#82"), "{order}");
  assert!(!order.contains("may deploy now"), "{order}");

  let last = under(82, "leased", "g1", "web", &[("web", "cccc11112222")]);

  merged(&scratch, &peers, &vars, 3, last).await;

  let order = merge_told(&peers, 82);

  assert!(order.contains("may deploy now, in order: web"), "{order}");
  assert!(!order.contains("waits for goal"), "{order}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_notice_names_the_earlier_repository_of_a_change_riding_in_its_deployment() {
  let scratch = Scratch::new().await;
  let (_folder, peers, vars) = first_merge_under_a_goal(&scratch).await;
  let apart = under(84, "leased", "none", "drive", &[("drive", "dddd11112222")]);

  merged(&scratch, &peers, &vars, 3, apart).await;

  let order = merge_told(&peers, 84);

  assert!(order.contains("may deploy now, in order: web, drive"), "{order}");
}

#[tokio::test]
async fn a_merged_item_is_marked_and_a_merge_wait_is_told_as_it_is_set_and_withdrawn_with_its_label() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let changed = |id: i64, item_id: i64| {
    let data = peers.lock().unwrap().items[&item_id].clone();

    event(id, "item.changed", data)
  };
  let told = || {
    peers
      .lock()
      .unwrap()
      .instructed()
      .iter()
      .filter(|one| one["kind"] == "job-merge-wait:95")
      .map(|one| one["said"]["order"].clone())
      .collect::<Vec<_>>()
  };
  let label = |label: Option<&str>| {
    let labels = label.map_or(json!({}), |label| json!({ "merge-after": label }));

    peers.lock().unwrap().items.insert(95, item(95, "leased", json!({ "labels": labels })));
  };
  let merged =
    json!({ "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": "abc" }] });

  peers.lock().unwrap().items.insert(96, item(96, "leased", merged));
  settings::set(db, CURSOR_KEY, "50").await.unwrap();

  label(Some("soon"));
  let events = vec![changed(51, 95), changed(52, 95), changed(53, 96)];
  peers.lock().unwrap().events = events;
  pass(db, &vars).await.unwrap();

  assert!(peers.lock().unwrap().items[&96]["labels"]["change-merged"].is_string());
  assert_eq!(told(), [json!("Job#95 merge-after soon: soon names no condition")]);

  label(None);
  let event = changed(54, 95);
  peers.lock().unwrap().events.push(event);
  pass(db, &vars).await.unwrap();

  assert!(agency_server::outbox::owed(db, "job-merge-wait:").await.unwrap().is_empty());

  // A label set after the merge was permitted is late where it still waits, and not where it has come.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt", "review_step")
         VALUES (1, 95, 9, 'agent-a', 1, 'w1', 'running', 0, '', 'close')"#,
      vec![],
    )
    .await;

  for (id, value) in [(55, "#96"), (56, "release")] {
    label(Some(value));
    let event = changed(id, 95);
    peers.lock().unwrap().events.push(event);
    pass(db, &vars).await.unwrap();
  }

  assert_eq!(
    told().last(),
    Some(&json!("Job#95 merge-after release: its merge was already permitted"))
  );
  assert_eq!(told().len(), 2, "a wait already come is not told as late: {:?}", told());
}

// Checkouts of `names` that each declare a deploy root, registered as this machine's, with the event cursor set.
async fn ordering(
  scratch: &Scratch,
  names: &[&str],
) -> (tempfile::TempDir, std::collections::BTreeMap<String, std::path::PathBuf>) {
  let (folder, checkouts) = deploying(names);

  for (name, checkout) in &checkouts {
    repository(scratch.db(), name, checkout.to_str().unwrap(), &[]).await;
  }

  settings::set(scratch.db(), CURSOR_KEY, "1").await.unwrap();

  (folder, checkouts)
}

// The orders told of the deploy order of the item `id`.
fn order_told(peers: &Peers, id: i64) -> Vec<String> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .filter(|one| one["kind"] == format!("job-deploy-order:{id}"))
    .map(|one| one["said"]["order"].as_str().unwrap().to_owned())
    .collect()
}

// The next flush after the last one, and the repositories whose deployment it started.
async fn flushed(
  scratch: &Scratch,
  vars: &std::collections::BTreeMap<String, String>,
  checkouts: &std::collections::BTreeMap<String, std::path::PathBuf>,
  at: i64,
) -> Vec<String> {
  let mut deployments = StandIn::default();

  deployments.mains = checkouts.values().map(|checkout| (checkout.clone(), "a-main".to_owned())).collect();
  let home = std::path::Path::new("/nonexistent");

  settings::set(scratch.db(), LAST_KEY, "0").await.unwrap();
  flush(scratch.db(), vars, checkouts, home, at * 3_600_000, 60, &deployments)
    .await
    .unwrap();

  let mut started: Vec<String> = deployments
    .started()
    .into_iter()
    .map(|(checkout, ..)| checkout.file_name().unwrap().to_string_lossy().into_owned())
    .collect();

  started.sort();
  started
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_notice_says_the_order_kept_and_what_it_bars() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let (_folder, _) = ordering(&scratch, &["web", "drive", "site", "voice", "face", "eye"]).await;
  let ordered = under(81, "leased", "none", "web", &[("drive", "aaaa1111"), ("web", "bbbb1111")]);

  merged(&scratch, &peers, &vars, 2, ordered_by(ordered, "web>drive")).await;

  let order = merge_told(&peers, 81);

  assert!(order.contains("may deploy now, in order: web, drive"), "{order}");
  assert!(order.contains("deploy order: web before drive"), "{order}");

  let unordered = under(83, "leased", "none", "site", &[("site", "aaaa3333"), ("voice", "bbbb3333")]);

  merged(&scratch, &peers, &vars, 3, unordered).await;

  let order = merge_told(&peers, 83);

  assert!(order.contains("no deploy order is set"), "{order}");

  let unmet = under(85, "leased", "none", "eye", &[("eye", "aaaa5555")]);

  merged(&scratch, &peers, &vars, 4, ordered_by(unmet, "face>eye")).await;

  let order = merge_told(&peers, 85);

  assert!(
    order.contains("eye does not deploy: face is not live, and Job#85 puts it before eye"),
    "{order}"
  );
  assert!(!order.contains("may deploy now"), "{order}");
}

#[tokio::test(flavor = "multi_thread")]
async fn opposed_orders_are_told_to_both_orderers_once_and_withdrawn_when_one_is_taken_off() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let (_folder, checkouts) = ordering(&scratch, &["web", "drive"]).await;
  let both = |id: i64, order: &str| {
    ordered_by(under(id, "leased", "none", "web", &[("web", "aaaa1111"), ("drive", "bbbb1111")]), order)
  };

  merged(&scratch, &peers, &vars, 2, both(91, "web>drive")).await;
  merged(&scratch, &peers, &vars, 3, both(92, "drive>web")).await;
  merged(&scratch, &peers, &vars, 4, both(92, "drive>web")).await;

  assert!(flushed(&scratch, &vars, &checkouts, 1).await.is_empty(), "a circle deploys nothing");

  for id in [91, 92] {
    let told = order_told(&peers, id);

    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
      told[0].contains("drive, web stand in a circle of orders, of Job#91, Job#92"),
      "{told:?}"
    );
  }

  let mut released = both(92, "drive>web");

  released["labels"].as_object_mut().unwrap().remove("deploy-order");
  merged(&scratch, &peers, &vars, 5, released).await;

  let owed = agency_server::outbox::owed(scratch.db(), "job-deploy-order:").await.unwrap();

  assert!(owed.is_empty(), "both are withdrawn");
  assert_eq!(flushed(&scratch, &vars, &checkouts, 2).await, ["web"], "the order left is kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_not_about_to_go_live_is_told_by_a_flush_once_its_merge_is_over() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let (_folder, checkouts) = ordering(&scratch, &["web", "drive"]).await;
  let unmet = ordered_by(under(93, "leased", "none", "drive", &[("drive", "bbbb1111")]), "web>drive");
  let unreadable = ordered_by(under(94, "leased", "none", "drive", &[("drive", "cccc1111")]), "web-drive");
  let also_unreadable =
    ordered_by(under(95, "leased", "none", "drive", &[("drive", "dddd1111")]), "drive>nowhere");

  merged(&scratch, &peers, &vars, 2, unmet.clone()).await;
  at_work(&scratch, 1, 93).await;
  flushed(&scratch, &vars, &checkouts, 1).await;
  assert!(order_told(&peers, 93).is_empty(), "neither a change nor a job at work tells it");

  scratch.run(r#"DELETE FROM "jobs""#, vec![]).await;
  merged(&scratch, &peers, &vars, 3, unreadable).await;
  merged(&scratch, &peers, &vars, 4, also_unreadable).await;
  flushed(&scratch, &vars, &checkouts, 2).await;
  merged(&scratch, &peers, &vars, 5, unmet).await;
  flushed(&scratch, &vars, &checkouts, 3).await;

  assert_eq!(
    order_told(&peers, 93),
    ["Job#93 deploy-order web>drive: web is not live, and Job#93 puts it before drive"]
  );
  assert_eq!(order_told(&peers, 94).len(), 1, "each item with an unreadable label is told");
  assert_eq!(order_told(&peers, 95).len(), 1, "each item with an unreadable label is told");
  assert!(
    agency_server::outbox::owed(scratch.db(), "job-deploy-order:")
      .await
      .unwrap()
      .contains_key("93"),
    "a later change keeps the flush's notice"
  );
}
