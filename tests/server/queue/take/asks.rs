//! The ask put for an item: one notice that stands while the ask is open and is taken back when the item moves; no
//! seat asks about an item while the machine holds launches.

use super::*;

// Two looks that ask for one item at once put one ask: the store's write decides, and the look that lost closes its
// own question unsent and keeps no failure (docs/agent-control.md, 「A free seat asks for the top item of its
// place」).
#[tokio::test]
async fn two_looks_that_ask_for_one_item_at_once_put_one_ask_and_the_other_steps_back() {
  let peers = Peers {
    asks_meet: Some(Arc::new(tokio::sync::Barrier::new(2))),
    ..Peers::default()
  };
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  for name in ["coder-a", "coder-b", "coder-c", "coder-d"] {
    seat_row(&scratch, name, true).await;
  }
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let room = Open {
    room: Some(5),
    ..item(40, GLOBAL_PLACE)
  };
  let first = standing(
    vec![room.clone()],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-c", Some(GLOBAL_PLACE))],
  );
  let second = standing(
    vec![room],
    vec![seat("coder-b", Some(GLOBAL_PLACE)), seat("coder-d", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let now = now_ms();
  let (one, other) =
    tokio::join!(take::pass(db, &vars, &own, &first, now), take::pass(db, &vars, &own, &second, now));

  one.expect("the first look ran");
  other.expect("the second look ran");

  assert_eq!(
    peers.bodies("POST /questions").len(),
    2,
    "each look asked once, and no third question followed"
  );

  let standing = take::open(db).await.expect("the asks");

  assert_eq!(standing.len(), 1, "one ask stands");
  assert_eq!(standing[0].item, 40);
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "queue_asks""#).await,
    1,
    "no second row was written"
  );

  let kept = standing[0].question;
  let lost = 3 - kept;

  assert_eq!(
    peers.lines("PATCH /questions/"),
    vec![format!("PATCH /questions/{lost}")],
    "only the question that lost is closed"
  );
  assert_eq!(peers.bodies("PATCH /questions/")[0]["state"].as_str(), Some("unsent"));
  assert_eq!(peers.told("queue-ask:").len(), 1, "one notice, for the ask that stands");
  assert!(
    take::failures(db).await.expect("read").is_empty(),
    "the look that lost keeps no failure"
  );
}

// One seat two looks ask for at once holds one ask, and the item the look that lost asked about goes to its next seat.
#[tokio::test]
async fn one_seat_asked_by_two_looks_at_once_holds_one_ask_and_the_item_it_lost_goes_to_the_next_seat() {
  let peers = Peers {
    asks_meet: Some(Arc::new(tokio::sync::Barrier::new(2))),
    ..Peers::default()
  };
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  for name in ["coder-a", "coder-b", "coder-c"] {
    seat_row(&scratch, name, true).await;
  }
  for number in [40, 41] {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let room = |number: i64| Open {
    room: Some(5),
    ..item(number, GLOBAL_PLACE)
  };
  let first = standing(
    vec![room(40)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-c", Some(GLOBAL_PLACE))],
  );
  let second = standing(
    vec![room(41)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-b", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let now = now_ms();
  let (one, other) =
    tokio::join!(take::pass(db, &vars, &own, &first, now), take::pass(db, &vars, &own, &second, now));

  one.expect("the first look ran");
  other.expect("the second look ran");

  assert_eq!(peers.bodies("POST /questions").len(), 3, "two meeting asks, and the next seat's");

  let standing = take::open(db).await.expect("the asks");

  assert_eq!(standing.iter().map(|ask| ask.item).collect::<BTreeSet<_>>(), BTreeSet::from([40, 41]));
  assert_eq!(
    standing.iter().filter(|ask| ask.agent == "coder-a").count(),
    1,
    "the seat holds one ask"
  );

  let lost = (1..=3)
    .filter(|number| standing.iter().all(|ask| ask.question != *number))
    .collect::<Vec<_>>();

  assert_eq!(lost.len(), 1, "one question is held by no ask: {lost:?}");
  assert_eq!(peers.lines("PATCH /questions/"), vec![format!("PATCH /questions/{}", lost[0])]);
  assert_eq!(peers.bodies("PATCH /questions/")[0]["state"].as_str(), Some("unsent"));
  assert_eq!(peers.told("queue-ask:").len(), 2, "one notice for each ask that stands");
  assert!(
    take::failures(db).await.expect("read").is_empty(),
    "the look that lost keeps no failure"
  );
}

// ── the ask put, told once, and taken back ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn an_ask_is_put_for_the_top_item_in_one_notice_and_taken_back_when_the_item_moves() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  seat_row(&scratch, "coder-b", true).await;
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let room = Open {
    room: Some(5),
    ..item(40, GLOBAL_PLACE)
  };
  let one = standing(vec![room], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &one, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");
  assert_eq!(asked.len(), 1, "one question for the top item");
  assert_eq!(
    (
      asked[0]["askerName"].as_str(),
      asked[0]["itemId"].as_i64(),
      asked[0]["addressee"].as_str(),
      asked[0]["supervisorOnly"].as_bool(),
      asked[0]["choices"].as_array().map(Vec::len),
      asked[0].get("recommendation").is_none(),
    ),
    (Some("coder-a"), Some(40), Some("supervisor"), Some(true), Some(2), true),
    "the seat's own ask, answered by the supervisor alone, offering the two answers and recommending neither"
  );
  assert!(
    asked[0]["text"].as_str().unwrap_or_default().contains("Job#40"),
    "the ask says which item"
  );
  // It says the road the seat's run would go out on now, judged on the ground, open or closed, so a supervisor
  // never answers a wait for a closed road of a seat whose road answers (docs/agent-control.md, 「What an ask
  // carries」).
  let words = asked[0]["text"].as_str().unwrap_or_default();

  assert!(
    words.contains("The seat's run would go out now on claude-code · claude-opus-5")
      || words.contains("None of the seat's roads answers now: "),
    "the ask says the seat's road as it stands now: {words}"
  );

  // One notice stands for the open ask; another look inside its span adds none.
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1);
  assert_eq!(peers.told("queue-ask:coder-a")[0]["room"].as_i64(), Some(5), "to the item's own room");

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &one, now_ms()).await.expect("the take looked again");
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1, "told once while it stands");
  assert_eq!(take::open(db).await.expect("the asks").len(), 1, "one ask stands for one item");
  let told = outbox::owed(db, "queue-ask:").await.expect("owed");

  assert!(
    told.contains_key("40@coder-a"),
    "the ask's own row stands owed: {:?}",
    told.keys().collect::<Vec<_>>()
  );

  // A second seat of the same place never asks about the item another seat is asking about.
  let two = standing(
    vec![item(40, GLOBAL_PLACE)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-b", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &two, now_ms()).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "one item stands one ask");

  // The item leaves the open state: its ask is taken back and its notice let go with it.
  peers.set(
    40,
    json!({ "id": 40, "state": "merged", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let gone = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &gone, now_ms()).await.expect("the take looked");

  assert_eq!(peers.bodies("PATCH /questions/").len(), 1, "the question is taken back");
  assert!(
    peers.saw("DELETE /instructions/"),
    "its notice is let go with it, by the id the receiver answered for it"
  );
  assert!(take::open(db).await.expect("the asks").is_empty(), "no ask stands");
  assert!(!outbox::owed(db, "queue-ask:").await.expect("owed").contains_key("40@coder-a"));
  assert_eq!(
    store::one(db, r#"SELECT "route" FROM "notices" WHERE "key" = 'queue-ask:40@coder-a'"#, vec![])
      .await
      .expect("read")
      .and_then(|row| row.try_get::<String>("", "route").ok())
      .as_deref(),
    Some("withdrawal"),
    "the told notice stands as its own withdrawal, held until the receiver says it reached nobody"
  );
}

// An ask says the road its seat's run would go out on, walked from the road the seat's agent runs on now: a seat whose
// cursor stands on its second road says that road (docs/agent-control.md, 「What an ask carries」).
#[tokio::test]
async fn an_ask_says_the_road_its_seat_s_cursor_stands_on() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  crate::support::rows::stage_roles(db).await;
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let second = agency_server::order::Entry {
    provider: "codex".to_owned(),
    account: None,
    model: "gpt-5".to_owned(),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
    subagent_model: None,
  };
  let mut agent = seat("coder-a", Some(GLOBAL_PLACE));

  agent.road_in_use = Some(agency_server::road::Road::of(&second));
  agent.fallbacks = vec![second];

  let one = standing(
    vec![Open {
      room: Some(5),
      ..item(40, GLOBAL_PLACE)
    }],
    vec![agent],
  );
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &one, now_ms()).await.expect("the take looked");

  let words = asked_text(&peers);

  assert!(
    words.contains("codex:") && !words.contains("claude-code:"),
    "the ask walks from the road the cursor stands on: {words}"
  );
}

// The last words a notice of `kind` was told with.
fn said_of(peers: &Peers, kind: &str) -> String {
  let told = peers.told(kind);
  let last = told.last().expect("a notice was told");

  last["said"]["order"].as_str().unwrap_or_default().to_owned()
}

// The text of the last question an ask put to the supervisor.
fn asked_text(peers: &Peers) -> String {
  let asked = peers.bodies("POST /questions");

  asked.last().expect("a question was put")["text"]
    .as_str()
    .unwrap_or_default()
    .to_owned()
}

// "A seat's run of asks stands under the answer already given it" and the seat's own notice kind
// (docs/agent-control.md, 「The ask is told once and replaced, never added to」 and 「A seat's run of asks stands
// under the answer already given it」): the asks one seat puts in turn stand in one notice, which says the `wait`
// answer the orderer already gave it; an ask taken back with no answer carries nothing onward.
#[tokio::test]
async fn a_seats_asks_stand_in_one_notice_under_the_answer_already_given() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  // Item #9 is what the `wait` answer names, and it stands open: the wait has not come.
  for id in [9, 40, 41, 42] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  assert_eq!((first.item, first.owed()), (40, "queue-ask:40@coder-a".to_owned()));
  assert_eq!(
    first.notice_kind(Some(5)),
    "queue-ask:coder-a@5",
    "one kind, the seat's own in that room"
  );
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1, "one notice, the seat's own");
  assert!(!asked_text(&peers).contains("stands for this run"), "the run's first ask names none");

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");
  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the seat asked again");

  let second = take::open(db).await.expect("the asks").remove(0);

  assert_eq!(
    (second.item, second.owed()),
    (41, "queue-ask:41@coder-a".to_owned()),
    "its own row, so one ask taken back leaves the others alone"
  );

  assert_eq!(
    second.notice_kind(Some(5)),
    first.notice_kind(Some(5)),
    "the seat's asks stand under one kind, so a new one takes the place of a notice not yet read"
  );

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(
    said.starts_with("coder-a (") && said.contains(") asks for Job#41: question #"),
    "{said}"
  );
  assert!(
    asked_text(&peers).contains(
      "The answer you gave the seat's ask for Job#40 stands for this run: it waits, because mid-release."
    ),
    "the answer already given stands for the run in the question the answer is given on"
  );

  // The seat's next ask comes because its item moved, not because the orderer answered: nothing carries onward.
  peers.set(
    41,
    json!({ "id": 41, "state": "merged", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  take::pass(db, &vars, &front, &standing(vec![], vec![seat.clone()]), now_ms())
    .await
    .expect("the ask was taken back");
  take::pass(db, &vars, &front, &standing(vec![item(42, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked a third time");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#42: "), "{said}");
  assert!(
    !asked_text(&peers).contains("stands for this run"),
    "an ask taken back unanswered carries no answer"
  );
}

// A seat's run of asks carries the `wait` its last ask got for a span alone (docs/agent-control.md, 「A seat's run of
// asks stands under the answer already given it」): past `run_answer_seconds` its next ask is a fresh question, so a
// wait given for what stood then is not read as standing for ever by a run that puts no job on the seat.
#[tokio::test]
async fn a_seat_s_wait_older_than_its_span_is_carried_no_further() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  for id in [40, 41] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("the login is at its limit"))
    .await
    .expect("the answer was read");
  // The answer was given longer ago than the run carries one.
  scratch
    .run(
      r#"UPDATE "queue_asks" SET "answered_at" = "answered_at" - $1 WHERE "id" = $2"#,
      vec![
        ((policy::queue_idle::QUEUE_IDLE.run_answer_seconds + 60) * 1000).into(),
        first.id.into(),
      ],
    )
    .await;
  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked again");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#41: "), "{said}");
  assert!(
    !asked_text(&peers).contains("stands for this run"),
    "an answer past its span is carried no further"
  );
}

// A job of the seat that went out after the answer ends its run: the next ask says nothing of an answer the seat's
// own work has gone past (docs/agent-control.md, 「A seat's run of asks stands under the answer already given it」).
#[tokio::test]
async fn a_job_of_the_seat_ends_the_run_its_asks_stood_under() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  // Item #9 is what the `wait` names, and it stands open, so the wait holds and its answer stays the last the
  // seat was given.
  for id in [9, 40, 41] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");

  // The seat took a job of its own since — by hand or on a `start`: the run is over.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "item_agent", "room_id", "state", "started_at", "prompt")
         VALUES (910, 40, 1, 'harness-a', 1, 'w1', 'coder-a', NULL, 'done', $1, 'work')"#,
      vec![now_ms().into()],
    )
    .await;

  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked again");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#41: "), "{said}");
  assert!(!asked_text(&peers).contains("stands for this run"), "a job of the seat ended the run");
}

// The ask is the one call of the take the job service takes from a caller that supervises the work alone: put
// asks nothing at all. Every other road the take works — the readings it words an ask from, the question's
// withdrawal, the labels a `wait` answer leaves — goes under that shared token, which the service answers alike on
// them (docs/agent-control.md, 「The ask is a question of the job service, put in the seat's name」).
#[tokio::test]
async fn the_ask_goes_under_the_supervisors_caller_and_every_other_road_of_the_take_under_the_deployment_s()
{
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    50,
    json!({
      "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "role": "coder", "asked-by": "owner" },
    }),
  );
  peers.set(9, json!({ "id": 9, "state": "open", "queueName": GLOBAL_PLACE }));

  let read = standing(vec![item(50, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");

  assert_eq!(
    peers.bearers("POST /questions"),
    vec![Some(SUPERVISORS_TOKEN.to_owned())],
    "a question the supervisor alone answers is put under the supervisors' caller, and under no other"
  );
  assert!(
    peers
      .bearers("GET /items/50/work-order")
      .iter()
      .all(|held| held.as_deref() == Some(DEPLOYMENT_TOKEN)),
    "what the ask is worded from is read under the deployment's own caller: {:?}",
    peers.bearers("GET /items/50/work-order")
  );

  // The same ask under the deployment's caller is refused, as the live service refused it: were the take to fall
  // back to that token, no seat could ask and only its own silence would say so.
  let shared = JobService::of(&vars).expect("the deployment's caller");

  assert!(
    shared
      .ask(&json!({
        "askerName": "coder-a", "itemId": 50, "addressee": "supervisor", "supervisorOnly": true,
        "toldByAsker": true, "text": "may I take item #50?", "choices": take::choices(),
      }))
      .await
      .expect_err("the service refuses it")
      .contains("not-the-addressee"),
    "the stand-in keeps the service's rule, so an ask put under the wrong caller cannot pass a test"
  );

  // The item leaves the queue: its question is taken back, which moves its state and names no addressee.
  let gone = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &gone, now_ms()).await.expect("the take looked");
  assert_eq!(
    peers.bearers("PATCH /questions/"),
    vec![Some(DEPLOYMENT_TOKEN.to_owned())],
    "the withdrawal goes under the deployment's caller, which the service answers alike on a state move"
  );

  // The item stands open again and is asked about once more; its `wait` answer's labels are written under the
  // same caller, and every label the answer does not name stands.
  let back = standing(vec![item(50, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &back, now_ms()).await.expect("the take looked");
  let asked = take::open(db).await.expect("the asks").remove(0);
  let service = JobService::of(&vars).expect("the deployment's caller");

  take::answered(db, &vars, &front, &service, asked.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");

  assert!(
    peers
      .bearers("PATCH /items")
      .iter()
      .all(|held| held.as_deref() == Some(DEPLOYMENT_TOKEN)),
    "the labels a `wait` answer leaves are written under the deployment's caller: {:?}",
    peers.bearers("PATCH /items")
  );
  let kept = peers.labels(50);

  assert_eq!(kept["waiting-why"], "mid-release");
  assert_eq!(kept["waiting-for"], "#9");
  assert_eq!(kept["role"], "coder", "the labels the answer does not name stand");
  assert_eq!(kept["asked-by"], "owner");
}

// A deployment that names no supervisors' token cannot put an ask at all: the whole look is refused with what to
// set, and nothing is asked under a caller the service answers 403. Once it has stood stopped the owner is told,
// which is the road `a_look_that_cannot_run_is_told_once_it_has_stood_and_let_go_when_it_runs` holds.
#[tokio::test]
async fn a_deployment_naming_no_supervisors_token_stops_the_take_and_says_what_to_set() {
  let peers = Peers::default();
  let mut vars = stand(&peers).await;
  vars.remove("BMO_JOB_CHAT_TOKEN").expect("the stand names one");
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    51,
    json!({ "id": 51, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );

  let read = standing(vec![item(51, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  let why = take::pass(db, &vars, &front, &read, now_ms()).await.expect_err("the look is refused");

  assert!(why.contains("BMO_JOB_CHAT_TOKEN"), "the sentence names what to set: {why}");
  assert!(
    peers.bodies("POST /questions").is_empty(),
    "no ask is put under a caller the service refuses"
  );
  assert!(take::open(db).await.expect("the asks").is_empty(), "and no ask stands");
}

// No seat asks about an item while the machine holds launches — the same reading a launch is refused by — so no
// answer is spent on a launch that could not start (docs/agent-control.md, 「A launch waits for room」).
#[tokio::test]
async fn no_seat_asks_while_the_machine_holds_launches() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    47,
    json!({ "id": 47, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );

  let mut roomless = standing(vec![item(47, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  roomless.room.machine = vec!["jobs in progress 8 >= 8".to_owned()];

  take::pass(db, &vars, &front, &roomless, now_ms()).await.expect("the take ran");

  assert!(
    take::open(db).await.expect("the asks").is_empty(),
    "no seat asks while the room is held"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 0, "no question reaches the job service");

  // The room returns: the seat asks, in its place in the order.
  let read = standing(vec![item(47, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran");

  assert_eq!(
    take::open(db).await.expect("the asks").len(),
    1,
    "the seat asks once the machine has room"
  );
}

// An ask is put on the item as it stands at that moment, not as the look had it when it read the queue: an answer
// carried out in between sets the item to wait, and the supervisor is never asked twice for one thing.
#[tokio::test]
async fn no_ask_is_put_for_an_item_set_to_wait_between_the_look_and_its_ask() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  seat_row(&scratch, "coder-a", true).await;
  // The item as the look read it: open, nothing holding it.
  let was = item(50, GLOBAL_PLACE);
  // The item as it now stands: its `wait` answer was carried out after that reading.
  peers.set(
    50,
    json!({
      "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "waiting-why": "its repository is mid-release" },
    }),
  );

  let one = standing(vec![was], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked");

  assert!(peers.bodies("POST /questions").is_empty(), "the waited item is asked about no more");
  assert!(take::open(db).await.expect("the asks").is_empty(), "no ask stands for it");

  // An item taken out of `open` in between is held the same way.
  peers.set(51, json!({ "id": 51, "state": "held", "queueName": GLOBAL_PLACE }));
  let one = standing(vec![item(51, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked again");

  assert!(peers.bodies("POST /questions").is_empty(), "a taken item is asked about no more");

  // The seat is not stuck: the next look, reading the order as it stands, asks for the item on top of it.
  peers.set(52, json!({ "id": 52, "state": "open", "queueName": GLOBAL_PLACE }));
  let one = standing(vec![item(52, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms())
    .await
    .expect("the take looked a third time");

  let asked = peers.bodies("POST /questions");

  assert_eq!(
    asked.iter().filter_map(|body| body["itemId"].as_i64()).collect::<Vec<_>>(),
    [52],
    "the item that stands open to be taken is asked about",
  );
}

// An ask whose question was taken back is told no more, ends on the take's next look, and leaves its seat free for
// the next item while its own item rests.
#[tokio::test]
async fn an_ask_whose_question_was_taken_back_ends_and_frees_its_seat() {
  for state in ["withdrawn", "unsent"] {
    let peers = Peers::default();
    let vars = stand(&peers).await;
    let scratch = Scratch::new().await;
    let db = scratch.db();
    let service = JobService::of(&vars).expect("the deployment's caller");

    seat_row(&scratch, "coder-a", true).await;
    for number in [40, 41] {
      peers.set(
        number,
        json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
      );
    }
    stand_an_ask(&scratch, 40, "coder-a", 900).await;
    peers.question_state(900, state);

    assert_eq!(
      take::retold_now(db, &vars, &service, 900).await,
      Ok(true),
      "no notice is left to the caller"
    );
    assert!(peers.told("queue-ask:").is_empty(), "a {state} question is not told again");

    let read = standing(
      vec![item(40, GLOBAL_PLACE), item(41, GLOBAL_PLACE)],
      vec![seat("coder-a", Some(GLOBAL_PLACE))],
    );
    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());

    take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

    let ended = take::by_question(db, 900).await.expect("read").expect("the ask");

    assert_eq!(ended.state, "refused", "the {state} question's ask is over");

    take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked again");

    let asked = peers.bodies("POST /questions");

    assert_eq!(
      asked.iter().map(|body| body["itemId"].as_i64()).collect::<Vec<_>>(),
      vec![Some(41)],
      "the seat asks the next item and the ended one rests"
    );
    assert_eq!(peers.told("queue-ask:").len(), 1, "the next item's notice alone");
    assert!(
      peers.bodies("PATCH /questions/").is_empty(),
      "an ended question is not taken back again"
    );
  }
}

#[tokio::test]
async fn the_notice_of_a_question_taken_back_is_let_go() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let read = standing(vec![item(40, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert!(outbox::owed(db, "queue-ask:").await.expect("owed").contains_key("40@coder-a"));

  peers.question_state(1, "withdrawn");
  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked again");

  assert!(!outbox::owed(db, "queue-ask:").await.expect("owed").contains_key("40@coder-a"));
}
