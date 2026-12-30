//! A `start` answer: it reads the item itself and takes its lease, its checkout and its run, and a launch that never
//! started leaves neither a lease nor a hold behind; one given for the machine's room or a checkout still at work is
//! kept and carried out by itself once the block has passed.

use super::*;

/// The item of the global place that only `agent` could take.
fn named(number: i64, agent: &str) -> Open {
  Open {
    agent: Some(agent.to_owned()),
    ..item(number, GLOBAL_PLACE)
  }
}

// The item a launch is handed over with, read from the job service itself: what its work is to reach, the step of
// its plan the work stands on and its labels, with the seat the answer named written into `agent` so the run goes
// out on that one alone. The words the item was asked in, what stands around its work, its notes and the plan
// whole reach no work (docs/api.md, 「assignments and jobs」).
#[tokio::test]
async fn the_run_a_start_answer_launches_carries_the_item_whole() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    41,
    json!({
      "id": 41, "title": "Mend the road", "goal": "The road reads nothing again.", "state": "open",
      "background": "The road stands before every launch.",
      "conversation": [{ "messageId": 7, "speakerName": "tester", "at": 1_700_000_000_000_i64,
                         "text": "mend the road, please" }],
      "queueName": GLOBAL_PLACE, "assigneeName": "w1", "scope": "-9000000000003",
      "roomId": -9000000000004_i64,
      "labels": { "lane": "fix", "agent": "someone-else", "model": "claude-haiku-5" },
    }),
  );
  peers.put(
    41,
    &[json!({ "body": "The owner added this." })],
    json!({ "steps": [{ "text": "read" }, { "text": "mend" }] }),
  );

  let read = service.item(41).await.expect("read").expect("the item");
  let carried = take::job_item(&read, "coder-a");

  assert_eq!(carried["title"], "Mend the road");
  assert_eq!(carried["goal"], "The road reads nothing again.");
  assert_eq!(carried["labels"]["agent"], "coder-a", "the run goes out on the seat the answer named");
  assert_eq!(carried["labels"]["lane"], "fix", "the item's own labels stand");
  assert!(carried["labels"].get("model").is_none(), "no model is fixed over the seat's own road");
  assert_eq!(carried["assigneeName"], "w1");
  assert_eq!(carried["scope"], "-9000000000003");
  assert_eq!(carried["roomId"], -9000000000004_i64, "the launch takes the room bound to the scope");

  for field in ["notes", "workOrder", "stage", "conversation", "background", "rewrites"] {
    assert!(carried.get(field).is_none(), "{field} reaches no launch: {carried}");
  }
}

/// An item raised before a goal was one of its fields is launched on the one text it was written with, and an item
/// holding no plan is launched on that text alone (bmo-job's `docs/api.md`, Items, 「Its three texts」).
#[tokio::test]
async fn an_item_with_no_goal_and_no_plan_launches_on_the_one_text_it_holds() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    42,
    json!({
      "id": 42, "title": "An older row", "brief": "The text it was raised with.", "goal": "",
      "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
    }),
  );

  let read = service.item(42).await.expect("read").expect("the item");
  let carried = take::job_item(&read, "coder-a");

  assert_eq!(carried["goal"], "The text it was raised with.");
  assert!(carried.get("stage").is_none(), "no step is handed over: {carried}");
}

// ── the answer `start`, and a launch that never started ─────────────────────────────────────────────────────

// The repository's room holds every checkout and none is grown while the machine's room is held, so the launch
// stops there. The lease is given back, no checkout is held, and the answer is kept: the supervisor is told
// nothing of it and asked nothing again (docs/agent-control.md, 「A kept answer is carried out when the block has
// passed」).
#[tokio::test]
async fn a_launch_the_machine_holds_keeps_the_answer_and_holds_nothing() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  // The base is taken up already, so the launch would have to grow a support checkout — which the held room stops.
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();

  peers.set(
    42,
    json!({ "id": 42, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 42, "coder-a", 901).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let kept = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!((kept.state.as_str(), kept.outcome.as_deref()), (take::PENDING, None), "{kept:?}");
  assert!(
    kept.why.as_deref().is_some_and(|why| why.contains("machine-room-held")),
    "the sentence names which rule is holding the launch: {:?}",
    kept.why
  );
  assert_eq!(peers.bodies("DELETE /leases/77").len(), 1, "the item's lease is given back");
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 42"#).await,
    0,
    "a kept answer holds no checkout while it waits"
  );
  assert_eq!(peers.summaries("could not be taken"), 0, "the supervisor is told nothing of the block");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "no question is put again");
  assert!(
    take::holding(db, now_ms()).await.expect("read").contains_key(&42),
    "the kept answer holds its item from being asked about again"
  );
}

// The machine has room again. The take carries the kept answer out on its own next look, with no question put
// again: here the launch is then stopped by a rule no block explains — this server stands no places to carry a
// session on — which is refused, said once, as any other answer that cannot be taken.
#[tokio::test]
async fn a_kept_answer_is_carried_out_on_the_take_s_own_next_look() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");
  let coder = seat("coder-a", Some(GLOBAL_PLACE));

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();
  peers.set(
    46,
    json!({
      "id": 46, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "scope": "-600", "labels": { "ordered-by": "sv", "account": "7" },
    }),
  );

  let ask = stand_an_ask(&scratch, 46, "coder-a", 906).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");
  assert_eq!(
    take::by_question(db, ask.question).await.expect("read").expect("the ask").state,
    take::PENDING,
    "the answer is kept for the room"
  );

  // The room returns, and the take looks again.
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 2,
      held: vec![],
    },
  )
  .await
  .unwrap();

  let listed = Open {
    changed_at: peers.changed_at(46),
    ..item(46, GLOBAL_PLACE)
  };

  take::pass(db, &vars, &front, &standing(vec![listed], vec![coder]), now_ms())
    .await
    .expect("the take ran");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"), "{settled:?}");
  assert!(
    settled.why.as_deref().is_some_and(|why| why.contains("was not launched on coder-a")),
    "the answer's own sentence says what stopped it: {:?}",
    settled.why
  );
  assert_eq!(peers.bodies("POST /leases").len(), 2, "the launch is taken up again by itself");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "the supervisor is not asked a second time");
  assert_eq!(
    peers.summaries("could not be taken"),
    1,
    "the refusal is told once, when no block explains it"
  );

  let refusal = peers
    .bodies("POST /instructions")
    .into_iter()
    .find(|body| body["summary"].as_str().is_some_and(|line| line.contains("could not be taken")))
    .expect("told");

  assert_eq!(
    (&refusal["room"], &refusal["agentName"]),
    (&json!(-600), &json!("sv")),
    "told in the item's room to the supervisor that ordered it"
  );
}

// A kept answer lapses, and the item is asked about again, where the item moved or the seat can no longer wait:
// the item changed, the seat rests or is switched off or has moved, or the item is no longer there to be taken.
#[tokio::test]
async fn a_kept_answer_lapses_where_the_item_or_the_seat_moves() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  // One seat per item, and each item names the seat that could take it alone, so no seat asks about another's.
  let mut resting = seat("coder-rest", Some(GLOBAL_PLACE));
  resting.rest = true;
  let mut off = seat("coder-off", Some(GLOBAL_PLACE));
  off.enabled = false;
  let seats = vec![
    seat("coder-move", Some(GLOBAL_PLACE)),
    resting,
    off,
    seat("coder-left", None),
    seat("coder-gone", Some(GLOBAL_PLACE)),
    seat("coder-peak", Some(GLOBAL_PLACE)),
  ];
  let names = ["coder-move", "coder-rest", "coder-off", "coder-left", "coder-gone", "coder-peak"];

  for (slot, name) in names.iter().enumerate() {
    let number = 51 + slot as i64;

    // Item #51 changed since its answer was kept; item #55 is no longer open to be taken at all.
    let state = if number == 55 { "held" } else { "open" };
    let changed = if number == 51 { 900 } else { 0 };

    peers.set(
      number,
      json!({ "id": number, "state": state, "queueName": GLOBAL_PLACE, "changedAt": changed }),
    );
    stand_kept(&scratch, number, name, 950 + number, 0).await;
  }

  let mut moved = named(51, "coder-move");
  moved.changed_at = 900;
  let mut read = standing(
    vec![
      moved,
      named(52, "coder-rest"),
      named(53, "coder-off"),
      named(54, "coder-left"),
      named(56, "coder-peak"),
    ],
    seats,
  );
  read.peak = [("coder-peak".to_owned(), 0)].into();
  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran");

  for number in 51..57 {
    assert_eq!(ask_state(db, number).await, "none", "item #{number}'s kept answer is off its ask");
  }
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "queue_asks" WHERE "state" = 'withdrawn'"#).await,
    6,
    "every kept answer came off, its own seat's lapse among them"
  );
  assert_eq!(peers.bodies("PATCH /questions").len(), 0, "an answered question is never withdrawn");
  assert_eq!(
    peers.bodies("POST /questions").len(),
    0,
    "the seat that let one go on this look asks on its next, not twice in one"
  );

  // Its next look: the seat whose kept answer lapsed asks for its item again, and the seats that rest, are
  // switched off, have no place or have nothing left to take ask nothing.
  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran again");

  assert_eq!(
    ask_state(db, 51).await,
    "open",
    "item #51 is asked about again, in its place in the order"
  );
  for number in 52..57 {
    assert_eq!(ask_state(db, number).await, "none", "item #{number} waits on a seat that asks nothing");
  }
  assert_eq!(peers.bodies("POST /questions").len(), 1, "asked once, by the seat whose answer lapsed");
}

// A global seat is never asked about a project's item; an ask of one standing over it all the same, as one kept
// from before the item moved, is taken back, and an answer `start` for it launches nothing.
#[tokio::test]
async fn a_global_seat_s_ask_over_a_project_s_item_is_taken_back_and_launches_nothing() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;

  let in_project = |number: i64| item(number, "project-3");
  let read = standing(vec![in_project(43)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "a global seat asks nothing over it");

  let ask = stand_an_ask(&scratch, 44, "coder-a", 902).await;
  peers.set(
    44,
    json!({ "id": 44, "state": "open", "queueName": "project-3", "assigneeName": "w1",
            "labels": { "account": ACCOUNT.to_string() } }),
  );
  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let refused = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(
    (refused.outcome.as_deref(), refused.why.as_deref()),
    (Some("refused"), Some("the seat serves the item's place no longer")),
    "{refused:?}"
  );
  assert_eq!(peers.bodies("POST /leases").len(), 0, "nothing of the item is taken");

  stand_an_ask(&scratch, 45, "coder-a", 903).await;
  scratch
    .run(r#"UPDATE "queue_asks" SET "place" = 'project-3' WHERE "item_id" = 45"#, vec![])
    .await;
  let moved = standing(vec![in_project(45)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &moved, now_ms()).await.expect("the take looked");
  assert_eq!(ask_state(db, 45).await, "none", "a look takes the standing ask back");
}

// The checkout is lent, the run is refused: the answer is kept, the lease given back and the checkout the launch
// took up lent no longer, so its slot stands free for the next launch.
#[tokio::test]
async fn a_run_that_is_refused_lets_its_lease_and_the_checkout_it_took_up_go() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  // A seat of no road at all: the run it was asked for is refused for that, after its checkout was lent.
  seat_row(&scratch, "coder-a", false).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  peers.set(
    43,
    json!({ "id": 43, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 43, "coder-a", 903).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(
    settled.why.as_deref().is_some_and(|why| why.contains("was not launched on coder-a")),
    "the answer's sentence says what failed: {:?}",
    settled.why
  );
  assert_eq!(peers.bodies("DELETE /leases/77").len(), 1, "the item's lease is given back");
  assert_eq!(
    counted(
      db,
      r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 43 AND "state" = 'released'"#
    )
    .await,
    1,
    "the checkout the launch took up is lent no longer"
  );
  assert_eq!(
    counted(
      db,
      r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 43 AND "state" = 'held'"#
    )
    .await,
    0,
    "nothing is left holding the slot"
  );
}

// The take reads the answer of its own open ask, so an answered item moves with the look rather than with the
// minute pass that reads the job service's events. Both roads reach the same answer: the writing of it decides
// which one carries it out, and the other leaves the ask as it found it (docs/agent-control.md,
// 「An answered ask is carried out by the shorter road」).
#[tokio::test]
async fn the_short_look_carries_out_its_own_answered_ask_once_and_the_event_road_leaves_it() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    45,
    json!({ "id": 45, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(9, json!({ "id": 9, "state": "open", "queueName": GLOBAL_PLACE }));
  let ask = stand_an_ask(&scratch, 45, "coder-a", 905).await;
  peers.answer(ask.question, WAIT, Some("its repository is mid-release\n#9,4000000000000"));

  let one = standing(vec![item(45, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(
    (settled.state.as_str(), settled.outcome.as_deref(), settled.decision.as_deref()),
    ("waiting", Some("waiting"), Some(WAIT)),
    "the look took the answer up itself, with no event of the reply read",
  );
  assert_eq!(
    peers.merged(45).expect("the wait was written")["labels"][WAITING_WHY_LABEL],
    "its repository is mid-release"
  );
  assert!(peers.bodies("POST /questions").is_empty(), "an answered ask puts no second question");

  // The event of the same reply reaches the minute pass afterwards and finds the ask taken.
  let again = take::answered(
    db,
    &vars,
    &front,
    &service,
    ask.question,
    WAIT,
    Some("its repository is mid-release\n#9,4000000000000"),
  )
  .await
  .expect("the road read the ask");
  assert!(!again, "the answer was already carried out");
  assert_eq!(
    peers
      .bodies("PATCH /items")
      .into_iter()
      .filter(|body| body["ids"].as_array().is_some_and(|ids| ids.contains(&json!(45))))
      .count(),
    1,
    "the wait was written once, by whichever road reached it",
  );
}

// An answer kept for item #46 on a seat whose every try the machine's room stops, while the standing a look reads
// still shows room.
struct Held {
  peers: Peers,
  vars: BTreeMap<String, String>,
  scratch: Scratch,
  _home: tempfile::TempDir,
  _relations: crate::support::relations::Stub,
  front: Arc<agency_server::control::Front>,
  ask: Ask,
}

impl Held {
  async fn new() -> Self {
    let peers = Peers::default();
    let vars = stand(&peers).await;
    let scratch = Scratch::new().await;
    let db = scratch.db();
    let home = tempfile::TempDir::new().unwrap();
    let relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
    let front = crate::support::grounds::front_seeded(db, home.path()).await;

    seat_row(&scratch, "coder-a", true).await;
    repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
    supports(db, "w1", 1).await;
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
           VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
        vec![],
      )
      .await;
    tell_launch_held(
      db,
      &LaunchHeld {
        at: 1,
        held: vec!["available memory 2GB < 4GB".to_owned()],
      },
    )
    .await
    .unwrap();
    peers.set(
      46,
      json!({ "id": 46, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
              "labels": {} }),
    );

    let ask = stand_an_ask(&scratch, 46, "coder-a", 906).await;
    let service = JobService::of(&vars).expect("the job service");

    take::answered(db, &vars, &front, &service, ask.question, START, None)
      .await
      .expect("the answer was read");

    Self {
      peers,
      vars,
      scratch,
      _home: home,
      _relations: relations,
      front,
      ask,
    }
  }

  async fn look(&self, open: Vec<Open>) {
    self.looked(standing(open, vec![seat("coder-a", Some(GLOBAL_PLACE))])).await;
  }

  async fn looked(&self, read: Standing) {
    take::pass(self.scratch.db(), &self.vars, &self.front, &read, now_ms())
      .await
      .expect("the take ran");
  }

  // The item as a look that reads the queue now lists it.
  fn listed(&self) -> Open {
    Open {
      changed_at: self.peers.changed_at(46),
      ..item(46, GLOBAL_PLACE)
    }
  }

  async fn kept(&self) -> Ask {
    take::by_question(self.scratch.db(), self.ask.question)
      .await
      .expect("read")
      .expect("the ask")
  }

  fn tries(&self) -> usize {
    self.peers.bodies("POST /leases").len()
  }
}

#[tokio::test]
async fn a_kept_answer_outlives_the_tries_the_machine_stops() {
  let held = Held::new().await;

  for tried in 2..5 {
    held.look(vec![held.listed()]).await;

    let kept = held.kept().await;

    assert_eq!(held.tries(), tried, "each look tries the launch again");
    assert_eq!(
      (kept.state.as_str(), kept.item_changed),
      (take::PENDING, Some(held.peers.changed_at(46))),
      "{kept:?}"
    );
  }

  assert_eq!(held.peers.bodies("POST /questions").len(), 0, "the supervisor is asked once");
}

#[tokio::test]
async fn a_change_made_while_a_try_holds_the_item_lapses_the_kept_answer() {
  let held = Held::new().await;

  held.peers.rename_in_lease();
  held.look(vec![held.listed()]).await;
  held.look(vec![held.listed()]).await;

  assert_eq!(held.kept().await.state, "withdrawn");
  assert_eq!(held.tries(), 2, "nothing is tried on the changed item");
}

#[tokio::test]
async fn a_kept_answer_launches_nothing_on_an_item_changed_since_the_look_read_it() {
  let held = Held::new().await;
  let listed = held.listed();

  held.peers.change(46, |item| item["title"] = json!("renamed"));
  held.look(vec![listed]).await;

  assert_eq!(held.tries(), 1);
}

// A look's list may be older than the last try, or read while the try held the item and so lack it.
#[tokio::test]
async fn a_look_s_stale_list_takes_no_kept_answer_back_but_a_paused_queue_does() {
  let held = Held::new().await;
  let stale = Open {
    changed_at: 0,
    ..held.listed()
  };

  for list in [vec![], vec![stale]] {
    held.look(list).await;

    assert_eq!(held.kept().await.state, take::PENDING);
  }

  assert_eq!(held.tries(), 1, "a stale reading launches nothing");

  let mut paused = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  paused.paused = vec![held.listed()];
  held.looked(paused).await;

  assert_eq!(held.kept().await.state, "withdrawn");
}

// A kept answer waits while the test line holds new jobs. Labelling the item to start now passes the line, and the
// change the label makes to the item does not take the answer back: it goes out with no question put again.
#[tokio::test]
async fn labelling_an_item_to_start_now_sends_its_kept_answer_out_past_a_long_line() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();
  peers.set(
    48,
    json!({
      "id": 48, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "account": "7" },
    }),
  );

  let ask = stand_an_ask(&scratch, 48, "coder-a", 908).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 2,
      held: vec![],
    },
  )
  .await
  .unwrap();

  let held_by_line = |start_now: bool| {
    let listed = Open {
      changed_at: peers.changed_at(48),
      start_now,
      ..item(48, GLOBAL_PLACE)
    };
    let mut read = standing(vec![listed], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

    read.room.line = vec!["test line: 9 waiting".to_owned()];
    read
  };

  take::pass(db, &vars, &front, &held_by_line(false), now_ms())
    .await
    .expect("the take ran");

  assert_eq!(peers.bodies("POST /leases").len(), 1, "the line holds the kept answer");

  peers.change(48, |item| item["labels"]["start-now"] = json!("true"));
  take::pass(db, &vars, &front, &held_by_line(true), now_ms())
    .await
    .expect("the take ran");

  assert_eq!(peers.bodies("POST /leases").len(), 2, "the launch is taken up past the line");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "the supervisor is not asked a second time");
}

// The answer `start` is given while the line holds new jobs: the launch is stopped by it, the answer is kept with
// nothing held, and once the line shortens it goes out with no question put again.
#[tokio::test]
async fn an_answer_the_test_line_stops_is_kept_and_goes_out_once_the_line_shortens() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let line = TestLine::new();
  let ground = line.ground(db, home.path()).await;
  let front = Arc::new(Front::new(FRONT_TOKEN.to_owned(), ground).unwrap());
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  peers.set(
    49,
    json!({
      "id": 49, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "account": "7" },
    }),
  );
  line.stands(3, 1);

  let ask = stand_an_ask(&scratch, 49, "coder-a", 909).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let kept = take::by_question(db, ask.question).await.expect("read").expect("the ask");

  assert_eq!(kept.state, take::PENDING, "{kept:?}");
  assert!(kept.why.as_deref().is_some_and(|why| why.contains(take::CODE_LINE)), "{:?}", kept.why);
  assert_eq!(peers.bodies("DELETE /leases/77").len(), 1, "the item's lease is given back");

  line.stands(0, 1);

  let listed = Open {
    changed_at: peers.changed_at(49),
    ..item(49, GLOBAL_PLACE)
  };
  let read = standing(vec![listed], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran");

  assert_eq!(peers.bodies("POST /leases").len(), 2, "the launch is taken up again by itself");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "the supervisor is not asked a second time");
}
