//! The order a free seat asks in, in the queue's own order, and what a kept answer and a wait say.

use super::*;

// The top item the seat's place serves, in the queue's order, over what nothing holds.
#[test]
fn a_free_seat_asks_for_the_top_item_of_its_place_in_the_queue_s_order() {
  let coder = seat("coder-a", Some(GLOBAL_PLACE));
  let mut lowest = item(21, GLOBAL_PLACE);
  lowest.priority = -9;
  let mut second = item(23, GLOBAL_PLACE);
  second.priority = -5;
  second.position = 1;
  let mut other_role = item(24, GLOBAL_PLACE);
  other_role.role = Some("reviewer".to_owned());
  let mut in_project = item(25, "project-3");
  in_project.priority = -99;

  let project = seat("coder-p", Some("project-3"));
  let read = standing(
    vec![lowest, item(22, GLOBAL_PLACE), second, other_role, in_project],
    vec![coder.clone(), project.clone()],
  );
  let none: BTreeMap<i64, Ask> = BTreeMap::new();

  assert_eq!(
    take::top_item(&read, &coder, &read.open, &none).map(|found| found.id),
    Some(21),
    "the lowest priority first, a negative one before the rest, then the earliest place, then the lowest \
     number, over what nothing holds"
  );

  // The item at the top stands asked about by another seat already: one answer spares the same question every
  // seat, so the seat goes down the order instead.
  let mut asked = BTreeMap::new();
  asked.insert(21, ask_of(21, "coder-b", "open"));
  assert_eq!(
    take::top_item(&read, &coder, &read.open, &asked).map(|found| found.id),
    Some(23),
    "past the item another seat is asking about, and past the one of another role it could never take"
  );

  // A project's seat sees only its project's items, however low a global one's priority stands; a seat of no
  // place sees none of either, and takes only the runs that name it.
  assert_eq!(
    take::top_item(&read, &project, &read.open, &none).map(|found| (found.id, found.queue.clone())),
    Some((25, "project-3".to_owned()))
  );
  assert_eq!(take::top_item(&read, &seat("coder-h", None), &read.open, &none), None);

  // An item whose `wait` answer has not come is held from every seat, and what it waits for is said with it.
  let mut waiting = item(27, GLOBAL_PLACE);
  waiting.priority = -99;
  waiting.waiting_why = Some("its repository is mid-release".to_owned());
  waiting.waiting_for = vec![take::Wait::ItemEnd(9)];
  let waited = standing(vec![waiting.clone()], vec![coder.clone()]);

  assert_eq!(take::top_item(&waited, &coder, &waited.open, &none).map(|found| found.id), None);
  let (code, said) = take::held_by(&waited, &waiting, None).expect("the wait holds it");
  assert_eq!(code, take::CODE_WAIT);
  assert!(
    said.contains("its repository is mid-release") && said.contains("Job#9 to end"),
    "{said}"
  );
}

// A global seat takes no project's item, whether or not the project holds a seat of its own
// (docs/role-agents.md, 「The place a seat belongs to」).
#[test]
fn a_global_seat_never_asks_for_a_project_s_item() {
  let coder = seat("coder-a", Some(GLOBAL_PLACE));
  let none: BTreeMap<i64, Ask> = BTreeMap::new();

  // A label naming the global seat does not lift it into the project.
  let named = Open {
    agent: Some("coder-a".to_owned()),
    ..item(26, "project-3")
  };
  let read = standing(vec![named], vec![coder.clone()]);
  assert_eq!(take::top_item(&read, &coder, &read.open, &none).map(|found| found.id), None);
}

// Only a seat that is switched on, free here, of a place, not resting, and whose engine has room asks for work of
// its own (docs/role-agents.md, 「A seat at rest」, 「The place a seat belongs to」).
#[test]
fn a_resting_seat_a_seat_of_no_place_and_a_seat_whose_engine_is_full_ask_nothing() {
  let here = seat("coder-a", Some(GLOBAL_PLACE));
  let read = standing(vec![], vec![]);
  assert!(take::may_ask(&read, &here), "a free seat of a place asks");
  assert!(
    take::may_ask(&read, &seat("coder-p", Some("project-3"))),
    "as does a project's own seat"
  );

  let mut resting = here.clone();
  resting.rest = true;
  assert!(
    !take::may_ask(&read, &resting),
    "a seat at rest asks for nothing, and is still handed a run named for it"
  );

  let mut off = here.clone();
  off.enabled = false;
  assert!(!take::may_ask(&read, &off), "a switched-off seat asks for nothing");

  assert!(
    !take::may_ask(&read, &seat("coder-h", None)),
    "a seat of no place takes only the runs that name it"
  );

  let mut peaking = standing(vec![], vec![]);
  peaking.peak = [(here.name.clone(), 0)].into();
  assert!(!take::may_ask(&peaking, &here), "a seat resting for peak hours asks for nothing");

  let mut full = standing(vec![], vec![]);
  full.limited = [here.name.clone()].into_iter().collect();
  assert!(
    !take::may_ask(&full, &here),
    "a seat whose engine serves all of its runs at once asks for nothing"
  );

  let mut carrying = standing(vec![], vec![]);
  carrying.carrying = [here.name.clone()].into_iter().collect();
  assert!(!take::may_ask(&carrying, &here), "a seat carrying a run is not free to ask");

  // The same room a launch is refused by stops the asking, so a supervisor is not asked to spend an answer the
  // machine cannot take, and so does a long test line; an item labelled to start now passes both but memory and
  // disk (docs/agent-control.md, 「A launch waits for room」).
  let normal = item(1, GLOBAL_PLACE);
  let urgent = Open {
    start_now: true,
    ..item(2, GLOBAL_PLACE)
  };
  let top = |read: &Standing| take::top_item(read, &here, &read.open, &BTreeMap::new()).map(|item| item.id);
  let mut held = standing(vec![normal, urgent], vec![here.clone()]);

  held.room.machine = vec!["jobs in progress 8 >= 8".to_owned()];
  assert_eq!(top(&held), Some(2), "the machine holds the item that waits its turn");

  held.room.machine = vec![];
  held.room.line = vec!["test line: 9 waiting".to_owned()];
  assert_eq!(top(&held), Some(2), "and so does the test line");

  held.room.urgent = vec!["available memory 1GB < 4GB".to_owned()];
  assert_eq!(top(&held), None, "neither starts while memory is short");
}

// What an item held by a kept answer says: the machine's own figure while its room is short, the checkout that
// has not freed yet once it has, and never a sentence that asks the supervisor again.
#[test]
fn a_kept_answer_says_which_block_holds_it() {
  let held_start = ask_of(31, "coder-a", take::PENDING);
  let mut item = item(31, GLOBAL_PLACE);
  let mut read = standing(vec![item.clone()], vec![]);

  read.room.machine = vec!["available memory 1.5GB < 4GB".to_owned()];
  let (code, said) = take::held_by(&read, &item, Some(&held_start)).expect("the kept answer holds it");
  assert_eq!(code, take::CODE_ROOM);
  assert!(said.contains("available memory 1.5GB < 4GB") && !said.contains("asked"), "{said}");

  read.room.machine = vec![];
  read.free = vec![];
  let (code, said) = take::held_by(&read, &item, Some(&held_start)).expect("still held");
  assert_eq!(code, take::CODE_CHECKOUT, "{said}");
  assert!(said.contains("w1"), "the repository it waits for a checkout of: {said}");

  read.free = ["w1".to_owned()].to_vec();
  let (code, _) = take::held_by(&read, &item, Some(&held_start)).expect("still held");
  assert_eq!(code, take::CODE_KEPT);

  item.waiting_why = None;
  assert!(take::held_by(&read, &item, None).is_none(), "an item nothing holds is asked about");
}

// What a `wait` answer names is kept as parts and read back as the same things: an item's end, an item going live,
// a seat freeing and a moment.
#[test]
fn a_wait_keeps_every_thing_it_names_and_reads_it_back() {
  let named = vec![
    take::Wait::ItemEnd(9),
    take::Wait::ItemDeploy(10),
    take::Wait::Seat("coder-a".to_owned()),
    take::Wait::At(1_700_000_000_000),
  ];
  let kept = take::kept(&named).expect("something is named");

  assert_eq!(kept, "#9,#10:deploy,@coder-a,1700000000000");
  assert_eq!(take::waits_of(&kept), named, "kept and read back are the same waits");
  assert_eq!(take::kept(&take::waits_of(" #9 , #10:deploy ,")), Some("#9,#10:deploy".to_owned()));
  assert_eq!(
    take::waits_of(" #0, @, #7:never, x, 1700000000000:x "),
    Vec::new(),
    "a part that names no thing is no wait"
  );
  assert_eq!(take::waits_of("a reason written by hand, naming nothing"), Vec::new());
  assert_eq!(take::kept(&[]), None, "a wait naming nothing is kept as no label at all");
  assert!(
    take::waits_said(&named[..2]).contains("Job#9 to end")
      && take::waits_said(&named[..2]).contains("Job#10 to go live"),
    "{}",
    take::waits_said(&named[..2])
  );
}

// A comma piece of several words the grammar all knows is one part per word, so the second line of an answer may
// be written with spaces; one word it does not know keeps the piece whole.
#[test]
fn a_wait_names_its_things_by_spaces_as_well_as_commas() {
  assert_eq!(
    take::waits_of("#5221 #5217:deploy @coder-a"),
    vec![
      take::Wait::ItemEnd(5221),
      take::Wait::ItemDeploy(5217),
      take::Wait::Seat("coder-a".to_owned())
    ]
  );
  assert_eq!(
    take::waits_of("#9 , #10 #11"),
    vec![take::Wait::ItemEnd(9), take::Wait::ItemEnd(10), take::Wait::ItemEnd(11)]
  );
  assert_eq!(
    take::parts_of("#9 when it is done").len(),
    1,
    "a piece with an unknown word stays whole"
  );
  assert_eq!(take::waits_of("#9 when it is done"), Vec::new());
}

// The same label read whole, for the answer of where an item stands: every part stands in its own place in the
// order it was written, each with the form its words are written in, the value of that form and the words
// themselves. A part naming nothing the grammar knows is kept as one it does not rather than dropped, so the
// answer can say that of it — while the take still reads only the parts it can tell whether have come.
#[test]
fn every_part_of_a_waiting_for_label_is_read_with_its_own_words() {
  let held = " #9, @coder-a, seven-ish, #10:deploy , 1700000000000 ";

  assert_eq!(
    take::parts_of(held).iter().map(|part| part.carried()).collect::<Vec<Value>>(),
    vec![
      json!({ "kind": "item-end", "item": 9, "raw": "#9" }),
      json!({ "kind": "seat", "seat": "coder-a", "raw": "@coder-a" }),
      json!({ "kind": "unknown", "raw": "seven-ish" }),
      json!({ "kind": "item-deploy", "item": 10, "raw": "#10:deploy" }),
      json!({ "kind": "moment", "at": 1_700_000_000_000_u64, "raw": "1700000000000" }),
    ],
    "the parts keep the order and the words of the label, and no value stands under another form's key"
  );
  assert_eq!(
    take::waits_of(held),
    vec![
      take::Wait::ItemEnd(9),
      take::Wait::Seat("coder-a".to_owned()),
      take::Wait::ItemDeploy(10),
      take::Wait::At(1_700_000_000_000),
    ],
    "the take reads the parts it knows straight through the one it does not"
  );
  assert_eq!(
    take::parts_of(" #7:never, a reason written by hand ")
      .iter()
      .map(|p| p.raw.as_str())
      .collect::<Vec<_>>(),
    ["#7:never", "a reason written by hand"],
    "a part written by hand names no thing the grammar knows, and both of them stand in the answer"
  );
  assert_eq!(take::parts_of(" , "), Vec::new(), "a label holding no part names nothing");
  assert_eq!(take::parts_of(""), Vec::new());
}

// What each part of one item's wait has come to, told for the answer of where the item stands. Every part is
// judged by the take's own rule and no other: a named item that is gone has come, one still standing open with no
// job of its own ended since the wait was given has not, a seat the wait was not asked by reads as plain
// freeness, a seat that asked by its own name waits for the job it holds, and a form the grammar does not know
// names no thing that could come. A part whose read failed is left untold while every other part stands.
#[tokio::test]
async fn every_part_of_a_wait_is_told_by_the_take_s_own_rule() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let now = now_ms();

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[]).await;
  // A seat that asked by its own name stands behind item 1's waits, and the job it holds has yet to end its
  // review: for that wait the seat has not freed, though a plain look sees a seat carrying no run at work.
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "outcome",
                                   "asked_at", "told_at")
         VALUES (1, 'coder-a', 'todo', 5, 'waiting', 'waiting', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "state", "started_at", "prompt", "notes_through", "review_parked")
         VALUES (7, 41, 9, 'harness', 10, 'w1', 'coder-a', 'run-7', 'reviewing', 0, 'work', 0, true)"#,
      vec![],
    )
    .await;

  let held: BTreeMap<i64, Value> = [
    (7, json!({ "id": 7, "state": "open" })),
    (
      8,
      json!({ "id": 8, "state": "merged", "closeRecord": [
        { "repository": "w1", "phase": "waiting-batch", "commit": "c8" }
      ] }),
    ),
    (9, json!({ "id": 9, "state": "dropped" })),
  ]
  .into_iter()
  .collect();
  let parts = take::parts_of(&format!("#6, #7, #8:deploy, #9:deploy, @coder-a, seven-ish, {now}"));

  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 1, &parts, 0, now, None).await,
    vec![Some(true), Some(false), Some(false), Some(true), Some(false), None, Some(true),],
    "item #6 is gone, #7 stands open, #8 has not gone live, #9 can never go live, the seat that asked by its own \
     name still holds its job, the part written by hand names nothing, and the moment has passed"
  );

  // The same parts read for another item, which no seat asked about with its own name: the plain freeness of the
  // seat decides its part, and the seat carries no run at work.
  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 2, &parts, 0, now, None).await,
    vec![Some(true), Some(false), Some(false), Some(true), Some(true), None, Some(true),],
    "the seat's own rule belongs to the wait asked by that seat alone"
  );

  // The named items were never read: a thing unknown is not a thing gone, so the parts naming items are left
  // untold and every other part is still judged on its own.
  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(None), 1, &parts, 0, now, None).await,
    vec![None, None, None, None, Some(false), None, Some(true),],
    "a read that failed says nothing of what it could not read, and holds nothing else back"
  );

  // A moment still to come has not come, and a seat the wait did not name reads by its own standing: an item the
  // job service does not hold is gone, however long ago the wait was given.
  let later = take::parts_of(&format!("#7, {}, @nobody", now + 600_000));

  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 1, &later, 0, now, None).await,
    vec![Some(false), Some(false), Some(true)],
    "a seat that is nowhere to be read has freed, and a moment ahead has not passed"
  );
}

// An open ask holds its item for every seat; an answer that could not be carried out holds it too, with the
// sentence that says why, so a launch that keeps failing does not put a fresh question every look.
#[test]
fn one_open_ask_holds_its_item_and_a_refused_answer_holds_it_with_its_sentence() {
  let waiting = item(30, GLOBAL_PLACE);
  let read = standing(vec![waiting.clone()], vec![]);

  let (code, said) =
    take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "open"))).expect("the ask holds it");
  assert_eq!(code, take::CODE_ANSWER);
  assert!(said.contains("coder-a") && said.contains("supervisor's answer"), "{said}");

  let (code, said) =
    take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "refused"))).expect("the answer holds it");
  assert_eq!(code, take::CODE_LAUNCH);
  assert!(said.contains("could not be taken") && said.contains("machine's room"), "{said}");

  assert_eq!(take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "launched"))), None);
  assert_eq!(take::held_by(&read, &waiting, None), None, "an item nothing holds is asked about");
}

// Two seats of the global place and an item for each, #47 the more urgent, with an answer kept for #46.
struct Pair {
  peers: Peers,
  vars: BTreeMap<String, String>,
  scratch: Scratch,
  _home: tempfile::TempDir,
  _relations: crate::support::relations::Stub,
  front: Arc<agency_server::control::Front>,
}

impl Pair {
  async fn new() -> Self {
    let peers = Peers::default();
    let vars = stand(&peers).await;
    let scratch = Scratch::new().await;
    let db = scratch.db();
    let home = tempfile::TempDir::new().unwrap();
    let relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
    let front = crate::support::grounds::front_seeded(db, home.path()).await;

    seat_row(&scratch, "coder-a", true).await;
    seat_row(&scratch, "coder-b", true).await;
    repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
    supports(db, "w1", 1).await;
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
           VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
        vec![],
      )
      .await;

    for (number, priority) in [(46, 0), (47, -1)] {
      peers.set(
        number,
        json!({ "id": number, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE,
                "assigneeName": "w1", "priority": priority, "labels": {} }),
      );
    }

    stand_kept(&scratch, 46, "coder-a", 906, 0).await;

    Self {
      peers,
      vars,
      scratch,
      _home: home,
      _relations: relations,
      front,
    }
  }

  async fn look(&self) {
    let listed = [(46, 0), (47, -1)].map(|(number, priority)| Open {
      priority,
      changed_at: self.peers.changed_at(number),
      ..item(number, GLOBAL_PLACE)
    });
    let seats = ["coder-a", "coder-b"].map(|name| seat(name, Some(GLOBAL_PLACE)));
    let read = standing(listed.to_vec(), seats.to_vec());

    take::pass(self.scratch.db(), &self.vars, &self.front, &read, now_ms())
      .await
      .expect("the take ran");
  }

  fn tried(&self) -> Vec<Value> {
    self.peers.bodies("POST /leases").iter().map(|body| body["itemId"].clone()).collect()
  }
}

#[tokio::test]
async fn a_new_start_waits_for_the_kept_answers_and_they_go_out_most_urgent_first() {
  let pair = Pair::new().await;
  let db = pair.scratch.db();
  let service = JobService::of(&pair.vars).expect("the job service");
  let ask = stand_an_ask(&pair.scratch, 47, "coder-b", 907).await;

  take::answered(db, &pair.vars, &pair.front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  assert_eq!(ask_state(db, 47).await, take::PENDING);
  assert_eq!(pair.tried(), Vec::<Value>::new(), "the new answer takes no lease ahead of the kept one");

  pair.look().await;

  assert_eq!(pair.tried(), [json!(47), json!(46)]);
}

#[tokio::test]
async fn a_look_tries_no_kept_answer_after_one_the_machine_has_no_room_for() {
  let pair = Pair::new().await;

  stand_kept(&pair.scratch, 47, "coder-b", 907, 0).await;
  tell_launch_held(
    pair.scratch.db(),
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();
  pair.look().await;

  assert_eq!(pair.tried(), [json!(47)]);
}
