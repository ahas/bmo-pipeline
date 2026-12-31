//! A free seat asked for a stage that waits.

use std::path::{Path, PathBuf};

use super::*;
use crate::support::git::{at, git, git_in, repository_of_one_commit};

// ── stage waits: a stage naming no agent waiting for its supervisor ───────────────────────────────────────────

// A live job at its implementation stage with its stage seats kept as `stages` names, ready to have a stage moved.
async fn stage_job(scratch: &Scratch, job: i64, item: i64, stages: Value) {
  let pipeline = agency_jobs::pipeline_graph::default();
  let plan = ["one", "two", "three"];
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(2), plan.len()).unwrap();
  let seats = json!({ "place": GLOBAL_PLACE, "account": ACCOUNT, "stages": stages });

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_step", "stage_seats",
           "review_nodes")
         VALUES ($1, $2, 77, 'harness', $1, 'worker-stage', 'running', 0, 'work', $3, 2, 'work', $4, $5)"#,
      vec![
        job.into(),
        item.into(),
        serde_json::to_string(&plan).unwrap().into(),
        seats.to_string().into(),
        serde_json::to_string(&nodes).unwrap().into(),
      ],
    )
    .await;
}

// A stage wait as the job writes it when its stage names no agent.
fn a_stage_wait(job: i64, item: i64, key: &str) -> agency_jobs::queue::stage_waits::StageWait {
  agency_jobs::queue::stage_waits::StageWait {
    job,
    item,
    key: key.to_owned(),
    role: "coder".to_owned(),
    model: None,
    place: GLOBAL_PLACE.to_owned(),
    account: Some(ACCOUNT),
    node: None,
    since: 1,
    question: None,
    waited_at: None,
    why: None,
    waiting_for: None,
    asked: None,
    refused_at: None,
    busy: None,
    held: None,
    files: None,
  }
}

// A free seat asks its supervisor about a stage waiting for a seat before the top item of its place, with the job
// number, the stage key and the role in its words, and the wait keeps the question it was asked.
#[tokio::test]
async fn a_free_seat_asks_for_a_waiting_stage_before_the_top_item() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let wait = a_stage_wait(71, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the stage wait is asked about before the top item");
  assert_eq!(asked[0]["askerName"], "coder-a");
  assert_eq!(asked[0]["itemId"], 41);

  let text = asked[0]["text"].as_str().unwrap_or_default();

  assert!(
    text.contains("Job#41") && text.contains("implementation") && text.contains("coder"),
    "the question names the job, the stage key and the role: {text}"
  );

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("the wait stands");

  assert!(kept.question.is_some(), "the wait keeps the question the take put: {kept:?}");
  assert_eq!(take::open(db).await.unwrap().len(), 1, "one ask stands");

  let told = peers.told("queue-ask:coder-a");

  assert!(
    told
      .iter()
      .any(|notice| notice["summary"].as_str().unwrap_or_default().contains("implementation")),
    "the seat's notice names the stage: {told:?}"
  );
}

// The machine's room holds items alone: with no room a free seat still asks about a waiting stage and about no
// item, and the stage ask stands through the looks that follow (docs/agent-control.md, 「A launch waits for room」).
#[tokio::test]
async fn a_stage_is_asked_about_while_the_machine_holds_launches() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));
  agency_jobs::queue::stage_waits::write(db, &a_stage_wait(71, 41, "implementation"))
    .await
    .unwrap();

  let mut roomless = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  roomless.room.machine = vec!["available memory 1.5GB < 4GB".to_owned()];

  for _ in 0..2 {
    take::pass(db, &vars, &front, &roomless, now_ms()).await.expect("the take looked");

    let asked = peers.bodies("POST /questions");

    assert_eq!(asked.len(), 1, "one question, about the stage alone");
    assert_eq!(asked[0]["itemId"], 41);
    assert_eq!(ask_state(db, 41).await, "open");
  }
}

// What a kept answer for item #46 needs to be launched once nothing holds it: its seat, its repository and itself.
async fn stand_launchable(peers: &Peers, scratch: &Scratch) {
  seat_row(scratch, "coder-a", true).await;
  repository(scratch.db(), "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(scratch.db(), "w1", 1).await;
  peers.set(
    46,
    json!({ "id": 46, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  stand_kept(scratch, 46, "coder-a", 906, 0).await;
}

// A seat keeping an answer asks about no second item and still asks about a stage; while that stage ask stands the
// kept answer launches nothing, and a job the seat takes withdraws it.
#[tokio::test]
async fn a_seat_keeping_an_answer_asks_about_stages_alone() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, house.path()).await;

  stand_launchable(&peers, &scratch).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w2" }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let mut other = item(30, GLOBAL_PLACE);
  other.assignee = Some("w2".to_owned());

  let mut read = standing(vec![item(46, GLOBAL_PLACE), other], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  // The checkout the kept answer needs is at work, and the other item's stands free.
  read.free = vec!["w2".to_owned()];
  read.known = vec!["w1".to_owned(), "w2".to_owned()];

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "no second item is asked about");

  agency_jobs::queue::stage_waits::write(db, &a_stage_wait(71, 41, "implementation"))
    .await
    .unwrap();
  read.room.machine = vec!["available memory 1.5GB < 4GB".to_owned()];
  take::pass(db, &vars, &front, &read, now_ms())
    .await
    .expect("the take looked with no room");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the stage is asked about");
  assert_eq!(asked[0]["itemId"], 41);
  assert_eq!(ask_state(db, 46).await, take::PENDING);

  read.room.machine = vec![];
  read.free = vec!["w1".to_owned()];
  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked with room");
  assert_eq!(peers.bodies("POST /leases").len(), 0, "nothing is launched beside the open stage ask");
  assert_eq!(ask_state(db, 46).await, take::PENDING);

  read.carrying = ["coder-a".to_owned()].into();
  take::pass(db, &vars, &front, &read, now_ms())
    .await
    .expect("the take looked at a busy seat");
  assert_eq!(ask_state(db, 46).await, "none", "the seat's other job withdraws the kept answer");
}

// A stage `start` read in the same look as the room returns wins the seat: the kept answer launches nothing and is
// withdrawn on the next look, the seat being promised to the stage.
#[tokio::test]
async fn a_kept_answer_gives_way_to_a_stage_the_seat_is_given() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let ground = crate::support::grounds::ground_with(db.clone(), house.path(), &vars);
  let front =
    Arc::new(agency_server::control::Front::new("test-front".to_owned(), Arc::new(ground)).unwrap());

  stand_launchable(&peers, &scratch).await;
  stage_job(&scratch, 72, 42, json!({})).await;
  peers.set(42, json!({ "id": 42, "state": "leased", "title": "stage job", "labels": {} }));

  let mut wait = a_stage_wait(72, 42, "implementation");

  wait.question = Some(7);
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  stand_an_ask(&scratch, 42, "coder-a", 7).await;
  peers.answer(7, START, None);

  let read = standing(vec![item(46, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");
  assert_eq!(take::by_question(db, 7).await.unwrap().unwrap().state, "seated");
  assert_eq!(ask_state(db, 46).await, take::PENDING);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked again");
  assert_eq!(ask_state(db, 46).await, "none", "the promised seat keeps no answer");
  assert_eq!(peers.bodies("POST /leases").len(), 0, "the item was never launched");
}

// The look that carries a kept answer out asks its seat about no stage, whatever the seat read as when it began.
#[tokio::test]
async fn a_seat_whose_kept_answer_goes_out_asks_no_stage_in_that_look() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, house.path()).await;

  stand_launchable(&peers, &scratch).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));
  agency_jobs::queue::stage_waits::write(db, &a_stage_wait(71, 41, "implementation"))
    .await
    .unwrap();

  let read = standing(vec![item(46, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");

  assert_eq!(peers.bodies("POST /leases").len(), 1, "the kept answer goes out");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "the seat asks about nothing more");
}

// A stage waiting for a seat is asked about even when no open item names the seat's account: the wait's own
// account is what its seat takes, so the take need not find it through an open item's account.
#[tokio::test]
async fn a_waiting_stage_is_asked_about_when_no_open_item_names_its_account() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let wait = a_stage_wait(71, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let mut read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  read.accounts.clear();

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the stage wait is asked about with no open item");
  assert_eq!(asked[0]["askerName"], "coder-a");
  assert_eq!(asked[0]["itemId"], 41);

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("the wait stands");

  assert!(kept.question.is_some(), "the wait keeps the question the take put: {kept:?}");
}

// A seat of another role, another place, another model or another node is asked for no stage wait, and with no item
// open it asks nothing at all.
#[tokio::test]
async fn a_seat_of_another_role_place_model_or_node_is_asked_for_no_stage_wait() {
  let mut wait = a_stage_wait(71, 41, "implementation");

  wait.model = Some("claude-opus-5".to_owned());
  wait.node = Some("node-a".to_owned());

  let mut right = seat("coder-a", Some(GLOBAL_PLACE));

  right.model = Some("claude-opus-5".to_owned());
  right.home_node = Some("node-a".to_owned());
  assert!(take::serves_stage(&right, &wait), "the matching seat takes it");

  let mut role = right.clone();
  role.role = "reviewer".to_owned();
  assert!(!take::serves_stage(&role, &wait), "another role");

  let mut place = right.clone();
  place.place = Some("project-3".to_owned());
  assert!(!take::serves_stage(&place, &wait), "another place");

  let mut model = right.clone();
  model.model = Some("deepseek-flash".to_owned());
  assert!(!take::serves_stage(&model, &wait), "another model");

  let mut node = right.clone();
  node.home_node = Some("node-b".to_owned());
  assert!(!take::serves_stage(&node, &wait), "another node");

  let mut account = right.clone();
  account.owner_account = Some(ACCOUNT + 1);
  assert!(!take::serves_stage(&account, &wait), "another account than the wait's");

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![], vec![role, place, model, node]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert!(
    peers.bodies("POST /questions").is_empty(),
    "no seat that cannot take the stage asks about it"
  );
}

// A `start` answer gives the waiting stage the agent of the seat that asked, writes it through the job's lease,
// records the ask `seated` and forgets the wait.
#[tokio::test]
async fn a_start_answer_gives_a_waiting_stage_the_seat_that_asked() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 72, 42, json!({})).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" =
           jsonb_set("stage_seats"::jsonb, '{named}', '["implementation"]')::text WHERE "id" = 72"#,
      vec![],
    )
    .await;
  peers.set(42, json!({ "id": 42, "state": "leased", "title": "stage job", "labels": {} }));

  let mut wait = a_stage_wait(72, 42, "implementation");

  wait.question = Some(7);
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  stand_an_ask(&scratch, 42, "coder-a", 7).await;

  let house = tempfile::TempDir::new().unwrap();
  let ground = crate::support::grounds::ground_with(db.clone(), house.path(), &vars);
  let front =
    Arc::new(agency_server::control::Front::new("test-front".to_owned(), Arc::new(ground)).unwrap());
  let service = JobService::of(&vars).expect("a job service");

  assert!(
    take::answered(db, &vars, &front, &service, 7, START, None)
      .await
      .expect("the answer is carried out")
  );

  let ask = take::by_question(db, 7).await.unwrap().unwrap();

  assert_eq!((ask.state.as_str(), ask.outcome.as_deref()), ("seated", Some("seated")));
  assert!(
    agency_jobs::queue::stage_waits::read(db, 72, "implementation").await.unwrap().is_none(),
    "the wait is forgotten once the stage has its agent"
  );

  let row = store::one(db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = 72"#, vec![])
    .await
    .unwrap()
    .unwrap();
  let seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  assert_eq!(seats["stages"]["implementation"]["agent"], "coder-a", "{seats}");
  assert_eq!(seats["named"], json!([]), "the seat that asked was not chosen: {seats}");

  let merged = peers.merged(42).expect("the stage label is written through the job's lease");

  assert_eq!(merged["labels"]["agent-implementation"], "coder-a", "{merged}");
}

// A stage wait written before an answer was kept still reads, with no answer on it.
#[test]
fn a_stage_wait_written_before_its_answer_was_kept_still_reads() {
  let old = r#"{"job":1,"item":2,"key":"implementation","role":"coder","model":null,"place":"todo","account":null,
    "node":null,"since":5,"question":null,"waited_at":7}"#;
  let wait: agency_jobs::queue::stage_waits::StageWait = serde_json::from_str(old).expect("reads");

  assert_eq!(
    (wait.waited_at, wait.why, wait.waiting_for, wait.asked, wait.refused_at),
    (Some(7), None, None, None, None)
  );
}

// A restart writes the wait again; what the supervisor answered carries over, and what the new record is made of
// replaces the rest.
#[tokio::test]
async fn a_restart_keeps_the_answer_a_stage_wait_holds() {
  use agency_jobs::queue::stage_waits;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let mut wait = a_stage_wait(70, 40, "implementation");

  wait.since = 5;
  wait.waited_at = Some(9);
  wait.why = Some("the release".to_owned());
  wait.waiting_for = Some("#41".to_owned());
  wait.asked = Some("coder-a".to_owned());
  stage_waits::write(db, &wait).await.unwrap();

  let mut fresh = a_stage_wait(70, 40, "implementation");

  fresh.since = 99;
  fresh.role = "reviewer".to_owned();
  stage_waits::write_again(db, &fresh).await.unwrap();

  let kept = stage_waits::read(db, 70, "implementation").await.unwrap().expect("stands");

  assert_eq!((kept.since, kept.waited_at, kept.why.as_deref()), (5, Some(9), Some("the release")));
  assert_eq!((kept.waiting_for.as_deref(), kept.asked.as_deref()), (Some("#41"), Some("coder-a")));
  assert_eq!(kept.role, "reviewer");
}

// A stage job waiting at `item` 44 in repository w1, and the seat that asks for it, on a store with every
// peer's item set by the caller.
async fn waiting_stage(peers: &Peers, scratch: &Scratch, question: Option<i64>) {
  let db = scratch.db();

  seat_row(scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[]).await;
  supports(db, "w1", 1).await;
  stage_job(scratch, 74, 44, json!({})).await;
  peers.set(
    44,
    json!({ "id": 44, "state": "leased", "title": "stage job", "roomId": 5, "assigneeName": "w1" }),
  );

  let mut wait = a_stage_wait(74, 44, "verification");

  wait.question = question;
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  if let Some(question) = question {
    stand_an_ask(scratch, 44, "coder-a", question).await;
  }
}

// A `wait` answer is judged for a stage as it is for a new item: taken, it is kept on the stage's wait and writes
// no label; the stage is not asked about again while what it named has not come, however long it waits, and is
// asked once all of it has.
#[tokio::test]
async fn a_wait_answer_keeps_a_stage_waiting_until_what_it_named_has_come() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  waiting_stage(&peers, &scratch, Some(8)).await;
  peers.set(45, json!({ "id": 45, "state": "open", "queueName": GLOBAL_PLACE }));
  peers.set(46, json!({ "id": 46, "state": "open", "queueName": GLOBAL_PLACE }));

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let service = JobService::of(&vars).expect("a job service");

  assert!(
    take::answered(db, &vars, &own, &service, 8, WAIT, Some("the verifier is busy\n#45 #46"))
      .await
      .expect("the answer is carried out")
  );

  let ask = take::by_question(db, 8).await.unwrap().unwrap();

  assert_eq!((ask.state.as_str(), ask.outcome.as_deref()), ("waiting", Some("waiting")));
  assert_eq!(
    ask.why.as_deref(),
    Some("the verifier is busy"),
    "only the reason line is kept on the ask"
  );
  assert!(
    peers.merged(44).is_none(),
    "a running job's lease holds its labels fixed, so none is written"
  );

  let kept = agency_jobs::queue::stage_waits::read(db, 74, "verification")
    .await
    .unwrap()
    .expect("the wait stands");
  let waited = kept.waited_at.expect("the moment of the wait is kept");

  assert_eq!(kept.question, None, "the ask is closed: {kept:?}");
  assert_eq!(kept.why.as_deref(), Some("the verifier is busy"));
  assert_eq!(kept.waiting_for.as_deref(), Some("#45,#46"));
  assert_eq!(kept.asked.as_deref(), Some("coder-a"));

  let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let span = policy::queue_idle::QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);

  take::pass(db, &vars, &own, &read, waited + span * 3)
    .await
    .expect("the take looked well past the span");
  assert!(
    peers.bodies("POST /questions").is_empty(),
    "the stage is not asked about again while it waits"
  );

  peers.set(45, json!({ "id": 45, "state": "done", "queueName": GLOBAL_PLACE }));
  take::pass(db, &vars, &own, &read, waited + span * 3)
    .await
    .expect("the take looked with one come");
  assert!(peers.bodies("POST /questions").is_empty(), "one of two named is not enough");

  peers.set(46, json!({ "id": 46, "state": "dropped", "queueName": GLOBAL_PLACE }));
  take::pass(db, &vars, &own, &read, waited + span * 3)
    .await
    .expect("the take looked with both come");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "the stage is asked once both have come");

  let freed = agency_jobs::queue::stage_waits::read(db, 74, "verification")
    .await
    .unwrap()
    .expect("stands");

  assert_eq!((freed.waited_at, freed.why, freed.waiting_for, freed.asked), (None, None, None, None));
}

// Each thing a stage's answer may name asks the stage again once it has come or can never come, and not before.
#[tokio::test]
async fn a_waiting_stage_is_asked_again_when_what_it_named_comes_or_cannot() {
  // (what the answer named, the items of the job service, whether it is asked at once, whether coder-b is switched
  // off)
  type Case<'a> = (&'a str, Vec<(i64, &'a str)>, bool, bool);

  let cases: Vec<Case> = vec![
    ("#45", vec![(45, "open")], false, false),
    ("#45", vec![(45, "dropped")], true, false),
    ("#45", vec![], true, false),
    ("#45:deploy", vec![(45, "merged")], true, false),
    ("#45:deploy", vec![(45, "open")], false, false),
    ("#45:deploy", vec![(45, "done")], true, false),
    // The seat the answer names is at work on a job of its own in every case, so an idle seat is never what lets
    // the stage be asked: only its being switched off is.
    ("@coder-b", vec![], false, false),
    ("@coder-b", vec![], true, true),
    ("20", vec![], true, false),
    ("9000", vec![], false, false),
  ];

  for (named, items, asked, off) in cases {
    let peers = Peers::default();
    let vars = stand(&peers).await;
    let scratch = Scratch::new().await;
    let db = scratch.db();

    waiting_stage(&peers, &scratch, None).await;
    scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "place", "rest")
           VALUES ('coder-b', 'coder', 'claude-code', 'claude-opus-5', $1, 'todo', 0)"#,
        vec![u8::from(!off).into()],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                               "state", "started_at", "prompt", "item_agent")
           VALUES (91, 48, 7, 'harness', 91, 'worker-b', 'running', 0, 'work', 'coder-b')"#,
        vec![],
      )
      .await;

    for (number, state) in &items {
      peers.set(*number, json!({ "id": number, "state": state, "queueName": GLOBAL_PLACE }));
    }

    let mut wait = agency_jobs::queue::stage_waits::read(db, 74, "verification").await.unwrap().unwrap();

    wait.question = None;
    wait.waited_at = Some(1);
    wait.why = Some("later".to_owned());
    wait.waiting_for = Some(named.to_owned());
    wait.asked = Some("coder-a".to_owned());
    agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

    let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());

    take::pass(db, &vars, &own, &read, 30).await.expect("the take looked");
    assert_eq!(
      peers.bodies("POST /questions").len(),
      usize::from(asked),
      "{named} {items:?}, coder-b switched off: {off}"
    );
  }
}

// A stage's answer is refused as a new item's is, and the refused stage rests the span before it is asked again.
#[tokio::test]
async fn a_refused_wait_answer_rests_a_stage_for_the_span() {
  let cases: [(&str, &str); 5] = [
    ("\n#45", "names why"),
    ("later\n#44", "belongs"),
    ("later\n#999", "does not hold"),
    ("later\n#60", "already come"),
    ("later", "none runs"),
  ];

  for (said, expects) in cases {
    let peers = Peers::default();
    let vars = stand(&peers).await;
    let scratch = Scratch::new().await;
    let db = scratch.db();

    waiting_stage(&peers, &scratch, Some(8)).await;
    peers.set(45, json!({ "id": 45, "state": "open", "queueName": GLOBAL_PLACE }));
    peers.set(60, json!({ "id": 60, "state": "done", "queueName": GLOBAL_PLACE }));

    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());
    let service = JobService::of(&vars).expect("a job service");

    take::answered(db, &vars, &own, &service, 8, WAIT, Some(said))
      .await
      .expect("the answer was read");

    let ask = take::by_question(db, 8).await.unwrap().unwrap();

    assert_eq!(ask.outcome.as_deref(), Some("refused"), "{said}");
    assert!(ask.why.unwrap_or_default().contains(expects), "{said}");

    let kept = agency_jobs::queue::stage_waits::read(db, 74, "verification").await.unwrap().unwrap();
    let at = kept.refused_at.expect("the refusal is kept");

    assert_eq!((kept.question, kept.why, kept.waited_at), (None, None, None), "{said}");

    let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
    let span = policy::queue_idle::QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);

    take::pass(db, &vars, &own, &read, at + span - 1)
      .await
      .expect("the take looked in the span");
    assert!(peers.bodies("POST /questions").is_empty(), "{said}: the refused stage rests");
    take::pass(db, &vars, &own, &read, at + span)
      .await
      .expect("the take looked past the span");
    assert_eq!(peers.bodies("POST /questions").len(), 1, "{said}: and is asked once it has");
  }
}

// An answer naming nothing waits for a job of the stage's repository, other than its own, to end.
#[tokio::test]
async fn a_stage_answer_naming_nothing_waits_for_another_job_of_its_repository() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  waiting_stage(&peers, &scratch, Some(8)).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "prompt")
         VALUES (90, 47, 7, 'harness', 90, 'w1-w2', 'running', 0, 'work')"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "worker_name" = 'w1-w3' WHERE "id" = 74"#, vec![])
    .await;

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let service = JobService::of(&vars).expect("a job service");

  take::answered(db, &vars, &own, &service, 8, WAIT, Some("until a job ends"))
    .await
    .expect("the answer was read");
  assert_eq!(take::by_question(db, 8).await.unwrap().unwrap().outcome.as_deref(), Some("waiting"));

  let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &own, &read, now_ms() + 1_000).await.expect("the take looked");
  assert!(
    peers.bodies("POST /questions").is_empty(),
    "nothing has ended: the stage's own job is not counted"
  );

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "ended_at" = $1 WHERE "id" = 90"#,
      vec![(now_ms() + 500).into()],
    )
    .await;
  take::pass(db, &vars, &own, &read, now_ms() + 1_000).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "another job of the repository ended");
}

// An answer naming the seat that asked is judged without the stage's own job, and taken while that seat holds a
// job of another item.
#[tokio::test]
async fn a_stage_answer_naming_its_own_seat_waits_for_that_seat_s_other_job() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  waiting_stage(&peers, &scratch, Some(8)).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "item_agent", "state", "started_at", "prompt")
         VALUES (91, 48, 7, 'harness', 91, 'w1-w2', 'coder-a', 'running', 0, 'work')"#,
      vec![],
    )
    .await;

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let service = JobService::of(&vars).expect("a job service");

  take::answered(db, &vars, &own, &service, 8, WAIT, Some("until the seat frees\n@coder-a"))
    .await
    .expect("the answer was read");
  assert_eq!(take::by_question(db, 8).await.unwrap().unwrap().outcome.as_deref(), Some("waiting"));

  let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &own, &read, now_ms() + 1_000).await.expect("the take looked");
  assert!(peers.bodies("POST /questions").is_empty(), "the seat's job stands");

  scratch
    .run(r#"UPDATE "jobs" SET "state" = 'ended', "ended_at" = 1 WHERE "id" = 91"#, vec![])
    .await;
  take::pass(db, &vars, &own, &read, now_ms() + 1_000).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "the seat's job ended");
}

// A seat promised to a moved stage asks for neither an item nor another job's stage until the job holds it, and
// asks as usual once its active request names it.
#[tokio::test]
async fn a_seat_promised_to_a_moved_stage_asks_for_nothing_until_the_job_holds_it() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(
    &scratch,
    73,
    43,
    json!({ "implementation": { "agent": "coder-a", "model": null, "role": "coder" } }),
  )
  .await;
  stage_job(&scratch, 75, 41, json!({})).await;

  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "other stage", "roomId": 5 }));

  let wait = a_stage_wait(75, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert!(
    peers.bodies("POST /questions").is_empty(),
    "the seat promised to job 73 asks about neither the item nor the other job's stage"
  );
  assert!(take::open(db).await.unwrap().is_empty(), "no ask stands");

  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('held-a', 'held-a', 'job-73', 'job', 'coder', '/checkouts/', 'deepseek', 'deepseek-flash', '',
           1, 'active', 0, 'foreground', 'coder-a')"#,
      vec![],
    )
    .await;

  take::pass(db, &vars, &own, &read, now_ms())
    .await
    .expect("the take looked once the job holds the seat");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the seat asks as usual once its request names it");
  assert_eq!(asked[0]["itemId"], 41, "the oldest stage wait of another job is asked first");
}

// A stage that was answered with its asking seat's own name holds that seat off while a job of another item stands
// on it, and holds nothing off before the answer or once the seat's job has ended.
#[tokio::test]
async fn a_stage_answered_with_its_own_seat_holds_that_seat_off() {
  let peers = Peers::default();
  let scratch = Scratch::new().await;
  let db = scratch.db();

  waiting_stage(&peers, &scratch, None).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "item_agent", "state", "started_at", "prompt")
         VALUES (91, 48, 7, 'harness', 91, 'w1-w2', 'coder-a', 'running', 0, 'work')"#,
      vec![],
    )
    .await;

  let held_off = async || {
    agency_jobs::watches::queue_idle::held(db, &agency_server::peers::machines::NoMachines, vec![], None)
      .await
      .unwrap()
      .held_off
  };

  assert!(held_off().await.is_empty(), "no answer, no hold");

  let mut wait = agency_jobs::queue::stage_waits::read(db, 74, "verification").await.unwrap().unwrap();

  wait.waited_at = Some(1);
  wait.why = Some("later".to_owned());
  wait.waiting_for = Some("@coder-a".to_owned());
  wait.asked = Some("coder-a".to_owned());
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  assert_eq!(held_off().await, ["coder-a"]);

  scratch
    .run(r#"UPDATE "jobs" SET "state" = 'ended', "ended_at" = 1 WHERE "id" = 91"#, vec![])
    .await;
  assert!(held_off().await.is_empty(), "the seat's job ended");
}

// A job waiting for a road or a supply gave its seat back and promises it to no stage: the seat asks as usual.
#[tokio::test]
async fn a_seat_of_a_job_waiting_for_a_road_or_a_supply_is_promised_to_no_stage() {
  for kind in [agency_server::job_hold::ROAD, agency_server::job_hold::SUPPLY] {
    seat_promised_to_a_waiting_job(kind).await;
  }
}

async fn seat_promised_to_a_waiting_job(kind: &str) {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(
    &scratch,
    73,
    43,
    json!({ "implementation": { "agent": "coder-a", "model": null, "role": "coder" } }),
  )
  .await;
  stage_job(&scratch, 75, 41, json!({})).await;

  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "other stage", "roomId": 5 }));
  agency_jobs::queue::stage_waits::write(db, &a_stage_wait(75, 41, "implementation"))
    .await
    .unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  scratch
    .run(
      r#"UPDATE "jobs" SET "held_kind" = $1, "held_for" = 'waiting' WHERE "id" = 73"#,
      vec![kind.into()],
    )
    .await;

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert_eq!(
    peers.bodies("POST /questions").len(),
    1,
    "{kind}: the seat of the job that waits is promised to no stage"
  );
}

// A job parked on its owner's question gave its seat back and is promised none, a job held for a road likewise,
// and a moved stage's seat stays promised across a restart beside them.
#[tokio::test]
async fn a_parked_job_promises_no_seat_beside_a_moved_stage_and_a_job_waiting_for_a_road() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let seats = ["coder-moved", "coder-parked", "coder-road"];

  for (job, name) in (81..).zip(seats) {
    seat_row(&scratch, name, true).await;
    stage_job(
      &scratch,
      job,
      job,
      json!({ "implementation": { "agent": name, "model": null, "role": "coder" } }),
    )
    .await;
  }

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_parked" = true WHERE "id" = 82"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "held_kind" = $1, "held_for" = 'waiting' WHERE "id" = 83"#,
      vec![agency_server::job_hold::ROAD.into()],
    )
    .await;
  stage_job(&scratch, 75, 41, json!({})).await;
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "other stage", "roomId": 5 }));
  agency_jobs::queue::stage_waits::write(db, &a_stage_wait(75, 41, "implementation"))
    .await
    .unwrap();

  let open = [30, 31].map(|id| item(id, GLOBAL_PLACE));

  for id in [30, 31] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let read = standing(open.to_vec(), seats.map(|name| seat(name, Some(GLOBAL_PLACE))).to_vec());
  let asking = async || {
    let mut asking: Vec<String> = take::open(db).await.unwrap().into_iter().map(|ask| ask.agent).collect();

    asking.sort();
    asking
  };

  for restart in ["first", "after a restart"] {
    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());

    take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

    assert_eq!(asking().await, ["coder-parked", "coder-road"], "{restart}");
  }
}

// A record kept before the busy agent was written reads, and forgetting a job's busy waits leaves those for a seat
// to be named.
#[tokio::test]
async fn forgetting_a_job_s_busy_waits_leaves_its_waits_for_a_seat() {
  use agency_jobs::queue::stage_waits;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let mut old = serde_json::to_value(a_stage_wait(71, 41, "review")).unwrap();

  old.as_object_mut().unwrap().remove("busy");
  agency_server::queue::settings::set(db, &format!("{}71:review", stage_waits::PREFIX), &old.to_string())
    .await
    .unwrap();

  let mut busy = a_stage_wait(71, 41, "implementation");

  busy.busy = Some("coder-b".to_owned());
  stage_waits::write(db, &busy).await.unwrap();
  stage_waits::forget_busy(db, 71).await.unwrap();

  let left: Vec<String> = stage_waits::every(db).await.unwrap().into_iter().map(|wait| wait.key).collect();

  assert_eq!(left, ["review"]);
}

// A stage still in a busy agent's line is asked about with that agent named, and `start` moves it as a stage under
// way is moved: the job carrying it is marked moved.
#[tokio::test]
async fn a_start_answer_moves_a_stage_waiting_for_a_busy_agent() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 73, 43, json!({ "implementation": { "agent": "coder-b" } })).await;
  peers.set(
    43,
    json!({ "id": 43, "state": "leased", "title": "stage job", "labels": {}, "roomId": 9 }),
  );
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-73' WHERE "id" = 73"#, vec![]).await;
  keep(
    db,
    &InFlight {
      session: "worker-73@worker".into(),
      run: "job-73".into(),
      key: None,
      agent: "worker-73".into(),
      chat_id: None,
      ledger: None,
      job: Some(73),
      seat: None,
      started_at: now_ms(),
    },
  )
  .await;

  let mut wait = a_stage_wait(73, 43, "implementation");

  wait.busy = Some("coder-b".to_owned());
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let ground = crate::support::grounds::ground_with(db.clone(), house.path(), &vars);
  let front =
    Arc::new(agency_server::control::Front::new("test-front".to_owned(), Arc::new(ground)).unwrap());

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");
  let text = asked[0]["text"].as_str().unwrap_or_default();

  assert!(
    text.contains("coder-b") && !text.contains('{'),
    "the question names the busy agent: {text}"
  );

  let question = agency_jobs::queue::stage_waits::read(db, 73, "implementation")
    .await
    .unwrap()
    .and_then(|wait| wait.question)
    .expect("the wait keeps its question");
  let service = JobService::of(&vars).expect("a job service");

  assert!(take::answered(db, &vars, &front, &service, question, START, None).await.unwrap());

  let ask = take::by_question(db, question).await.unwrap().unwrap();

  assert_eq!(ask.outcome.as_deref(), Some("seated"), "{ask:?}");

  let seats = scratch
    .count(
      r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 73
           AND "stage_seats"::jsonb #>> '{stages,implementation,agent}' = 'coder-a'"#,
      vec![],
    )
    .await;

  assert_eq!(seats, 1, "the stage's seat is the one that asked");
  assert!(agency_server::queue::stops::job_move_reason(db, 73).await.unwrap().is_some());
  assert!(agency_jobs::queue::stage_waits::read(db, 73, "implementation").await.unwrap().is_none());
}

// Each line of what holds a stage that has no question and no `wait` answer (docs/api.md, 「assignments and
// jobs」), and a free seat never read as the seats being busy.
#[test]
fn a_stage_says_the_first_thing_that_holds_it() {
  let coder = |name: &str| seat(name, Some(GLOBAL_PLACE));
  let wait = a_stage_wait(71, 41, "implementation");
  let held = |read: &Standing, wait: &_, asks: &[Ask], promised: &[&str], unasked: bool| {
    let promised = promised.iter().map(|name| (*name).to_owned()).collect();

    take::stage_held(read, wait, asks, &promised, unasked, 1_000_000_000)
  };
  let one = standing(vec![], vec![coder("coder-a")]);
  let two = standing(vec![], vec![coder("coder-a"), coder("coder-b")]);
  let other_item = [ask_of(30, "coder-a", "open")];

  let mut refused = wait.clone();
  refused.refused_at = Some(1_000_000_000);
  assert_eq!(held(&one, &refused, &[], &[], false), "launch-refused");
  assert_eq!(held(&one, &wait, &[], &[], true), "take-failed");
  assert_eq!(held(&one, &wait, &[ask_of(41, "coder-b", "open")], &[], false), "supervisor-answer");
  assert_eq!(held(&standing(vec![], vec![]), &wait, &[], &[], false), "no-seat-of-place");
  assert_eq!(held(&one, &wait, &[], &[], false), "could_start");
  assert_eq!(held(&two, &wait, &other_item, &[], false), "could_start");
  assert_eq!(held(&one, &wait, &other_item, &[], false), "agents_asking");
  assert_eq!(held(&one, &wait, &[], &["coder-a"], false), "agents_busy");
  assert_eq!(held(&two, &wait, &[], &["coder-a"], false), "could_start");

  // An engine at its limit makes its seat unusable too, and the limit is what is said.
  let mut full = one.clone();
  full.limited = ["coder-a".to_owned()].into();
  full.unusable = [("coder-a".to_owned(), "all of its runs".to_owned())].into();
  assert_eq!(held(&full, &wait, &[], &[], false), "server-concurrency");

  let mut peaking = one.clone();
  peaking.peak = [("coder-a".to_owned(), 1)].into();
  assert_eq!(held(&peaking, &wait, &[], &[], false), "agents_peak_resting");

  let mut resting = one.clone();
  resting.agents[0].rest = true;
  assert_eq!(held(&resting, &wait, &[], &[], false), "agents_resting");

  let mut unusable = one.clone();
  unusable.unusable = [("coder-a".to_owned(), "its road is blocked".to_owned())].into();
  assert_eq!(held(&unusable, &wait, &[], &[], false), "agents_unusable");

  let mut working = one.clone();
  working.carrying = vec!["coder-a".to_owned()];
  assert_eq!(held(&working, &wait, &[], &[], false), "agents_busy");
}

// A look writes why each stage still waits and tells the job as changed only where that differs: once as the
// question is put, not by a look that changes nothing. A record kept before the reason was held is written too, and
// one forgotten is not brought back.
#[tokio::test]
async fn a_look_notes_why_a_stage_waits_and_tells_its_job_as_changed_once() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());
  let mut changed = front.ground().events.subscribe_wire(Some(vec!["job.changed".to_owned()]));
  let mut told = move || std::iter::from_fn(|| changed.ready()).count();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let mut legacy = serde_json::to_value(a_stage_wait(71, 41, "implementation")).unwrap();
  legacy.as_object_mut().unwrap().remove("held");
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('stage_seat_wait:71:implementation', $1)"#,
      vec![legacy.to_string().into()],
    )
    .await;

  let mut busy = seat("coder-a", Some(GLOBAL_PLACE));
  busy.rest = true;
  let resting = standing(vec![], vec![busy]);

  take::pass(db, &vars, &front, &resting, now_ms()).await.expect("the take looked");

  let kept = stage_waits::read(db, 71, "implementation").await.unwrap().unwrap();

  assert_eq!(kept.held.as_deref(), Some("agents_resting"));
  assert_eq!(told(), 1);
  take::pass(db, &vars, &front, &resting, now_ms()).await.expect("the take looked");
  assert_eq!(told(), 0);

  let free = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take looked");
  assert_eq!(told(), 1, "the question put is told once");
  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take looked");
  assert_eq!(told(), 0);

  stage_waits::forget(db, 71, "implementation").await.unwrap();

  assert!(
    !stage_waits::note_held(db, 71, "implementation", Some("agents_busy"), None)
      .await
      .unwrap()
  );
  assert!(stage_waits::read(db, 71, "implementation").await.unwrap().is_none());
}

// A stage left naming a question no ask is open under no longer waits on the supervisor's answer.
#[tokio::test]
async fn a_look_takes_a_closed_question_off_a_stage() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());
  let mut changed = front.ground().events.subscribe_wire(Some(vec!["job.changed".to_owned()]));
  let mut told = move || std::iter::from_fn(|| changed.ready()).count();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;

  let mut wait = a_stage_wait(71, 41, "implementation");
  wait.question = Some(900);
  stage_waits::write(db, &wait).await.unwrap();

  let mut working = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  working.carrying = vec!["coder-a".to_owned()];

  take::pass(db, &vars, &front, &working, now_ms()).await.expect("the take looked");

  let kept = stage_waits::read(db, 71, "implementation").await.unwrap().unwrap();

  assert_eq!((kept.question, kept.held.as_deref()), (None, Some("agents_busy")));
  assert_eq!(told(), 1);
  take::pass(db, &vars, &front, &working, now_ms()).await.expect("the take looked");
  assert_eq!(told(), 0);
}

// A stage ask whose question was taken back ends on the take's next look: the stage rests and the seat is free.
#[tokio::test]
async fn a_stage_ask_whose_question_was_taken_back_ends_and_frees_its_seat() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let mut wait = a_stage_wait(71, 41, "implementation");

  wait.question = Some(900);
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  stand_an_ask(&scratch, 41, "coder-a", 900).await;
  peers.question_state(900, "withdrawn");

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("the wait stands");

  assert!(kept.question.is_none() && kept.refused_at.is_some(), "the stage rests: {kept:?}");

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked again");

  let asked = peers.bodies("POST /questions");

  assert_eq!(
    asked.iter().map(|body| body["itemId"].as_i64()).collect::<Vec<_>>(),
    vec![Some(30)],
    "the seat asks the open item and not the resting stage"
  );
  assert_eq!(peers.told("queue-ask:").len(), 1, "the open item's notice alone");
}

// ── the same-file order at the first implementation ────────────────────────────────────────────────────────

// The job's own checkout "web", one commit behind its remote's main: the checkout and the repository main came from.
async fn checkout_behind_main(scratch: &Scratch, root: &Path, job: i64, item: i64) -> (PathBuf, PathBuf) {
  let (origin, author, checkout) = (root.join("origin.git"), root.join("author"), root.join("web"));

  repository_of_one_commit(&author);
  git(&["clone", "-q", "--bare", &at(&author), &at(&origin)]);
  git(&["clone", "-q", &at(&origin), &at(&checkout)]);
  git_in(&author, &["commit", "-q", "--allow-empty", "-m", "the earlier job's change"]);
  git_in(&author, &["push", "-q", &at(&origin), "main"]);
  repository(scratch.db(), "web", &at(&checkout), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'web', 'running', 0, 0)"#,
      vec![job.into(), item.into()],
    )
    .await;

  (checkout, author)
}

// An implementation is neither seated nor sent while an earlier job changing the same files is not merged, and is
// settled from the start, its checkout on the remote's main, once it is; sent back after that, it waits for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_implementation_is_settled_only_once_the_earlier_job_merged() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let ground = Arc::new(crate::support::grounds::seeded_with(db, house.path(), &vars).await);
  seat_row(&scratch, "coder-a", true).await;

  let root = tempfile::tempdir().unwrap();
  let (checkout, author) = checkout_behind_main(&scratch, root.path(), 71, 41).await;
  let head = |folder: &Path| git_in(folder, &["rev-parse", "HEAD"]);

  let named = || {
    vec![bmo_agency_client::PlannedChange {
      repository: "web".to_owned(),
      path: "src/a.rs".to_owned(),
    }]
  };

  for (job, item) in [(71, 41), (72, 42)] {
    stage_job(&scratch, job, item, json!({})).await;
    peers.set(item, json!({ "id": item, "state": "leased", "title": "stage job", "roomId": 9 }));
    agency_jobs::same_files::declared(db, item, named()).await.unwrap();
  }

  let mut earlier = a_stage_wait(72, 42, "implementation");

  earlier.role = "coder".to_owned();
  assert!(!agency_jobs::same_files::stage_gate(&ground, earlier).await.unwrap());

  let sessions = crate::support::stand_in::StandIn::holding();
  let send = || agency_jobs::job_review::ReviewSend {
    words: "Do this stage now.".into(),
    resume: None,
    fresh: false,
  };
  let carried = tokio::spawn(agency_jobs::control::work::carry_review_send(
    ground.clone(),
    Some(sessions.clone()),
    71,
    send(),
  ));
  let held_for = async |said: &str| {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
      loop {
        let found = scratch
          .count(
            r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 71 AND "held_for" LIKE $1"#,
            vec![format!("%{said}%").into()],
          )
          .await;

        if found == 1 {
          return;
        }

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
      }
    })
    .await
    .unwrap_or_else(|_| panic!("the job is not held for: {said}"));
  };

  held_for("waits for Job#42 to be merged: both change web:src/a.rs").await;
  assert!(sessions.sends().is_empty(), "nothing is sent while it waits");
  assert_ne!(head(&checkout), head(&author), "the checkout is behind while it waits");

  peers.change(42, |item| {
    item["state"] = json!("done");
    item["labels"]["change-merged"] = json!("1");
  });
  agency_jobs::same_files::pass(&ground).await.unwrap();

  held_for("waits for the supervisor to give it a seat").await;
  assert_eq!(head(&checkout), head(&author), "the freed job starts on its remote's main");

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("a seat wait");

  assert_eq!(kept.files, None);

  // Sent back once it began, it waits for nothing, another job at work on the same file or not.
  stage_job(&scratch, 73, 43, json!({})).await;
  peers.set(43, json!({ "id": 43, "state": "leased", "title": "stage job", "roomId": 9 }));

  let begun =
    json!({ "files": [{ "repository": "web", "path": "src/a.rs" }], "saidAt": now_ms(), "begunAt": 1 });

  agency_server::queue::settings::set(db, "item_changes:43", &begun.to_string())
    .await
    .unwrap();
  assert!(
    !agency_jobs::same_files::stage_gate(&ground, a_stage_wait(71, 41, "implementation"))
      .await
      .unwrap()
  );

  carried.abort();
  let _ = carried.await;
}

// A stage waiting for another job's files is asked about by no seat, and keeps none for the agent it names.
#[tokio::test]
async fn a_stage_waiting_for_files_takes_no_seat_s_question() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());
  let mut wait = a_stage_wait(71, 41, "implementation");

  wait.files = Some(vec![agency_jobs::same_files::SharedFile {
    item: 42,
    repository: "web".to_owned(),
    path: "src/a.rs".to_owned(),
  }]);
  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({ "implementation": { "agent": "coder-a" } })).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.iter().map(|one| &one["itemId"]).collect::<Vec<_>>(), [&json!(30)], "{asked:?}");
}
