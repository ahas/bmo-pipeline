//! What the take could not do, and who is told.

use super::*;

// The queue's label merge is asked of the route that merges, in the job service's own type for it. A merge sent to
// `PATCH /items/{itemId}` would be answered 400 where it names a null and would take off every label the answer
// does not name (the role, the model, the account, who asked) where it does not; the list route merges, keeps
// what it is not told, and answers what it would not change under `refused` at 200 (bmo-job's docs/api.md,
// 「items」). The stand-in reads each body as the service does, out of the same types, so this fails the moment a
// merge is sent to the wrong road, a refusal is read as silence, or a body is built by hand and misread.
#[tokio::test]
async fn a_label_merge_is_asked_of_the_route_that_merges_and_reads_what_is_refused() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    70,
    json!({ "id": 70, "state": "open", "labels": { "role": "coder", "model": "m-1", "asked-by": "owner" } }),
  );

  service
    .merge_labels(&[70], &[("waiting-why", Some("waits for #9")), (take::WAITING_FOR_LABEL, Some("#9"))])
    .await
    .expect("the merge was taken");
  let kept = peers.labels(70);

  assert_eq!(kept["role"], "coder", "a merge leaves every label it does not name standing");
  assert_eq!(kept["asked-by"], "owner", "as the member route would not have");
  assert_eq!(kept[WAITING_WHY_LABEL], "waits for #9");

  let asked = peers.merged(70).expect("the merge's body");

  assert_eq!(asked["ids"], json!([70]), "asked of the list route");
  assert_eq!(
    serde_json::from_value::<ItemsRelabel>(asked.clone())
      .expect("the body is the service's own merge type")
      .labels,
    [
      ("waiting-why".to_owned(), Some("waits for #9".to_owned())),
      (take::WAITING_FOR_LABEL.to_owned(), Some("#9".to_owned()))
    ]
    .into_iter()
    .collect::<BTreeMap<_, _>>(),
    "and it is shaped as that type shapes it"
  );

  // A label taken off is the same road: the key given nothing comes off and the rest of the labels stay put.
  service
    .merge_labels(&[70], &[("waiting-why", None), (take::WAITING_FOR_LABEL, None)])
    .await
    .expect("the removals were merged");
  let kept = peers.labels(70);

  assert!(kept.get(WAITING_WHY_LABEL).is_none_or(Value::is_null), "its wait came off the item");
  assert_eq!(kept["model"], "m-1", "and the labels nobody named stand");

  // The answer's `refused` is read beside its status: an item the service would not change is a failure, not a
  // silence the queue then waits on for ever.
  let missed = service
    .merge_labels(&[71], &[("waiting-why", Some("waits"))])
    .await
    .expect_err("no such item");

  assert!(missed.contains("71") && missed.contains("not-found"), "{missed}");

  // A change of one item goes in the service's own type too: its labels are the whole set, so every label the
  // body does not name goes with them, which is what no part of a label may ever be written there for.
  service
    .change_item(
      70,
      &ItemChange {
        labels: Some([("waiting-why".to_owned(), "waits".to_owned())].into_iter().collect()),
        ..Default::default()
      },
    )
    .await
    .expect("the change was taken");
  let kept = peers.labels(70);

  assert_eq!(kept[WAITING_WHY_LABEL], "waits");
  assert!(
    kept.get("role").is_none_or(Value::is_null),
    "the label the change did not name went with the rest"
  );

  // And the merge's own body, sent to that member road, is no change the route reads: this is the answer that
  // stopped the take for forty minutes, held here by the same type the service reads the body as.
  let wrong = reqwest::Client::new()
    .patch(format!("{}/items/70", vars["BMO_JOB_URL"]))
    .json(&json!({ "labels": { WAITING_WHY_LABEL: Value::Null } }))
    .send()
    .await
    .expect("answered");

  assert_eq!(
    wrong.status(),
    StatusCode::BAD_REQUEST,
    "a null label is not a change the member route takes"
  );
}

// The supervisor of the account the items are for, whose private room its items' failures are told in.
async fn receiving(db: &DatabaseConnection) {
  supervisor(db, "sv", &[("owner_account", ACCOUNT.into())]).await;
}

// "A take that cannot work an item says so": each receiver is told of its own items alone, and a failed item the
// look no longer lists, as one already at work, is found on the job service and told where it belongs.
#[tokio::test]
async fn each_receiver_is_told_of_the_items_of_its_own_the_take_could_not_work() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::{TAKE_FAILED_OWED, TAKE_STOPPED_OWED};

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  receiving(db).await;
  peers.set(
    95,
    json!({ "id": 95, "state": "in_progress", "queueName": "project-3", "labels": { "account": "7" } }),
  );

  // A stopped look's notice and one kept under the one key of every item, beside which the items are told.
  let stopped = Standing {
    stalled: Some("the job service answers nothing".to_owned()),
    ..Standing::default()
  };
  let legacy = agency_server::watches::availability::owner_instruction(
    TAKE_FAILED_OWED,
    TAKE_FAILED_OWED,
    "items the queue could not work".to_owned(),
    "every item".to_owned(),
    &Orderer::default(),
  );

  queue_idle::tell_stopped_look(db, &vars, &stopped).await.expect("told");
  outbox::owe(db, &vars, Notice::instruction(legacy, Keep::Kept)).await.expect("owed");

  let mut read = standing(vec![item(96, GLOBAL_PLACE)], vec![]);

  read.failed = BTreeMap::from([(95, "first".to_owned()), (96, "second".to_owned())]);
  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &read).await.expect("told");

  assert_eq!(
    outbox::owed(db, TAKE_FAILED_OWED).await.expect("read").into_keys().collect::<Vec<_>>(),
    [":account-7", ":look", ":project-3"],
    "the one key of every item is let go and the stopped look's stands"
  );

  let said: Vec<[Value; 4]> = peers
    .told("queue-take-failed:")
    .iter()
    .filter(|body| body["kind"] != TAKE_STOPPED_OWED)
    .map(|body| {
      ["kind", "room", "agentName"]
        .map(|key| body[key].clone())
        .into_iter()
        .chain([body["said"]["order"].clone()])
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
    })
    .collect();
  let order = |item: i64, why: &str| {
    let listed = fill_marks(&QUEUE_IDLE.take_failed_item, &[("item", &item.to_string()), ("why", why)]);

    json!(fill_marks(&QUEUE_IDLE.take_failed_order, &[("items", &listed)]))
  };

  assert_eq!(
    said,
    [
      [json!("queue-take-failed:account-7"), json!(-700), json!("sv"), order(96, "second")],
      [json!("queue-take-failed:project-3"), json!(-300), json!("voice-3"), order(95, "first")],
    ]
  );
}

// One item the take cannot work holds nothing else up (docs/agent-control.md, 「A take that cannot work an item
// says so」): the look goes on with every other item, keeps the sentence of the failure under the item that
// failed, says it on that item's row, and tells the owner once — again only when the set of failures changed.
#[tokio::test]
async fn an_item_the_take_cannot_work_says_so_and_holds_nothing_else_up() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_FAILED_OWED as TAKE_FAILED;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  receiving(db).await;

  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  // Two waits, both come: #80 the service holds and #81 it does not, so its labels never come off.
  peers.set(
    80,
    json!({ "id": 80, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "labels": {} }),
  );
  peers.set(60, json!({ "id": 60, "state": "done" }));

  let waiting = |number: i64| Open {
    waiting_why: Some("waits".to_owned()),
    waiting_for: take::waits_of("#60"),
    changed_at: 10,
    ..item(number, GLOBAL_PLACE)
  };
  let read = standing(vec![waiting(80), waiting(81)], vec![]);

  take::pass(db, &vars, &front, &read, 30).await.expect("the take looked");

  assert!(
    peers.merged(80).is_some(),
    "the item the service holds had its wait taken off all the same"
  );
  let failed = take::failures(db).await.expect("the failures were read");
  let said = failed.get(&81).expect("the item it could not work is kept").clone();

  assert!(said.contains("not-found"), "{said}");
  assert!(!failed.contains_key(&80), "the item it worked is not kept as a failure");

  // The standing says it on the failed item's row, under a code of its own, before any other reason.
  let mut read = standing(vec![waiting(81)], vec![]);

  read.failed = BTreeMap::from([(81, said.clone())]);

  let why = queue_idle::why_waiting(&read, &read.open[0], &[]);

  assert_eq!(why.kind, take::CODE_FAILED, "the row says the queue could not work it");
  assert!(why.text.contains("not-found"), "{}", why.text);

  // The owner is told once, not again while the same failure stands, and again when the set of them changed.
  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &read).await.expect("told");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "one instruction for the stuck take");

  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &read)
    .await
    .expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same failure stands, so nothing new is told");

  let mut both = standing(vec![waiting(81), waiting(82)], vec![]);

  both.failed = BTreeMap::from([(81, said.clone()), (82, "its ask would not be put".to_owned())]);

  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &both)
    .await
    .expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 2, "the set of items changed, so it is told again");

  // A look that works the item lets the failure go, and the notice with it.
  peers.set(
    81,
    json!({ "id": 81, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "labels": {} }),
  );
  let read = standing(vec![waiting(80), waiting(81)], vec![]);

  take::pass(db, &vars, &front, &read, 40).await.expect("the take looked");

  assert!(take::failures(db).await.expect("read").is_empty(), "nothing stands failed now");

  let clear = standing(vec![], vec![]);

  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &clear)
    .await
    .expect("let go");
}

// A failure is let go only by the road that failed having been worked: a look with no seat free to ask with, and a
// look that never came to the item, leave it standing and tell nobody, so one stuck item is told once and not again
// every time a seat comes and goes (docs/agent-control.md, 「A take that cannot work an item says so」).
#[tokio::test]
async fn a_failure_stands_until_the_road_that_failed_it_is_worked() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_FAILED_OWED as TAKE_FAILED;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  receiving(db).await;

  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    90,
    json!({ "id": 90, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.refuse_ask_for(&[90]);

  let free = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take looked");

  let failed = take::failures(db).await.expect("the failures were read");

  assert!(
    failed.get(&90).is_some_and(|said| said.contains("would not be put")),
    "the item the ask would not be put for is kept: {failed:?}"
  );

  let mut told = free.clone();

  told.failed = failed.clone();
  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &told).await.expect("told");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the owner is told of the one item");

  // The seat carries a run now, so no seat asks at all: nothing of the failure was worked, and nothing is said.
  let mut busy = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  busy.carrying = ["coder-a".to_owned()].into_iter().collect();

  take::pass(db, &vars, &front, &busy, now_ms()).await.expect("the take looked again");

  assert_eq!(
    take::failures(db).await.expect("read"),
    failed,
    "a look with no seat to ask with mends nothing"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 1, "and puts no ask");

  let mut again = busy.clone();

  again.failed = failed.clone();
  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &again)
    .await
    .expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same failure standing tells nobody afresh");

  // The road is worked: the service takes the ask, and the failure goes with it, the notice beside it.
  peers.refuse_ask_for(&[]);

  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take asked");

  assert!(take::failures(db).await.expect("read").is_empty(), "the ask put lets the failure go");

  let clear = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  queue_idle::tell_take_failures(db, &vars, &accounts(&vars), &clear)
    .await
    .expect("let go");

  assert!(
    peers.saw("DELETE /instructions/"),
    "and the owner's instruction is withdrawn with the failure"
  );
  assert_eq!(peers.bearers("POST /questions"), vec![Some(SUPERVISORS_TOKEN.to_owned()); 2]);
}

// A look that cannot read the queue at all is told too (docs/agent-control.md, 「A take that cannot work an item
// says so」): the whole look's failure is told to the platform owner in an instruction of its own, only once it has
// stood stopped for `take_stall_seconds` (so one restart of the job service tells nobody), told
// again where its cause changed, and let go by the first look that runs. It is kept by the process that looked,
// since the store is often the thing such a look could not reach.
#[tokio::test]
async fn a_look_that_cannot_run_is_told_once_it_has_stood_and_let_go_when_it_runs() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_STOPPED_OWED as TAKE_FAILED;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());
  // A moment past the span a stopped look must stand before it is told, with a minute over it: the look that
  // stopped was noted a few milliseconds after this moment was read.
  let past_span = now_ms() + (QUEUE_IDLE.take_stall_seconds + 60).saturating_mul(1_000);

  // The service answers none of its reads, so the queue is never read and no look runs.
  peers.refuse_reads(true);
  minute_pass(db, &vars, &front).await.expect("the pass told what it could not read");

  let stalled = front.take_stall().held().expect("the stopped look is kept by the process");

  assert!(stalled.said().contains("500"), "{}", stalled.said());
  assert!(peers.told(TAKE_FAILED).is_empty(), "a stop this young tells nobody");

  // Once it has stood, the platform owner is told the sentence.
  let said = front.take_stall().told(past_span).expect("the stop has stood its span");
  let read = Standing {
    stalled: Some(said.clone()),
    ..Standing::default()
  };

  queue_idle::tell_stopped_look(db, &vars, &read).await.expect("told");
  let told = peers.told(TAKE_FAILED);

  assert_eq!(told.len(), 1, "one instruction for the take that cannot look");
  let order = told[0]["said"]["order"].as_str().unwrap_or_default().to_owned();

  assert_eq!(
    order,
    format!("the queue's take could not work: its look did not run: {}", stalled.said())
  );

  // The same cause standing tells nobody again; a changed one is told afresh.
  queue_idle::tell_stopped_look(db, &vars, &read).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same cause stands, so nothing new is told");

  let changed = Standing {
    stalled: Some("the store answered 08006: could not serialize access".to_owned()),
    ..read.clone()
  };

  queue_idle::tell_stopped_look(db, &vars, &changed).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 2, "the cause changed, so it is told again");

  // The service answers again: the look runs, the stop is let go and the instruction with it.
  peers.refuse_reads(false);
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert!(front.take_stall().held().is_none(), "a look ran, so nothing stands stopped");
  assert_eq!(
    counted(
      db,
      r#"SELECT COUNT(*) AS "count" FROM "notices"
         WHERE "key" = 'queue-take-failed:look' AND "route" <> 'withdrawal'"#
    )
    .await,
    0,
    "the standing instruction is let go with the stop"
  );
  assert_eq!(
    counted(
      db,
      r#"SELECT COUNT(*) AS "count" FROM "notices"
         WHERE "key" = 'queue-take-failed:look' AND "route" = 'withdrawal'"#
    )
    .await,
    1,
    "and its withdrawal is owed to the receiver, so the room is cleared of the sentence"
  );
}
