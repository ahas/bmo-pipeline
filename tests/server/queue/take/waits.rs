//! A `wait` answer: it leaves the item where it stands in the order, with its reason and what it waits for, and the
//! item is asked about again once that has come.

use super::*;

// ── the answer `wait` ───────────────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_wait_answer_writes_its_reason_and_what_it_waits_for() {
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

  let said = "its repository is mid-release\n#9,4000000000000";
  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some(said))
    .await
    .expect("the answer was read");

  let written = peers.merged(45).expect("the item's labels were merged");
  assert_eq!(
    written["ids"],
    json!([45]),
    "the merge goes to the list route, which is the only one that merges"
  );
  assert_eq!(written["labels"][WAITING_WHY_LABEL], "its repository is mid-release");
  assert_eq!(written["labels"][take::WAITING_FOR_LABEL], "#9,4000000000000");
  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!((settled.state.as_str(), settled.outcome.as_deref()), ("waiting", Some("waiting")));
  assert_eq!(settled.why.as_deref(), Some("its repository is mid-release"));

  // An answer that gives neither start nor wait is refused with the sentence that says so, and writes nothing.
  let neither = stand_an_ask(&scratch, 46, "coder-a", 906).await;
  peers.set(
    46,
    json!({ "id": 46, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  take::answered(db, &vars, &front, &service, neither.question, "later", None)
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, neither.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(settled.why.unwrap_or_default().contains("neither start nor wait"));
  assert!(peers.merged(46).is_none(), "a refused answer writes nothing on the item");

  // A `wait` with no reason at all is refused the same way.
  let bare = stand_an_ask(&scratch, 47, "coder-a", 907).await;
  peers.set(
    47,
    json!({ "id": 47, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  take::answered(db, &vars, &front, &service, bare.question, WAIT, Some("   "))
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, bare.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(settled.why.unwrap_or_default().contains("names why"));
}

// The whole road of a seat's own name: a seat with its job under review in a checkout of another name asks for
// the top item through the minute pass; the answer `wait` naming the seat itself is kept, not refused as already
// come, because for the seat's own ask the wait has come only when no job of the seat stands; from there the seat
// asks about nothing and the wait stands, and once the job ends the wait comes off the item and the seat asks
// again. The same answer naming a seat that holds no job is refused as it has always been (docs/agent-control.md,
// 「A seat a wait names itself asks for nothing」).
#[tokio::test]
async fn a_seat_answered_wait_with_its_own_name_asks_for_nothing_until_its_job_ends() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_on(db, home.path());
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  seat_row(&scratch, "coder-b", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  // The items the seat asks about belong to a repository with a free checkout of its own: the held seat asks
  // about work its next free checkout could run, not about work w1 could not take while its job is under review.
  repository(db, "w2", "/checkouts/w2", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w2", 1).await;
  // The seat's job stands under a parked review in checkout w1, so the seat is free to a launch: the seat and the
  // checkout answer to two different names, and the job's item is leased, so no open read ever hands it out.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "state", "started_at", "prompt", "notes_through", "review_parked")
         VALUES (7, 41, 9, 'harness', 10, 'w1', 'coder-a', 'run-7', 'reviewing', 0, 'work', 0, true)"#,
      vec![],
    )
    .await;
  peers.set(
    60,
    json!({ "id": 60, "state": "open", "queueName": "todo", "assigneeName": "w2", "position": 1,
            "labels": { "agent": "coder-a", "account": ACCOUNT.to_string() } }),
  );

  // The pass asks: a job under a parked review holds its seat back from taking, never from asking.
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "the seat put one question");
  let ask = take::open(db).await.expect("read").into_iter().next().expect("the standing ask");
  assert_eq!((ask.item, ask.agent.as_str()), (60, "coder-a"));

  // The answer naming the seat itself is kept. Before the seat's own job ends, the named thing has not come for
  // the ask that carries it, however free the seat looks to a launch.
  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some("until the seat frees\n@coder-a"))
    .await
    .expect("the answer was read");
  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");

  assert_eq!(
    (settled.state.as_str(), settled.outcome.as_deref()),
    ("waiting", Some("waiting")),
    "the seat's own name is no thing already come: {}",
    settled.why.unwrap_or_default()
  );
  assert_eq!(
    peers.labels(60)[take::WAITING_FOR_LABEL],
    "@coder-a",
    "the wait stands on the asked item"
  );

  // The looks that follow hold the seat off: it asks about nothing, and the wait stands untouched.
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert_eq!(
    peers.bodies("POST /questions").len(),
    1,
    "the seat an ask of its own was answered with its name asks for nothing"
  );
  assert_eq!(
    peers.labels(60)[take::WAITING_FOR_LABEL],
    "@coder-a",
    "the wait stands while the job stands"
  );

  // The job's end is what lets go: the wait comes off the item and the seat asks again.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "ended_at" = $1 WHERE "id" = 7"#,
      vec![now_ms().into()],
    )
    .await;
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert!(
    peers.labels(60).get(take::WAITING_FOR_LABEL).is_none_or(Value::is_null),
    "the wait came off with the job"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 2, "the seat asks again once its job has ended");

  // The same answer naming a seat that holds no job keeps today's reading: that seat is free the moment the
  // answer is given, so the wait is refused as already come. The seat's own second ask, just put, carries it.
  let again = take::open(db).await.expect("read").into_iter().next().expect("the next standing ask");
  assert_eq!((again.item, again.agent.as_str()), (60, "coder-a"));

  take::answered(
    db,
    &vars,
    &front,
    &service,
    again.question,
    WAIT,
    Some("until the other seat frees\n@coder-b"),
  )
  .await
  .expect("the answer was read");
  let settled = take::by_question(db, again.question).await.expect("read").expect("the ask");

  assert_eq!(settled.outcome.as_deref(), Some("refused"), "a free seat is a thing already come");
  assert!(settled.why.unwrap_or_default().contains("already come"));
}

// An answer naming a thing that has come already at the moment it is given, or a thing that is nowhere, is refused
// at once, so an answer never loops on a wait that cannot wait. What has come at that moment is the named item's
// own end, not a job of it that closed before the answer: an item sent back, stopped or relaunched stands open
// with a closed job behind it, and its work is still to come.
#[tokio::test]
async fn a_wait_naming_a_thing_already_come_or_nowhere_is_refused_with_the_sentence() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    50,
    json!({ "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(60, json!({ "id": 60, "state": "done", "queueName": GLOBAL_PLACE }));
  // An item of its own kind: open, with one job that ended long before this answer and none standing open.
  peers.set(67, json!({ "id": 67, "state": "open", "queueName": GLOBAL_PLACE }));
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES (9, 67, 7, 'harness', 9, 'w1-w2', 'stopped', 0, 5, 'work')"#,
      vec![],
    )
    .await;

  for (number, said, expects) in [
    (51_i64, "the release\n#60", "already come"),
    (52, "the release\n#999", "does not hold"),
    (53, "the release\n#999:deploy", "does not hold"),
  ] {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
    );
    let ask = stand_an_ask(&scratch, number, "coder-a", 950 + number).await;

    take::answered(db, &vars, &front, &service, ask.question, WAIT, Some(said))
      .await
      .expect("the answer was read");

    let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
    assert_eq!(settled.outcome.as_deref(), Some("refused"), "{said}");
    assert!(settled.why.unwrap_or_default().contains(expects), "{said}");
    assert!(peers.merged(number).is_none(), "{said} writes nothing on the item");
  }

  // The same answer naming that item is taken: its old stop is nobody's end, so its work has not come.
  peers.set(
    54,
    json!({ "id": 54, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 54, "coder-a", 1004).await;

  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some("the release\n#67"))
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("waiting"), "the wait was taken");
  let written = peers.merged(54).expect("the wait went on the item");

  assert_eq!(written["labels"][take::WAITING_FOR_LABEL], "#67");
  assert_eq!(written["labels"][WAITING_WHY_LABEL], "the release");
}

// A wait ends by itself: the thing it named having come, or being never going to come, its labels are taken off
// and the item keeps its place in the order to be asked about again. Until then no seat asks about it.
#[tokio::test]
async fn a_wait_ends_by_itself_when_what_it_named_has_come() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "place", "rest")
         VALUES ('stopped-a', 'coder', 'claude-code', 'claude-opus-5', 0, 'todo', 0)"#,
      vec![],
    )
    .await;
  // The repository a job's work is in is its checkout's, read off the store's checkouts.
  repository(db, "w1", "/checkouts/w1", &[]).await;
  supports(db, "w1", 1).await;
  // A job of the item's repository ended after the item last changed: what a wait naming nothing waits for.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES (1, 20, 7, 'harness', 1, 'w1-w2', 'ended', 0, 20, 'work')"#,
      vec![],
    )
    .await;

  // Two items named by a wait that has jobs of its own, so the way an item's end comes through its work is read
  // beside the older one: a job that ended before the wait was given is no end of work nobody had yet asked
  // anybody to wait for, and a job still open is no end at all however many earlier runs closed.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES
           (2, 65, 7, 'harness', 2, 'w1-w2', 'stopped', 0, 5, 'work'),
           (3, 65, 7, 'harness', 3, 'w1-w2', 'running', 12, NULL, 'work'),
           (4, 66, 7, 'harness', 4, 'w1-w2', 'stopped', 0, 5, 'work'),
           (5, 66, 7, 'harness', 5, 'w1-w2', 'ended', 12, 25, 'work')"#,
      vec![],
    )
    .await;
  peers.set(60, json!({ "id": 60, "state": "done" }));
  peers.set(
    61,
    json!({ "id": 61, "state": "merged", "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": null }] }),
  );
  peers.set(62, json!({ "id": 62, "state": "merged" }));
  peers.set(63, json!({ "id": 63, "state": "open" }));
  peers.set(
    67,
    json!({ "id": 67, "state": "open", "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": null }] }),
  );
  peers.set(65, json!({ "id": 65, "state": "open" }));
  peers.set(66, json!({ "id": 66, "state": "open" }));

  let waiting = |number: i64, parts: &str| Open {
    waiting_why: Some("waits".to_owned()),
    waiting_for: take::waits_of(parts),
    changed_at: 10,
    ..item(number, GLOBAL_PLACE)
  };
  let reads: Vec<(i64, &str, bool, &str)> = vec![
    (100, "#60", true, "the item it named came to its end"),
    (101, "#61:deploy", false, "merged, still waiting for its batch deployment"),
    (102, "#62:deploy", true, "merged and live"),
    (114, "#60:deploy", true, "done, its close live"),
    (115, "#67:deploy", false, "open again with its close still waiting for the batch"),
    (103, "#63", false, "the item it named still stands open"),
    (104, "#64", true, "the item it named is nowhere, so it can never come"),
    (105, "@stopped-a", true, "the seat it named is switched off"),
    (106, "@gone-a", true, "the seat it named is gone"),
    (107, "20", true, "the moment it named has passed"),
    (108, "9000", false, "the moment it named is still to come"),
    (109, "#60,#63", false, "all of what one answer named must come"),
    (
      112,
      "#65",
      false,
      "a job of the item named runs still, whatever of its own ended before the wait was given",
    ),
    (
      113,
      "#66",
      true,
      "the item named has no job open and its last one ended after the wait was given",
    ),
    (110, "", true, "a wait naming nothing ends when a job of its repository has ended"),
    (111, "#60,#64", true, "every thing it named has come"),
  ];

  for (number, parts, over, why) in reads {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
    );
    let read = standing(vec![waiting(number, parts)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());
    take::pass(db, &vars, &own, &read, 30).await.expect("the take looked");

    let cleared = peers.merged(number);

    assert_eq!(
      cleared.is_some_and(|body| body["labels"][WAITING_WHY_LABEL].is_null()
        && body["labels"][take::WAITING_FOR_LABEL].is_null()),
      over,
      "{why}"
    );
  }
}

// The standing says a seat whose engine serves all of its runs at once under the code a screen has fixed words for.
#[tokio::test]
async fn a_seat_whose_engine_is_full_gives_its_code_on_the_item_and_on_the_seat() {
  use agency_jobs::watches::queue_idle;

  let mut read = standing(vec![item(80, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  read.limited = ["coder-a".to_owned()].into_iter().collect();

  let idle: Vec<&RoleAgent> = vec![];
  let why = queue_idle::why_waiting(&read, &read.open[0], &idle);

  assert_eq!(why.kind, take::CODE_LIMIT, "the item waits on the server its model runs on");

  // And it is the seat's own reason beside it, so a screen can say the one sentence for both.
  let standing = queue_idle::reasons(&read);
  assert!(
    standing
      .iter()
      .any(|one| one.code == take::CODE_LIMIT && one.subject == "agent:coder-a"),
    "{standing:?}"
  );
}
