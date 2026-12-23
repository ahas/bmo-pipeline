//! What a job's orderer is told of the job (docs/agent-control.md, 「An item's change is told to its orderer」): a
//! job's wait as it begins, a job's end told to the orderer of a derived item up the chain, a failed job told in
//! the owner's private room as well where its orderer is another room, and a question past its due time or
//! settled on its recommendation told to the question's orderer.

use agency_jobs::job_end::delivered_with;
use agency_jobs::job_notices::{
  agent_refused, awaits_close, closed, failed, long_reviews, long_starts, long_waits, moved,
  owner_hears_failure, paused, question, question_due, question_settled, role_unknown, tell_waiting,
  unlaunchable, waiting,
};
use agency_server::peers::brain::NoBrain;
use agency_server::queue::orderer::Orderer;
use serde_json::{Value, json};

use crate::server::after_work::Held;
use crate::support::peers::{item, stand};
use crate::support::rows::supervisor;
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

fn member(item: i64, outcome: Option<&str>, room: Option<i64>) -> Value {
  json!({
    "id": 77,
    "itemId": item,
    "leaseId": 0,
    "workerName": "w1",
    "roomId": room,
    "state": "ended",
    "outcome": outcome,
    "report": "what the run left",
  })
}

fn waiter(item: i64, room: Option<i64>) -> Value {
  json!({ "id": 70 + item, "itemId": item, "workerName": "w1", "roomId": room, "state": "starting" })
}

#[tokio::test]
async fn a_job_s_wait_whose_item_the_job_service_does_not_answer_is_told_in_the_room_it_was_launched_for() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().failing.insert("/items/43".to_owned());
  tell_waiting(scratch.db(), &vars, &waiter(43, Some(-430)), "it waits for a slot of the worker role")
    .await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!((&told[0]["kind"], &told[0]["room"]), (&json!("job-waiting:43"), &json!(-430)));
}

#[tokio::test]
async fn a_job_s_wait_is_told_to_its_orderer_in_the_room_up_the_chain() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(40, item(40, "done", json!({ "scope": "-400" })));
    held.items.insert(41, item(41, "leased", json!({ "raisedBy": 40 })));
    held.items.insert(42, item(42, "leased", json!({})));
  }

  tell_waiting(scratch.db(), &vars, &waiter(41, None), "no provider of the order has quota").await;
  tell_waiting(scratch.db(), &vars, &waiter(42, None), "it waits for a slot of the worker role").await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (&json!("job-waiting:41"), &json!(["job-waiting:#41"]), &json!(-400), &json!("job"))
  );
  assert_eq!(told[0]["said"]["order"], "Job#41 waiting: no provider of the order has quota");
  assert_eq!(
    told[1]["room"],
    Value::Null,
    "an item naming no room and no parent: the owner's private room"
  );
}

#[tokio::test]
async fn a_job_s_end_on_a_derived_item_is_told_to_the_orderer_of_its_parent_s_parent() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(
      50,
      item(
        50,
        "done",
        json!({
          "scope": "-500",
          "requesterName": "agent-a",
          "labels": { "ordered-by": "supervisor-a" },
        }),
      ),
    );
    held.items.insert(51, item(51, "done", json!({ "labels": { "raised-by": "50" } })));
    held.items.insert(52, item(52, "leased", json!({ "raisedBy": 51 })));
  }

  delivered_with(scratch.db(), &vars, &NoBrain, &member(52, None, None)).await;

  let held = peers.lock().unwrap();
  let told = held.instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["room"], &told[0]["agentName"]),
    (&json!("job-ended:52"), &json!(-500), &json!("supervisor-a"))
  );
}

#[tokio::test]
async fn a_failed_job_in_another_room_is_told_in_the_owner_s_room_as_well_and_not_twice_in_his_own() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(60, item(60, "leased", json!({ "scope": "-600" })));
  peers.lock().unwrap().items.insert(61, item(61, "leased", json!({})));

  delivered_with(scratch.db(), &vars, &NoBrain, &member(60, Some("failed"), None)).await;
  delivered_with(scratch.db(), &vars, &NoBrain, &member(61, Some("blocked"), None)).await;

  let held = peers.lock().unwrap();
  let told: Vec<(Value, Value)> = held
    .instructed()
    .iter()
    .map(|body| (body["kind"].clone(), body["room"].clone()))
    .collect();

  assert_eq!(
    told,
    [
      (json!("job-ended:60"), json!(-600)),
      (json!("job-failed:60"), Value::Null),
      (json!("job-ended:61"), Value::Null),
    ],
    "each end told to its orderer, a failure in another room told in the owner's private room once"
  );
}

#[tokio::test]
async fn what_is_raised_about_a_job_goes_to_the_account_of_the_supervisor_that_ordered_it() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  supervisor(scratch.db(), "other", &[("owner_account", 8i64.into())]).await;
  {
    let mut held = peers.lock().unwrap();

    held.private_rooms.insert(8, -800);
    held
      .items
      .insert(63, item(63, "leased", json!({ "scope": "-600", "labels": { "ordered-by": "other" } })));
  }

  delivered_with(scratch.db(), &vars, &NoBrain, &member(63, Some("failed"), None)).await;

  let told = peers.lock().unwrap().instructed();
  let raised = told.iter().find(|body| body["kind"] == "job-failed:63").expect("raised");

  assert_eq!((&raised["room"], &raised["agentName"]), (&json!(-800), &json!("other")));
}

#[test]
fn a_failure_is_the_owner_s_only_for_failed_or_blocked_in_another_room() {
  let room = Orderer {
    room: Some(-1),
    requester: None,
    ordered_by: None,
    scope_room: false,
  };

  assert!(owner_hears_failure(&member(1, Some("failed"), None), &room));
  assert!(owner_hears_failure(&member(1, Some("blocked"), None), &room));
  assert!(!owner_hears_failure(&member(1, Some("stopped"), None), &room));
  assert!(!owner_hears_failure(&member(1, None, None), &room));
  assert!(!owner_hears_failure(&member(1, Some("failed"), None), &Orderer::default()));
  assert!(!owner_hears_failure(
    &member(1, Some("failed"), None),
    &Orderer {
      scope_room: true,
      ..room
    }
  ));
}

#[test]
fn a_failed_job_is_an_instruction_in_the_owner_s_private_room_naming_the_item_and_its_outcome() {
  let told = failed(&member(1, Some("failed"), None), &Orderer::default());

  assert_eq!(
    (&told["kind"], &told["events"], &told["room"], &told["sort"]),
    (&json!("job-failed:1"), &json!(["job-failed:#1"]), &Value::Null, &json!("job"))
  );
  assert_eq!(told["said"]["order"], "Job#1 failed: failed");
}

// Each order is one line of data, as the policy's line for its kind says it (docs/agent-control.md, 「Every queue
// notice is one line」).
#[test]
fn every_queue_order_is_one_line() {
  let orderer = Orderer {
    room: Some(-1),
    requester: None,
    ordered_by: None,
    scope_room: false,
  };
  let item = json!({ "id": 12, "title": "Fix it", "state": "held" });

  let notices = [
    paused(12, "todo", &orderer),
    unlaunchable(12, "w9", &orderer),
    agent_refused(12, "nobody-07", "no agent the agency registers", &orderer),
    role_unknown(12, "nobody", &["coder".to_owned(), "worker".to_owned()], &orderer),
    moved(&item, 34, "w1", &orderer),
    closed(&item, "member", &orderer),
    question(
      &json!({ "id": 55, "itemId": 12, "text": "Which one?", "choices": ["a", "b"] }),
      &orderer,
    ),
    waiting(12, "no quota", &orderer),
    awaits_close(12, 64, &orderer),
  ];

  for notice in notices {
    let line = notice["said"]["order"].as_str().expect("an order");

    assert!(!line.contains('\n'), "{line}");
    assert_no_instruction(line);
  }
}

#[test]
fn a_question_past_its_due_time_is_a_line_in_its_orderer_s_room_naming_the_question_and_its_item() {
  let orderer = Orderer {
    room: Some(-3),
    requester: None,
    ordered_by: None,
    scope_room: false,
  };
  let told = question_due(
    &json!({
      "id": 9, "itemId": 3, "text": "which one?", "choices": ["a", "b"], "askerName": "harness", "dueAt": 5,
    }),
    &orderer,
  );
  let order = told["said"]["order"].as_str().unwrap();

  assert_eq!(
    (&told["kind"], &told["events"], &told["room"], &told["sort"]),
    (&json!("job-question-due:9"), &json!(["job-question-due:#9"]), &json!(-3), &json!("job"))
  );

  assert_eq!(order, "#9 on Job#3 still open past its due time");
  assert_eq!(told["publisher"], "question", "a question's tag is its own, not the job's");

  let held = question_due(&json!({ "id": 9, "itemId": 3, "addressee": "supervisor" }), &orderer);

  assert_eq!(held["said"]["order"], "#9 wait passed; at the next one its recommendation settles it");
  assert_eq!(held["publisher"], "question");
}

#[test]
fn a_question_settled_on_its_recommendation_is_an_instruction_naming_the_answer_and_why() {
  let orderer = Orderer {
    room: Some(-4),
    requester: None,
    ordered_by: None,
    scope_room: false,
  };
  let reply = json!({ "questionId": 40, "choice": "b", "text": "b", "why": "b keeps the contract" });
  let told = question_settled(&reply, &orderer);
  let order = told["said"]["order"].as_str().unwrap();

  assert_eq!(
    (&told["kind"], &told["events"], &told["room"], &told["sort"]),
    (
      &json!("job-question-settled:40"),
      &json!(["job-question-settled:#40"]),
      &json!(-4),
      &json!("job")
    )
  );

  assert_eq!(order, "#40 settled by recommendation: b");
  assert_eq!(told["publisher"], "question");

  // A free answer is told by its text.
  let free =
    json!({ "questionId": 41, "choice": null, "text": "write it fresh", "why": "nothing to keep" });
  let told = question_settled(&free, &Orderer::default());

  assert_eq!(told["said"]["order"], "#41 settled by recommendation: write it fresh");
  assert_eq!(told["room"], Value::Null);
}

async fn standing_job(
  scratch: &Scratch,
  id: i64,
  item: i64,
  state: &str,
  started_ago_ms: i64,
  held: Option<&str>,
) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "session_id", "room_id", "state", "started_at", "prompt", "held_for")
         VALUES ($1, $2, 9, 'harness', 10, 'w1', 'coder-01', $3, $3, -500, $4, $5, 'work', $6)"#,
      vec![
        id.into(),
        item.into(),
        format!("job-{id}").into(),
        state.into(),
        (agency_server::now_ms() - started_ago_ms).into(),
        held.map(str::to_owned).into(),
      ],
    )
    .await;
}

#[tokio::test]
async fn a_job_standing_starting_past_its_span_is_told_once_with_what_it_waits_for() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let span = i64::try_from(policy::job_notices::JOB_NOTICES.starting_seconds * 1000).unwrap();

  {
    let mut held = peers.lock().unwrap();

    for id in [51, 52, 53, 54] {
      held.items.insert(id, item(id, "leased", json!({ "scope": "-500" })));
    }
  }

  standing_job(
    &scratch,
    951,
    51,
    "starting",
    span + 120_000,
    Some("it waits for a slot of the coder role"),
  )
  .await;
  standing_job(&scratch, 952, 52, "starting", span + 60_000, None).await;
  // One inside its span, and one running past it, are told nothing.
  standing_job(&scratch, 953, 53, "starting", span - 60_000, None).await;
  standing_job(&scratch, 954, 54, "running", span + 60_000, None).await;

  assert_eq!(long_starts(scratch.db(), &vars).await.unwrap(), 2);

  let told = peers.lock().unwrap().instructed();
  let kinds: Vec<&Value> = told.iter().map(|one| &one["kind"]).collect();

  assert_eq!(kinds, [&json!("job-starting-long:51"), &json!("job-starting-long:52")], "{told:?}");

  assert_eq!(told[0]["said"]["order"], "Job#51 starting 17m: it waits for a slot of the coder role");
  assert_eq!(told[1]["said"]["order"], "Job#52 starting 16m: it names nothing it waits for");

  // Each job is told once.
  assert_eq!(long_starts(scratch.db(), &vars).await.unwrap(), 0);
}

#[tokio::test]
async fn a_queue_notice_is_spoken_by_the_supervisor_that_ordered_the_item_its_room_was_found_on() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  {
    let mut held = peers.lock().unwrap();

    // 60 was filed under a supervisor that ordered it; 61 carries no such label, so its room speaks for it.
    held.items.insert(
      60,
      item(
        60,
        "leased",
        json!({
          "scope": "-600",
          "requesterName": "member",
          "labels": { "ordered-by": "supervisor-a" },
        }),
      ),
    );
    held
      .items
      .insert(61, item(61, "leased", json!({ "scope": "-601", "requesterName": "member" })));
  }

  tell_waiting(scratch.db(), &vars, &waiter(60, None), "it waits for a slot of the worker role").await;
  tell_waiting(scratch.db(), &vars, &waiter(61, None), "it waits for a slot of the worker role").await;

  let told = peers.lock().unwrap().instructed();
  let spoken: Vec<(Value, Value)> =
    told.iter().map(|one| (one["room"].clone(), one["agentName"].clone())).collect();

  assert_eq!(
    spoken,
    [(json!(-600), json!("supervisor-a")), (json!(-601), Value::Null)],
    "the supervisor that ordered the item speaks its notice, and an item naming none the room's own voice"
  );
}

const MINUTE: i64 = 60_000;

// A job standing under review with no send running: its row says where its review stands.
async fn reviewing(
  scratch: &Scratch,
  id: i64,
  item: i64,
  since: i64,
  check: Option<&str>,
  waits: Option<&str>,
) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_check", "review_waits", "review_since")
         VALUES ($1, $2, $3, 'runner', 1, 'w1', 'reviewing', 1000, 'the work', $4, $5, $6)"#,
      vec![
        id.into(),
        item.into(),
        id.into(),
        check.map(str::to_owned).into(),
        waits.map(str::to_owned).into(),
        since.into(),
      ],
    )
    .await;
}

#[tokio::test]
async fn a_review_standing_with_no_send_is_told_again_then_raised_to_the_owner() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  supervisor(scratch.db(), "other", &[("owner_account", 8i64.into())]).await;
  peers.lock().unwrap().private_rooms.insert(8, -800);
  peers
    .lock()
    .unwrap()
    .items
    .insert(70, item(70, "leased", json!({ "scope": "-700", "labels": { "ordered-by": "other" } })));
  reviewing(
    &scratch,
    70,
    70,
    agency_server::now_ms() - 20 * MINUTE,
    Some("the goal's language"),
    None,
  )
  .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 1);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!((&told[0]["kind"], &told[0]["room"]), (&json!("job-review-waiting:70"), &json!(-700)));
  assert_eq!(
    told[0]["said"]["order"],
    "Job#70 review of job 70 waits 20m with no send running: its orderer's check is owed"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 70 AND "review_told_at" IS NOT NULL
             AND "review_wait_raised_at" IS NULL"#,
        vec![]
      )
      .await,
    1,
    "the time it was told is kept, and nothing was raised yet"
  );

  // Past the raise span, told once to the owner's room as well; the retell is not due again, so only that one goes.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_since" = $1 WHERE "id" = 70"#,
      vec![(agency_server::now_ms() - 40 * MINUTE).into()],
    )
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 1);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "{told:?}");
  assert_eq!(told[1]["kind"], "job-review-waiting-long:70");
  assert_eq!(
    told[1]["said"]["order"],
    "Job#70 review of job 70 still waits 40m: its orderer's check is owed"
  );
  assert_eq!(
    (&told[1]["room"], &told[1]["agentName"]),
    (&json!(-800), &json!("other")),
    "the private room of the ordering supervisor's account"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 70 AND "review_wait_raised_at" IS NOT NULL"#,
        vec![]
      )
      .await,
    1
  );

  // A room bound to the item's scope is told alone: nothing of its wait is raised to the owner.
  peers
    .lock()
    .unwrap()
    .items
    .insert(73, item(73, "leased", json!({ "scope": "project:p", "roomId": -940 })));
  reviewing(
    &scratch,
    73,
    73,
    agency_server::now_ms() - 40 * MINUTE,
    Some("the goal's language"),
    None,
  )
  .await;
  long_reviews(scratch.db(), &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 3, "{told:?}");
  assert_eq!((&told[2]["kind"], &told[2]["room"]), (&json!("job-review-waiting:73"), &json!(-940)));
  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0, "and it is not looked at again");
}

#[tokio::test]
async fn a_review_wait_begins_only_with_no_send_and_clears_when_one_goes_out() {
  let scratch = Scratch::new().await;
  let (_peers, vars) = stand().await;

  reviewing(&scratch, 71, 71, 0, None, None).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_check" = 'the goal''s language', "review_step" = 'work' WHERE "id" = 71"#,
      vec![],
    )
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0);
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 71 AND "review_since" IS NULL"#, vec![])
      .await,
    1,
    "a send running is no wait"
  );

  // No send, but the owner's question waits and the review is parked: still no wait of this clock.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = NULL, "review_parked" = true, "review_question" = 9 WHERE "id" = 71"#,
      vec![],
    )
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0);
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 71 AND "review_since" IS NOT NULL
             AND "review_told_at" IS NULL AND "review_wait_raised_at" IS NULL"#,
        vec![]
      )
      .await,
    1,
    "the owner's question is a wait whose moment is kept, but a wait this clock tells nobody of"
  );

  // The review owes its close send: the clock begins, and nothing is told before its first span passes.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parked" = false, "review_question" = NULL, "review_check" = NULL,
           "review_waits" = 'close' WHERE "id" = 71"#,
      vec![],
    )
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0);
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 71 AND "review_since" IS NOT NULL"#, vec![])
      .await,
    1,
    "the wait's moment is marked when it is first seen"
  );

  // A send goes out: the clock goes with it.
  scratch
    .run(r#"UPDATE "jobs" SET "review_step" = 'close' WHERE "id" = 71"#, vec![])
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0);
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 71
             AND "review_since" IS NULL AND "review_told_at" IS NULL AND "review_wait_raised_at" IS NULL"#,
        vec![]
      )
      .await,
    1,
    "a send going out ends the wait and its clocks"
  );
}

#[tokio::test]
async fn a_review_waiting_past_its_park_span_gives_its_checkout_up_and_tells_its_orderer() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(72, item(72, "leased", json!({ "scope": "-720" })));
  reviewing(
    &scratch,
    72,
    72,
    agency_server::now_ms() - 70 * MINUTE,
    Some("the goal's language"),
    None,
  )
  .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (1, 72, 'runner', 'w1', 'running', 1000, 1000)"#,
      vec![],
    )
    .await;

  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 1);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["room"]),
    (&json!("job-review-held:72"), &json!(-720)),
    "the park's one notice goes to the orderer, not the retell or the raise as well"
  );
  assert_eq!(
    told[0]["said"]["order"],
    "Job#72 review of job 72 waited 70m: its orderer's check is owed; checkout and seat given up"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 72 AND "review_parked" AND "state" = 'reviewing'"#,
        vec![]
      )
      .await,
    1,
    "the review is parked so it holds no seat"
  );
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "assignments" WHERE "id" = 1 AND "state" = 'released'"#, vec![])
      .await,
    1,
    "the checkout is given up"
  );

  // Parked, the review is no wait of this clock's telling: the next pass tells nothing more and clears its clocks,
  // while the moment it began waiting stays for the screen that counts from it.
  assert_eq!(long_reviews(scratch.db(), &vars).await.unwrap(), 0);
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 72
             AND "review_since" IS NOT NULL AND "review_told_at" IS NULL AND "review_wait_raised_at" IS NULL"#,
        vec![]
      )
      .await,
    1
  );
}

#[tokio::test]
async fn a_job_s_end_and_its_failure_carry_what_the_orderer_keeps_about_the_item() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let brain = Held::holding(&[(62, 11, "Tell the owner")]);
  let kept = json!({ "scope": "-600", "labels": { "ordered-by": "keeper" } });

  peers.lock().unwrap().items.insert(62, item(62, "leased", kept));

  delivered_with(scratch.db(), &vars, &brain, &member(62, Some("failed"), None)).await;

  let told = peers.lock().unwrap().instructed();
  let kinds: Vec<&Value> = told.iter().map(|body| &body["kind"]).collect();

  assert_eq!(kinds, [&json!("job-ended:62"), &json!("job-failed:62")], "{told:?}");

  for body in &told {
    let said = body["said"]["order"].as_str().unwrap();

    assert!(said.contains("memory 11: Tell the owner"), "{said}");
  }
}

// A job of the item waiting on a seat since `since_ago_ms` ago, its wait told at `told_ago_ms` ago where it was.
async fn waiting_since(scratch: &Scratch, id: i64, since_ago_ms: i64, told_ago_ms: Option<i64>) {
  let present = scratch.count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1"#, vec![id.into()]).await;

  if present == 0 {
    standing_job(scratch, id, id, "running", since_ago_ms, Some("it waits for a slot of the coder role"))
      .await;
  }

  scratch
    .run(
      r#"UPDATE "jobs" SET "wait_since" = $1, "wait_told_at" = $2 WHERE "id" = $3"#,
      vec![
        (agency_server::now_ms() - since_ago_ms).into(),
        told_ago_ms.map(|ago| agency_server::now_ms() - ago).into(),
        id.into(),
      ],
    )
    .await;
}

fn waiting_kinds(peers: &crate::support::peers::Peers) -> Vec<String> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .map(|told| told["kind"].as_str().unwrap_or_default().to_owned())
    .collect()
}

#[tokio::test]
async fn a_long_wait_is_told_first_at_fifteen_minutes_and_again_at_thirty_sixty_and_a_hundred_twenty() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(91, item(91, "leased", json!({ "scope": "-910" })));
  waiting_since(&scratch, 91, MINUTE, None).await;

  assert_eq!(long_waits(scratch.db(), &vars).await.unwrap(), 0, "a wait just begun tells nothing");

  // (minutes waited, minutes since it was told, whether it is due): each gap is as long as the wait had lasted
  // when it was last told, and a wait told at 120 minutes is next due at 240.
  for (since, told, due) in
    [(16, None, true), (31, Some(16), true), (31, Some(1), false), (61, Some(31), true)]
  {
    waiting_since(&scratch, 91, since * MINUTE, told.map(|told| told * MINUTE)).await;
    scratch.run(r#"UPDATE "jobs" SET "wait_raised_at" = 1 WHERE "id" = 91"#, vec![]).await;

    let before = waiting_kinds(&peers).len();

    long_waits(scratch.db(), &vars).await.unwrap();

    assert_eq!(
      waiting_kinds(&peers).len() - before,
      usize::from(due),
      "{since}m waiting, told {told:?}m ago"
    );
  }

  waiting_since(&scratch, 91, 200 * MINUTE, Some(80 * MINUTE)).await;
  scratch.run(r#"UPDATE "jobs" SET "wait_raised_at" = 1 WHERE "id" = 91"#, vec![]).await;

  let before = waiting_kinds(&peers).len();

  long_waits(scratch.db(), &vars).await.unwrap();

  assert_eq!(waiting_kinds(&peers).len(), before, "told at 120m, the next is due at 240m");
}

#[tokio::test]
async fn a_wait_past_the_raise_span_is_told_to_the_owner_unless_its_room_is_the_owner_s_or_the_scope_s() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  supervisor(scratch.db(), "supervisor-a", &[("owner_account", 5i64.into())]).await;
  {
    let mut held = peers.lock().unwrap();

    held.private_rooms.insert(5, -920);
    held.items.insert(
      92,
      item(92, "leased", json!({ "scope": "-920", "labels": { "ordered-by": "supervisor-a" } })),
    );
    held.items.insert(
      93,
      item(93, "leased", json!({ "scope": "-930", "labels": { "ordered-by": "supervisor-a" } })),
    );
    held.items.insert(
      94,
      item(
        94,
        "leased",
        json!({ "scope": "project:p", "roomId": -940, "labels": { "ordered-by": "supervisor-a" } }),
      ),
    );
  }
  waiting_since(&scratch, 92, 70 * MINUTE, Some(MINUTE)).await;
  waiting_since(&scratch, 93, 70 * MINUTE, Some(MINUTE)).await;
  waiting_since(&scratch, 94, 70 * MINUTE, Some(MINUTE)).await;

  assert_eq!(long_waits(scratch.db(), &vars).await.unwrap(), 1);
  assert_eq!(
    waiting_kinds(&peers),
    ["job-waiting-long:93"],
    "neither the owner's own room nor a room bound to the item's scope is raised to the owner"
  );

  let raised = peers.lock().unwrap().instructed().remove(0);

  assert_eq!(
    (&raised["room"], &raised["agentName"]),
    (&json!(-920), &json!("supervisor-a")),
    "raised to the private room of the account owning the ordering supervisor, in its voice"
  );
  assert_eq!(
    long_waits(scratch.db(), &vars).await.unwrap(),
    0,
    "and those skipped are not looked at again"
  );
}
