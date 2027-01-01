//! Where items stand, answered for a screen (docs/api.md, 「item states」): the items a call names, each once and in
//! the order it named them, refused where it names nothing it can answer, and one read joining the job service's
//! items, agency's own job of each and the plan's mark into the rows a screen shows.

use agency_jobs::control::item_states::named;
use agency_jobs::item_states;
use agency_jobs::job_waits;
use agency_jobs::queue::stage_waits::{self, StageWait};
use agency_jobs::same_files::SharedFile;
use agency_server::queue::reasons::{self, Reason};
use serde_json::{Value, json};
use server_base::now_ms;

use crate::server::watches::goal_waits::{goal, under};
use crate::support::rows::{repository, seats};
use crate::support::{grounds, peers, scratch::Scratch};

/// The `ids` each read of items the stand-in heard, in the order they were asked for.
fn asked_of(peers: &peers::Peers) -> Vec<Vec<i64>> {
  peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|heard| heard.path == "/items")
    .map(|heard| {
      heard
        .query
        .replace("%2C", ",")
        .split('&')
        .find_map(|part| part.strip_prefix("ids="))
        .unwrap_or_default()
        .split(',')
        .filter_map(|id| id.parse().ok())
        .collect()
    })
    .collect()
}

/// The stand-in's item, with a record of closes standing at the phases named.
fn held_item(id: i64, state: &str, closes: &[(&str, &str)]) -> Value {
  let record: Vec<Value> = closes
    .iter()
    .map(|(name, phase)| json!({ "repository": name, "phase": phase, "commit": format!("{id}-{name}") }))
    .collect();

  peers::item(
    id,
    state,
    json!({ "closeRecord": record, "assigneeName": "bmo-agency", "changedAt": now_ms() }),
  )
}

/// What the job's own read answers as `jobWaiting`.
async fn job_s_own_wait(scratch: &Scratch, job: i64) -> Value {
  let marks = job_waits::marks(scratch.db(), &[job]).await.unwrap();

  job_waits::read(&marks[&job]).expect("the job waits").carried()
}

/// The job of an item under way, running a plan of `stages` and standing at `stage`.
async fn going(scratch: &Scratch, job: i64, item: i64, stages: &[&str], stage: i64) {
  let now = now_ms();

  repository(scratch.db(), "bmo-agency", "/checkouts/bmo-agency", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'bmo-agency', 'running', $3, $3)"#,
      vec![job.into(), item.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage")
         VALUES ($1, $2, 0, 'harness', $1, 'bmo-agency', 'running', $3, 'work', $4, $5)"#,
      vec![
        job.into(),
        item.into(),
        now.into(),
        serde_json::to_string(stages).unwrap().into(),
        stage.into(),
      ],
    )
    .await;
}

#[test]
fn every_item_named_is_answered_once_in_the_order_named() {
  assert_eq!(named(Some("3,1,3")).unwrap(), vec![3, 1]);
  assert_eq!(named(Some(" 8 , 9 ")).unwrap(), vec![8, 9]);
}

#[test]
fn a_call_naming_nothing_to_answer_is_refused_with_what_it_lacks() {
  for unsaid in [None, Some(""), Some(" , ")] {
    let refused = named(unsaid).unwrap_err();

    assert_eq!(
      (refused.status.as_u16(), refused.code()),
      (400, "item-ids-unsaid".to_owned()),
      "a call naming no item is refused: {unsaid:?}"
    );
  }

  for not_a_number in ["nine", "7,none", "0", "-3"] {
    let refused = named(Some(not_a_number)).unwrap_err();

    assert_eq!(
      (refused.status.as_u16(), refused.code()),
      (400, "item-ids-not-numbers".to_owned()),
      "a name that is no item's number is refused: {not_a_number}"
    );
  }

  let most: Vec<String> = (1..=501).map(|id| id.to_string()).collect();
  let refused = named(Some(&most.join(","))).unwrap_err();

  assert_eq!((refused.status.as_u16(), refused.code()), (400, "too-many-items".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn one_read_joins_the_item_and_its_job() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  // One item in the queue with nothing of it going, one whose close merged a commit that waits for its
  // deployment, one whose job has come to the stage of its plan that works on the live system, and one ended.
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(1, held_item(1, "open", &[]));
    held.items.insert(2, held_item(2, "leased", &[("bmo-agency", "waiting-batch")]));
    held.items.insert(3, held_item(3, "leased", &[]));
    held.items.insert(4, held_item(4, "done", &[]));
  }

  going(&scratch, 90, 3, &["Investigate", "Implement", "Verify"], 2).await;

  let answer = item_states::read(&ground, &[3, 2, 1, 4, 77]).await;
  let rows = answer["items"].as_array().expect("every item named is answered");

  assert_eq!(rows.len(), 5, "an item the job service does not answer is answered too");
  assert!(answer["readAt"].as_i64().is_some(), "the read says the moment it was made");

  let codes: Vec<&str> = rows.iter().map(|row| row["state"].as_str().unwrap()).collect();

  assert_eq!(codes, ["working", "awaiting-deploy", "waiting", "done", "unread"]);
  assert_eq!(rows[0]["item"], Value::from(3));
  assert_eq!(
    (rows[0]["job"].as_i64(), rows[0]["stage"].as_i64(), rows[0]["stages"].as_i64()),
    (Some(90), Some(2), Some(3)),
    "the row names the job under way and where its plan stands"
  );
  assert_eq!(
    (rows[1]["repository"].as_str(), rows[1]["commit"].as_str()),
    (Some("bmo-agency"), Some("2-bmo-agency")),
    "the waiting commit is named, so the row can say what it waits for"
  );
  assert_eq!(rows[2]["waitingCommits"].as_array().unwrap().len(), 0);
  assert_eq!(rows[4]["state"], "unread");
}

// A close record written before the repository took its `bmo-` name is answered under the declared name its
// checkout gives, so a console chip names one repository however its entry was written (docs/api.md,
// 「item states」).
#[tokio::test(flavor = "multi_thread")]
async fn an_old_close_record_is_answered_under_the_declared_name() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  repository(scratch.db(), "bmo-agency", "/checkouts/bmo-agency", &[]).await;
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(2, held_item(2, "leased", &[("agency", "waiting-batch")]));
  }

  let answer = item_states::read(&ground, &[2]).await;
  let rows = answer["items"].as_array().expect("the item is answered");

  assert_eq!(rows[0]["state"], "awaiting-deploy", "no run of the checkout carries the commit");
  assert_eq!(
    rows[0]["repository"], "bmo-agency",
    "the entry written under the old name is answered as the checkout names the repository"
  );
  assert_eq!(
    rows[0]["waitingCommits"],
    json!([{ "repository": "bmo-agency", "commit": "2-agency" }]),
    "the waiting commit is named under the declared name too"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_carried_by_another_is_answered_once_its_carrier_has_ended() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  {
    let mut held = peers.lock().unwrap();
    let mut carried = held_item(10, "merged", &[]);

    carried["mergedInto"] = 11.into();
    held.items.insert(10, carried);
    held.items.insert(11, held_item(11, "leased", &[]));
  }

  let going = item_states::read(&ground, &[10]).await;

  assert_eq!(going["items"][0]["state"], "merged", "its work goes on in the item that carries it");

  // The carrier ending is what ends the carried item's work, and the carrier was not asked for: the read reaches
  // it itself.
  peers.lock().unwrap().items.get_mut(&11).unwrap()["state"] = "done".into();

  let ended = item_states::read(&ground, &[10]).await;

  assert_eq!(ended["items"][0]["state"], "done");
}

// What an item was set to wait on is answered part by part, so a screen says what the wait names without reading
// the label itself: each part's form, the value of that form, its own words and whether it has come.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_item_says_each_thing_it_waits_for_and_whether_it_has_come() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let now = now_ms();
  let (past, later) = (now - 60_000, now + 600_000);

  seats(scratch.db(), "coder", &[("road-a", "model-a")]).await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(
      1,
      peers::item(
        1,
        "open",
        json!({ "changedAt": now, "labels": {
          "waiting-for": format!("#2, #3:deploy, @coder-01, seven-ish, {past}, {later}"),
          "waiting-why": "the change before this one goes live",
        } }),
      ),
    );
    held
      .items
      .insert(4, peers::item(4, "open", json!({ "labels": { "waiting-for": "#2" } })));
    // The one item has ended; the one whose going live is waited for merged and still waits for its deployment.
    held.items.insert(2, held_item(2, "done", &[]));
    held.items.insert(3, held_item(3, "merged", &[("bmo-agency", "waiting-batch")]));
  }

  let answer = item_states::read(&ground, &[1, 4]).await;

  assert_eq!(
    answer["items"][0]["wait"]["parts"],
    json!([
      { "kind": "item-end", "item": 2, "raw": "#2", "come": true },
      { "kind": "item-deploy", "item": 3, "raw": "#3:deploy", "come": false },
      { "kind": "seat", "seat": "coder-01", "raw": "@coder-01", "come": true },
      { "kind": "unknown", "raw": "seven-ish", "come": Value::Null },
      { "kind": "moment", "at": past, "raw": past.to_string(), "come": true },
      { "kind": "moment", "at": later, "raw": later.to_string(), "come": false },
    ]),
    "every part stands in the order the label wrote it, with its form, its value, its own words and whether came"
  );
  assert_eq!(
    (
      answer["items"][0]["wait"]["named"].as_str(),
      answer["items"][0]["wait"]["reason"].as_str(),
    ),
    (
      Some(format!("#2, #3:deploy, @coder-01, seven-ish, {past}, {later}").as_str()),
      Some("the change before this one goes live")
    ),
    "the orderer's own words are carried unchanged, beside the parts read of them"
  );
  assert_eq!(
    answer["items"][1]["wait"]["parts"],
    json!([{ "kind": "item-end", "item": 2, "raw": "#2", "come": true }]),
    "the item waiting on the one already ended says it has come, and names no reason it was never given"
  );
  assert_eq!(
    asked_of(&peers),
    vec![vec![1, 4], vec![2, 3]],
    "the page is read once, and everything its waits name comes in one further read, each named item once"
  );

  // The item two waits named is gone from the service: gone is the other way a wait has come, and both rows say
  // it of their own parts.
  peers.lock().unwrap().items.remove(&2);

  let gone = item_states::read(&ground, &[1, 4]).await;

  assert_eq!(gone["items"][0]["wait"]["parts"][0]["come"], Value::from(true));
  assert_eq!(gone["items"][1]["wait"]["parts"][0]["come"], Value::from(true));
}

// A job holding for a seat whose stage was answered `wait` says the reason and the parts of that answer, each part
// judged from the moment of the answer and the seat the question was asked at, and the items the parts name are
// read in the one call the page's own waits go in.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_for_a_seat_says_the_reason_and_the_parts_its_stage_was_told_to_wait_for() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let now = now_ms();

  going(&scratch, 30, 5, &["coder"], 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "held_for" = 'no seat for the stage', "held_kind" = 'seat' WHERE "id" = 30"#,
      vec![],
    )
    .await;
  stage_waits::write(
    scratch.db(),
    &StageWait {
      job: 30,
      item: 5,
      key: "stage-1".to_owned(),
      role: "coder".to_owned(),
      model: None,
      place: "queue".to_owned(),
      account: None,
      node: None,
      since: now - 1000,
      question: None,
      waited_at: Some(now - 500),
      why: Some("the release must go live first".to_owned()),
      waiting_for: Some("#6, #7:deploy".to_owned()),
      asked: Some("coder-01".to_owned()),
      refused_at: None,
      busy: None,
      held: None,
      files: None,
      told_at: None,
    },
  )
  .await
  .unwrap();

  {
    let mut held = peers.lock().unwrap();

    held
      .items
      .insert(5, peers::item(5, "leased", json!({ "changedAt": now, "labels": {} })));
    held.items.insert(6, held_item(6, "done", &[]));
    held.items.insert(7, held_item(7, "merged", &[("bmo-agency", "waiting-batch")]));
  }

  let answer = item_states::read(&ground, &[5]).await;

  assert_eq!(
    answer["items"][0]["wait"],
    json!({
      "named": "#6, #7:deploy",
      "reason": "the release must go live first",
      "parts": [
        { "kind": "item-end", "item": 6, "raw": "#6", "come": true },
        { "kind": "item-deploy", "item": 7, "raw": "#7:deploy", "come": false },
      ],
    }),
    "the stage's own answer is what the job says it waits on"
  );
  assert_eq!(
    asked_of(&peers),
    vec![vec![5], vec![6, 7]],
    "the items the stage wait names are read in one further call"
  );
  assert_eq!(answer["items"][0]["jobWaiting"], job_s_own_wait(&scratch, 30).await);
  assert_eq!(answer["items"][0]["jobWaiting"]["reason"], "seat-wait");

  // Asked about again: the question tells the wait, and the item's own `wait` says nothing of it.
  let mut asked = stage_waits::read(scratch.db(), 30, "stage-1").await.unwrap().unwrap();

  asked.question = Some(12);
  asked.why = None;
  stage_waits::write(scratch.db(), &asked).await.unwrap();

  let answer = item_states::read(&ground, &[5]).await;

  assert_eq!(answer["items"][0]["jobWaiting"], job_s_own_wait(&scratch, 30).await);
  assert_eq!(answer["items"][0]["jobWaiting"]["question"], 12);
  assert_eq!(answer["items"][0]["wait"], Value::Null);

  // A wait for an earlier job's files names that item and the files.
  asked.question = None;
  asked.files = Some(vec![SharedFile {
    item: 6,
    repository: "web".to_owned(),
    path: "src/a.rs".to_owned(),
  }]);
  stage_waits::write(scratch.db(), &asked).await.unwrap();

  let answer = item_states::read(&ground, &[5]).await;
  let said = "waits for Job#6 to be merged: both change web:src/a.rs";

  assert_eq!(
    answer["items"][0]["wait"],
    json!({
      "named": "#6",
      "reason": Value::Null,
      "parts": [{ "kind": "item-merge", "item": 6, "raw": "#6", "come": false }],
    })
  );
  assert_eq!(answer["items"][0]["jobWaiting"]["reason"], "same-files");
  assert_eq!(answer["items"][0]["jobWaiting"]["said"], said);
}

// A wait that names no thing says only what stands of it — a reason with no condition, or the words of a label
// out of which no part is read — and costs no read of items beside the page's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_that_names_no_thing_says_only_what_stands_and_costs_no_further_read() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(
      1,
      peers::item(1, "open", json!({ "labels": { "waiting-why": "until the release is cut" } })),
    );
    held
      .items
      .insert(2, peers::item(2, "open", json!({ "labels": { "waiting-for": " , " } })));
    held.items.insert(3, peers::item(3, "open", json!({})));
  }

  let answer = item_states::read(&ground, &[1, 2, 3]).await;

  assert_eq!(
    (
      answer["items"][0]["wait"]["named"].clone(),
      answer["items"][0]["wait"]["reason"].as_str(),
      answer["items"][0]["wait"]["parts"].clone(),
    ),
    (Value::Null, Some("until the release is cut"), json!([])),
    "a reason with nothing named answers no condition and the reason as it was written"
  );
  assert_eq!(
    answer["items"][1]["wait"],
    json!({ "named": " , ", "reason": Value::Null, "parts": [] }),
    "a `waiting-for` label holding no part keeps the words it holds and answers no part of them"
  );
  assert_eq!(answer["items"][2]["wait"], Value::Null, "an item waiting on nothing answers no wait");
  assert_eq!(asked_of(&peers), vec![vec![1, 2, 3]], "nothing was named, so nothing further was read");
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_read_of_a_deployment_that_names_no_job_service() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_on(scratch.db().clone(), home.path());
  let answer = item_states::read(&ground, &[5, 6]).await;
  let codes: Vec<&str> = answer["items"]
    .as_array()
    .unwrap()
    .iter()
    .map(|row| row["state"].as_str().unwrap())
    .collect();

  assert_eq!(codes, ["unread", "unread"], "an answer reads nothing it cannot reach, and says so");
}

/// A job of an item that has ended, its end kept at `ended_at`, as agency's own row holds it.
async fn ended(scratch: &Scratch, job: i64, item: i64, state: &str, ended_at: i64) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "ended_at")
         VALUES ($1, $2, 0, 'harness', $1, 'bmo-agency', $3, $4, 'work', $5)"#,
      vec![
        job.into(),
        item.into(),
        state.to_owned().into(),
        (ended_at - 1_000).into(),
        ended_at.into(),
      ],
    )
    .await;
}

// The reason an item in the queue with no job of it under way waits is answered beside its code: the words its
// `wait-reason` label keeps as they stand, else the reason derived of its last ended job, and none where neither
// holds one (docs/api.md, 「item states」).
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_item_answers_its_waiting_reason_from_its_label_or_its_last_ended_job() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let now = now_ms();
  {
    let mut held = peers.lock().unwrap();
    // The label stands: an item taken off a hold keeps the reason the console wrote when it did.
    held
      .items
      .insert(1, peers::item(1, "open", json!({ "labels": { "wait-reason": "hold-released" } })));
    // The lease stands with no job of it under way: an ended job's item, kept for its close.
    held.items.insert(2, peers::item(2, "leased", json!({})));
    // No label and a job that ended any other way: the item went back to the queue for a rerun.
    held.items.insert(3, peers::item(3, "open", json!({})));
    // No label and no job of it ever ended: a raised item waiting its turn in the queue.
    held.items.insert(4, peers::item(4, "open", json!({})));
  }

  ended(&scratch, 90, 2, "ended", now).await;
  ended(&scratch, 91, 3, "stopped", now).await;
  // Of the many ends one item has had, the newest is the one the reason is read of.
  ended(&scratch, 92, 2, "stopped", now - 20_000).await;
  ended(&scratch, 93, 2, "ended", now - 10_000).await;

  let answer = item_states::read(&ground, &[1, 2, 3, 4]).await;

  assert_eq!(answer["items"][0]["state"], "waiting");
  assert_eq!(
    answer["items"][0]["waitReason"], "hold-released",
    "the label's words stand as they were written, beside any job the read holds"
  );
  assert_eq!(answer["items"][1]["state"], "waiting");
  assert_eq!(
    answer["items"][1]["waitReason"], "close-wait",
    "the reason derived of the last ended job"
  );
  assert_eq!(answer["items"][2]["state"], "waiting");
  assert_eq!(
    answer["items"][2]["waitReason"], "job-stopped",
    "a job ended any other way stopped the item's run"
  );
  assert_eq!(answer["items"][3]["state"], "waiting");
  assert_eq!(
    answer["items"][3]["waitReason"],
    Value::Null,
    "an item no job of it ever ended says no reason"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_its_goal_holds_names_the_goal_and_the_items_it_waits_for() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let put = |item: Value| {
    peers.lock().unwrap().items.insert(item["id"].as_i64().unwrap(), item);
  };

  goal(&peers, "g1", json!({ "account": 1 }));
  put(under(81, "leased", "g1", "web", &[("web", "aaaa1111")]));
  put(under(82, "open", "g1", "web", &[]));

  let waiting = item_states::read(&ground, &[81, 82]).await;

  assert_eq!(
    waiting["items"][0]["goalWait"],
    json!({ "goal": "g1", "title": "goal g1", "repository": "web", "items": [82] })
  );
  assert_eq!(waiting["items"][1]["goalWait"], Value::Null);

  put(under(82, "leased", "g1", "web", &[("web", "bbbb2222")]));

  let released = item_states::read(&ground, &[81]).await;

  assert_eq!(released["items"][0]["state"], "awaiting-deploy");
  assert_eq!(released["items"][0]["goalWait"], Value::Null);
}

// An item held behind another's merge says so where nothing else is waited for, the item it names followed to the
// one it was merged into (docs/api.md, 「item states」).
#[tokio::test(flavor = "multi_thread")]
async fn a_held_merge_is_what_an_item_waits_on_until_it_comes_about() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let behind =
    |id: i64, label: &str| peers::item(id, "leased", json!({ "labels": { "merge-after": label } }));

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(1, behind(1, "#2, release"));
    held.items.insert(2, peers::item(2, "merged", json!({ "mergedInto": 3 })));
    held.items.insert(3, held_item(3, "leased", &[("bmo-agency", "waiting-batch")]));
    held.items.insert(4, behind(4, "#2"));
  }

  going(&scratch, 90, 1, &["Implement"], 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_waits" = 'close' WHERE "id" = 90"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('job_merge_wait:90', 'Job#2 to merge')"#,
      vec![],
    )
    .await;

  let answer = item_states::read(&ground, &[1, 4]).await;

  assert_eq!(
    answer["items"][0]["wait"],
    json!({
      "named": "#2, release",
      "reason": Value::Null,
      "parts": [
        { "kind": "item-merge", "item": 2, "raw": "#2", "come": true },
        { "kind": "merge-release", "raw": "release", "come": false },
      ],
    })
  );
  assert_eq!(answer["items"][1]["wait"], Value::Null, "a label come about is waited on no more");
  assert_eq!(answer["items"][0]["jobWaiting"]["said"], "Job#2 to merge");
}

#[tokio::test]
async fn an_item_held_from_starting_says_why_until_a_look_finds_it_free() {
  let scratch = Scratch::new().await;
  let (peers, vars) = peers::stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = grounds::ground_with(scratch.db().clone(), home.path(), &vars);
  let codes = ["test-line-held", "machine-room-held", "same-files"];
  let held: Vec<Reason> = (5..)
    .zip(codes)
    .map(|(item, code)| Reason {
      subject: format!("item:{item}"),
      kind: "item".to_owned(),
      code: code.to_owned(),
      reason: "held".to_owned(),
      source: "system".to_owned(),
    })
    .collect();

  for item in 5..8 {
    peers
      .lock()
      .unwrap()
      .items
      .insert(item, peers::item(item, "open", json!({ "labels": { "wait-reason": "queued" } })));
  }

  reasons::keep(scratch.db(), &held, 1).await.unwrap();

  let answer = item_states::read(&ground, &[5, 6, 7]).await;

  for (row, code) in codes.iter().enumerate() {
    assert_eq!(answer["items"][row]["waitReason"], *code);
  }

  reasons::keep(scratch.db(), &[], 2).await.unwrap();

  let answer = item_states::read(&ground, &[5]).await;

  assert_eq!(answer["items"][0]["waitReason"], "queued");
}
