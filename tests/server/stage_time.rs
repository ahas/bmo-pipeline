//! The time a job works on a stage (docs/agent-control.md, 「A stage that runs long is told while it runs」): each
//! reading added to one part of the stage's account, the line read off the testbed's status, and the orderer told
//! once at each threshold, the account kept across readings and forgotten with its job.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use agency_jobs::agency::RunWaits;
use agency_jobs::stage_time::{
  ACCOUNTS_KEY, Account, Doing, Line, Part, TIMES_KEY, count, doing, steps_waiting, waits_in_line,
};
use agency_jobs::stage_times;
use bmo_agency_client::RunWait;
use serde_json::{Value, json};

use crate::support::peers::{Peers, item, stand};
use crate::support::rows;
use crate::support::scratch::Scratch;

pub(crate) const T0: i64 = 1_795_000_000_000;
pub(crate) const STEP: i64 = 300_000;

pub(crate) fn wait(run: &str, in_command: bool, parked: bool, held: &[&str], left: &[&str]) -> RunWait {
  let shell =
    |(at, command): (usize, &&str)| json!({ "task": format!("t{at}"), "command": command, "at": T0 });
  let commands: Vec<Value> = held.iter().map(|command| json!({ "command": command, "at": T0 })).collect();

  serde_json::from_value(json!({
    "run": run,
    "holding": null,
    "parked": parked,
    "inCommand": in_command,
    "restingSince": null,
    "answer": null,
    "logs": {},
    "rests": [],
    "background": left.iter().enumerate().map(shell).collect::<Vec<_>>(),
    "commandRun": (!held.is_empty()).then(|| json!({ "since": T0, "commands": commands })),
  }))
  .unwrap()
}

#[test]
fn what_a_send_is_doing_is_read_off_what_it_stands_in() {
  let read = |in_command, parked, held: &[&str], left: &[&str]| {
    doing(Some(&wait("r", in_command, parked, held, left)))
  };

  assert_eq!(doing(None), Doing::Model);
  assert_eq!(
    read(false, false, &[], &["cargo test"]),
    Doing::Model,
    "a background check beside the model"
  );
  assert_eq!(read(true, false, &["bmo check --checkout ."], &[]), Doing::Check);
  assert_eq!(read(true, false, &["bmo job close"], &[]), Doing::Merge);
  assert_eq!(read(true, false, &["bmo job ask 'a or b'"], &[]), Doing::Uncounted);
  assert_eq!(read(true, false, &["sleep 600"], &[]), Doing::Other);
  assert_eq!(read(true, false, &["bmo wait run 4"], &["cargo test"]), Doing::Check);
  assert_eq!(read(true, false, &["bmo wait run 4"], &[]), Doing::Other);
  assert_eq!(read(true, false, &["bmo-testbed wait run 4"], &[]), Doing::Check);
  assert_eq!(read(false, true, &[], &["bmo-testbed wait run 4"]), Doing::Check);
  assert_eq!(read(false, true, &[], &["cargo test"]), Doing::Check);
  assert_eq!(read(false, true, &[], &[]), Doing::Model, "a rest on a subagent");
  assert_eq!(read(false, true, &[], &["bun run dev"]), Doing::Other);

  let run = "bmo testbed run -- ./script.sh";

  assert_eq!(read(true, false, &[run], &[]), Doing::Check);
  assert_eq!(read(false, true, &[], &[run]), Doing::Check);
  assert_eq!(read(true, false, &["bmo wait run 4"], &[run]), Doing::Check);
}

#[test]
fn a_stage_is_due_once_at_each_threshold_and_its_parts_sum_to_the_worked_time() {
  let mut account = Account::default();
  let standing: BTreeSet<(String, i64)> = [("cargo test".to_owned(), T0)].into();
  let mut told = vec![];

  for reading in 1..=40 {
    let part = [Part::Model, Part::Checks, Part::Queue, Part::Other][reading % 4];

    account.count(T0 + STEP * reading as i64, T0, Some(part), 0, &standing);

    if let Some(threshold) = account.due() {
      account.told(threshold);
      told.push((threshold, account.minutes().iter().sum::<u64>()));
    }
  }

  assert_eq!(told, [(40, 40), (60, 60), (120, 120), (180, 180)]);
  assert_eq!(account.minutes(), [50, 50, 50, 50]);
}

#[test]
fn uncounted_and_unread_time_stays_out_and_the_longest_runs_are_kept() {
  let mut account = Account::default();
  let none = BTreeSet::new();
  let ran = |minutes: i64| [(format!("run {minutes}"), T0)].into();

  account.count(T0 + STEP, T0, None, 0, &none);
  account.count(T0 + STEP + 60_000, T0, Some(Part::Model), 0, &none);
  assert_eq!(account.minutes(), [1, 0, 0, 0], "a hold is not counted after it ends");

  account.count(T0 + STEP * 20, T0, Some(Part::Model), 0, &none);
  assert_eq!(account.minutes(), [6, 0, 0, 0], "one reading counts at most the cap");

  for minutes in 1..=5 {
    account.count(T0 + minutes * 60_000, T0, None, 0, &ran(minutes));
  }

  account.count(T0 + STEP * 40, T0, None, 0, &none);

  let notice = account.notice(7, 9, "2");

  assert!(
    notice.contains("longest runs: run 5 (5m), run 4 (4m), run 3 (3m); running now: none"),
    "{notice}"
  );
}

#[test]
fn a_run_with_no_real_start_is_neither_kept_nor_told() {
  let ran = |command: &str, since: i64, seen: i64| json!({ "command": command, "since": since, "seen": seen, "running": false });
  let mut account: Account = serde_json::from_value(json!({
    "model_ms": 0,
    "checks_ms": 0,
    "queue_ms": 0,
    "other_ms": 0,
    "read_at": T0,
    "told_minutes": 0,
    "runs": [ran("kept from the epoch", 0, T0), ran("cargo test", T0, T0 + 240_000)],
  }))
  .unwrap();

  account.count(T0 + STEP, T0, None, 0, &[("handed from the epoch".to_owned(), 0)].into());

  let notice = account.notice(7, 9, "2");

  assert!(notice.contains("longest runs: cargo test (4m); running now: none"), "{notice}");
}

#[test]
fn a_checkout_waits_in_line_only_where_all_it_has_there_waits() {
  let checkouts = [PathBuf::from("/w/pipeline")];
  let entry = |checkout: &str, held: Value| json!({ "checkout": checkout, "heldAt": held });
  let status = |holders: Vec<Value>, placed: Vec<Value>, close: Vec<Value>| {
    [json!({
      "queues": { "items": [{ "holders": holders, "waiting": [], "placed": placed }] },
      "closeLine": { "waiting": close },
    })]
  };
  let waits = |status: [Value; 1]| waits_in_line(&status, &checkouts);
  let other = entry("/w/pipeline-other", json!(1));

  assert!(waits(status(
    vec![other.clone()],
    vec![entry("/w/pipeline/crates", Value::Null)],
    vec![]
  )));
  assert!(waits(status(vec![], vec![], vec![entry("/w/pipeline", Value::Null)])));
  assert!(!waits(status(
    vec![entry("/w/pipeline", json!(1))],
    vec![],
    vec![entry("/w/pipeline", Value::Null)]
  )));
  assert!(!waits(status(vec![other], vec![], vec![])), "nothing of its own");
}

#[test]
fn each_step_waiting_in_the_lanes_is_counted_once() {
  let checkouts = [PathBuf::from("/w/pipeline")];
  let entry =
    |checkout: &str, pid: i64, held: Value| json!({ "checkout": checkout, "pid": pid, "heldAt": held });
  let own = |pid, held| entry("/w/pipeline", pid, held);
  let counted = |holders: Vec<Value>, waiting: Vec<Value>, placed: Vec<Value>| {
    let status = json!({
      "queues": { "items": [{ "holders": holders, "waiting": waiting, "placed": placed }] },
      "closeLine": { "waiting": [own(9, Value::Null)] },
    });

    steps_waiting(&status, &checkouts)
  };
  let other = entry("/w/pipeline-other", 8, Value::Null);

  assert_eq!(
    counted(vec![own(1, json!(1))], vec![own(2, Value::Null), own(3, Value::Null), other], vec![]),
    2,
    "one runs and two wait"
  );
  assert_eq!(
    counted(vec![], vec![own(4, Value::Null)], vec![own(4, Value::Null)]),
    1,
    "one run standing in both places"
  );
  assert_eq!(counted(vec![], vec![], vec![own(5, json!(1))]), 0, "a run started over there");
  assert_eq!(counted(vec![], vec![], vec![own(6, Value::Null)]), 1, "a run waiting over there");
}

/// The testbed answering every checkout with `0`, and nothing where it holds none.
struct Lines(Option<Value>);

impl Line for Lines {
  async fn status(&self, _: &Path) -> Option<Value> {
    self.0.clone()
  }
}

pub(crate) struct Stand {
  pub(crate) scratch: Scratch,
  pub(crate) peers: Peers,
  pub(crate) vars: BTreeMap<String, String>,
}

impl Stand {
  // Job 61 of item 71, its open run 100 of stage 2 named `job-61`.
  pub(crate) async fn new() -> Self {
    let scratch = Scratch::new().await;
    let (peers, vars) = stand().await;

    peers.lock().unwrap().items.insert(71, item(71, "leased", json!({ "scope": "-710" })));
    rows::repository(scratch.db(), "w1", "/w/pipeline", &[]).await;
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
             "changed_at")
           VALUES (10, 71, 'harness', 'w1', 'running', 0, 0)"#,
        vec![],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
             "state", "started_at", "prompt", "run_id", "run_name", "review_step")
           VALUES (61, 71, 1, 'harness', 10, 'w1', 'running', 0, 'work', 100, 'job-61', 'work')"#,
        vec![],
      )
      .await;

    let stand = Self {
      scratch,
      peers,
      vars,
    };

    stand.open(100, T0).await;
    stand
  }

  async fn open(&self, run: i64, started: i64) {
    self
      .scratch
      .run(
        r#"INSERT INTO "runs" ("id", "agent", "work_unit", "depth", "started_at", "stage")
           VALUES ($1, 'worker', 'job-61', 0, $2, 2)"#,
        vec![run.into(), started.into()],
      )
      .await;
  }

  pub(crate) async fn change(&self, sql: &str) {
    self.scratch.run(sql, vec![]).await;
  }

  // A reading of `waits` every five minutes from the reading `from` to the reading `to`.
  pub(crate) async fn read(&self, from: i64, to: i64, waits: &[RunWait], lines: &impl Line) {
    let waits = RunWaits::of(waits.to_vec());

    for reading in from..=to {
      count(self.scratch.db(), &self.vars, &waits, lines, T0 + STEP * reading).await.unwrap();
    }
  }

  pub(crate) fn told(&self) -> Vec<String> {
    let told = self.peers.lock().unwrap().instructed();

    told.iter().map(|notice| notice["said"]["order"].as_str().unwrap().to_owned()).collect()
  }

  async fn accounts(&self) -> Option<Value> {
    let kept = agency_server::queue::settings::get(self.scratch.db(), &format!("{ACCOUNTS_KEY}61")).await;

    kept.unwrap().map(|kept| serde_json::from_str(&kept).unwrap())
  }
}

#[tokio::test]
async fn a_long_stage_is_told_once_a_threshold_to_the_orderer_and_held_time_is_left_out() {
  let stand = Stand::new().await;
  let step = |pid: i64| json!({ "checkout": "/w/pipeline", "pid": pid, "heldAt": null });
  let lines = Lines(Some(json!({
    "queues": { "items": [{ "holders": [], "waiting": [step(1), step(2)], "placed": [] }] },
  })));
  let checking = [wait("job-61", false, false, &[], &["cargo test"])];

  stand.read(1, 8, &checking, &lines).await;
  stand.read(9, 9, &checking, &lines).await;

  let told = stand.told();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    told[0],
    "job 61 of Job#71 has worked 40 minutes on stage 2: model 40m, checks 0m, waiting in line 0m, other commands \
     0m; its steps' waits in line add up to 80m; longest runs: none; running now: cargo test (40m)."
  );

  let notice = &stand.peers.lock().unwrap().instructed()[0].clone();

  assert_eq!(
    (&notice["kind"], &notice["events"], &notice["room"]),
    (&json!("job-stage-long:71"), &json!(["job-stage-long:#71"]), &json!(-710))
  );

  stand.change(r#"UPDATE "jobs" SET "held_kind" = 'seat'"#).await;
  stand.read(10, 20, &checking, &lines).await;
  assert_eq!(stand.told().len(), 1, "held time is not worked");
  let account = stand.accounts().await.unwrap()["2"].clone();

  assert_eq!(
    (&account["model_ms"], &account["queue_ms"], &account["step_waits_ms"]),
    (&json!(STEP * 9), &json!(0), &json!(STEP * 18))
  );
}

#[tokio::test]
async fn rework_adds_to_its_stage_the_close_is_counted_apart_and_an_ended_job_is_forgotten() {
  let stand = Stand::new().await;
  let lines = Lines(Some(json!({
    "closeLine": { "waiting": [{ "checkout": "/w/pipeline", "heldAt": null }] },
  })));
  let working = [wait("job-61", false, false, &[], &[])];

  stand.read(1, 2, &working, &lines).await;

  // Between two sends, then the rework's run beside one no send of the job names.
  stand.change(r#"UPDATE "runs" SET "finished_at" = 1"#).await;
  stand.read(3, 5, &working, &lines).await;
  stand.open(101, T0 + STEP * 5).await;
  stand.open(102, T0).await;
  stand.change(r#"UPDATE "jobs" SET "run_id" = 101"#).await;
  stand.read(6, 6, &working, &lines).await;
  assert_eq!(stand.accounts().await.unwrap()["2"]["model_ms"], json!(STEP * 3));

  stand.change(r#"UPDATE "jobs" SET "review_step" = 'close'"#).await;
  stand.read(7, 7, &[wait("job-61", true, false, &["bmo job close"], &[])], &lines).await;

  let accounts = stand.accounts().await.unwrap();

  assert_eq!(accounts["2:close"]["queue_ms"], json!(STEP), "a close waiting in its line: {accounts}");
  assert_eq!(accounts["2"]["model_ms"], json!(STEP * 3));

  stand.change(r#"UPDATE "jobs" SET "state" = 'ended'"#).await;
  stand
    .change(&format!(r#"UPDATE "jobs" SET "ended_at" = {}"#, agency_server::now_ms()))
    .await;

  let summed = |part: &str| -> i64 {
    accounts.as_object().unwrap().values().filter_map(|stage| stage[part].as_i64()).sum()
  };
  let (model, queue) = (summed("model_ms"), summed("queue_ms"));
  let db = stand.scratch.db();

  // A record past its days goes as the ended job's own is written.
  agency_server::queue::settings::set(
    db,
    &format!("{TIMES_KEY}5"),
    r#"{"queueMs":1,"modelMs":1,"checksMs":0,"otherMs":0,"endedAt":1}"#,
  )
  .await
  .unwrap();
  stand.read(8, 8, &working, &lines).await;
  assert_eq!(stand.accounts().await, None);

  let kept = agency_server::queue::settings::get(db, &format!("{TIMES_KEY}61"))
    .await
    .unwrap()
    .unwrap();
  let time: Value = serde_json::from_str(&kept).unwrap();

  assert_eq!(
    (time["modelMs"].as_i64(), time["queueMs"].as_i64()),
    (Some(model), Some(queue)),
    "{time}"
  );
  assert!(
    agency_server::queue::settings::get(db, &format!("{TIMES_KEY}5"))
      .await
      .unwrap()
      .is_none()
  );
}

#[tokio::test]
async fn a_testbed_runs_wait_for_its_turn_counts_to_the_line_and_its_run_to_the_checks() {
  let stand = Stand::new().await;
  let lines = |list: &str, held: Value| {
    let mut lane = json!({ "holders": [], "waiting": [], "placed": [] });

    lane[list] = json!([{ "checkout": "/w/pipeline", "pid": 1, "heldAt": held }]);
    Lines(Some(json!({ "queues": { "items": [lane] } })))
  };
  let running = [wait("job-61", true, false, &["bmo testbed run -- ./script.sh"], &[])];
  let counted = async || {
    let account = stand.accounts().await.unwrap()["2"].clone();

    ["queue_ms", "step_waits_ms", "checks_ms", "other_ms"].map(|part| account[part].as_i64().unwrap())
  };

  stand.read(1, 2, &running, &lines("waiting", Value::Null)).await;
  assert_eq!(counted().await, [STEP * 2, STEP * 2, 0, 0]);

  stand.read(3, 5, &running, &lines("holders", json!(T0))).await;
  assert_eq!(counted().await, [STEP * 2, STEP * 2, STEP * 3, 0]);
}

#[tokio::test]
async fn a_report_says_each_stage_s_time_and_why_one_is_far_over_its_target() {
  let stand = Stand::new().await;
  let lines = Lines(Some(json!({})));
  let checking = [wait("job-61", true, false, &["cargo test"], &[])];

  // Stage 2 checks for 40 minutes, four times a target of 10; a target opens no warning of its own.
  stand.read(1, 8, &checking, &lines).await;
  stand.change(&format!(r#"UPDATE "runs" SET "finished_at" = {}"#, T0 + STEP * 10)).await;
  stand
    .change(&format!(
      r#"INSERT INTO "runs" ("id", "agent", "work_unit", "depth", "started_at", "finished_at", "stage")
         VALUES (103, 'worker', 'job-61', 0, {}, {}, 1)"#,
      T0 - STEP * 3,
      T0 - STEP
    ))
    .await;

  let key = |stage| Some(if stage == 1 { "investigation" } else { "implementation" }.to_owned());
  let told = stage_times::told(stand.scratch.db(), 61, T0 + STEP * 10, key).await.unwrap().unwrap();

  assert!(!told.contains("investigation"), "a stage nothing was counted on: {told}");
  assert!(
    told.contains(
      "- 2. implementation: 50m of a target 10m (model 0m, checks 40m, waiting in line 0m, other commands 0m, \
       other waiting 10m), waited 5m before it began; far over its target, mostly checks"
    ),
    "{told}"
  );
  assert!(stand.told().iter().all(|one| !one.contains("target")));
}
