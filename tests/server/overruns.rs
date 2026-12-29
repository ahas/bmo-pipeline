//! A job past a target time (docs/agent-control.md, 「A job or a deployment past its target time is warned of」):
//! one open row a job, gaining each kind that passes its time, warned of again until it is closed, closed by the
//! option's switch, and in place of the long stage's notice while the option is on.

use std::path::Path;

use agency_jobs::overruns;
use agency_jobs::stage_time::Line;
use bmo_agency_client::RunWait;
use serde_json::{Value, json};

use crate::server::stage_time::{STEP, Stand, T0, wait};

// A testbed with what each verb answers.
#[derive(Default)]
struct Told {
  status: Option<Value>,
  runs: Vec<Value>,
}

impl Line for Told {
  async fn status(&self, _: &Path) -> Option<Value> {
    self.status.clone()
  }

  async fn runs(&self, _: Option<&Path>, _: Option<&str>, _: i64) -> Option<Vec<Value>> {
    Some(self.runs.clone())
  }
}

impl Stand {
  async fn watching() -> Self {
    let stand = Stand::new().await;

    stand.switch("true").await;
    stand
  }

  async fn switch(&self, on: &str) {
    agency_server::queue::settings::set(self.scratch.db(), "overrun_watch", on)
      .await
      .unwrap();
  }

  async fn warn(&self, lines: &Told, reading: i64) {
    overruns::pass(self.scratch.db(), &self.vars, lines, T0 + STEP * reading).await.unwrap();
  }

  async fn count(&self, sql: &str) -> i64 {
    let row = store::one(self.scratch.db(), sql, vec![]).await.unwrap().unwrap();

    row.try_get("", "count").unwrap()
  }

  // The first row closed by a supervisor at the reading `reading`.
  async fn close(&self, reading: i64) {
    self
      .change(&format!(
        r#"UPDATE "job_overruns" SET "closed_at" = {}, "closed_by" = 'lead', "done" = 'left'
            WHERE "closed_at" IS NULL"#,
        T0 + STEP * reading
      ))
      .await;
  }
}

fn testing() -> [RunWait; 1] {
  [wait("job-61", true, false, &["cargo test"], &[])]
}

const OPEN: &str = r#"SELECT count(*) AS "count" FROM "job_overruns" WHERE "closed_at" IS NULL"#;

#[tokio::test]
async fn one_row_gains_each_kind_is_told_again_until_closed_and_reopens_after_its_limit() {
  let stand = Stand::watching().await;
  let lines = Told::default();

  stand.read(1, 4, &testing(), &lines).await;
  stand.warn(&lines, 4).await;
  stand.warn(&lines, 5).await;

  let told = stand.told();

  assert_eq!(told.len(), 1, "{told:?}");
  assert!(told[0].starts_with("WARNING overrun 1: job 61 of Job#71"), "{}", told[0]);
  assert!(told[0].contains("test 20m of 15m."), "{}", told[0]);

  // The stage passes its own time: the same row, told at once, and no long stage notice beside it.
  stand.read(5, 9, &testing(), &lines).await;
  stand.warn(&lines, 9).await;

  let told = stand.told();

  assert_eq!(told.len(), 2, "{told:?}");
  assert!(told[1].contains("test 45m of 15m, stage 45m of 40m"), "{}", told[1]);
  assert_eq!(stand.count(OPEN).await, 1);

  stand.warn(&lines, 11).await;
  assert_eq!(stand.told().len(), 2, "not before the retelling is due");
  stand.warn(&lines, 12).await;
  assert_eq!(stand.told().len(), 3, "told again while open, fifteen minutes on");

  stand.close(12).await;
  stand.read(13, 14, &testing(), &lines).await;
  stand.warn(&lines, 30).await;
  assert_eq!(
    (stand.told().len(), stand.count(OPEN).await),
    (3, 0),
    "closed, and its time not passed again"
  );

  stand.read(15, 15, &testing(), &lines).await;
  assert_eq!(stand.count(OPEN).await, 1, "the test's fifteen minutes passed again");
}

#[tokio::test]
async fn an_ended_job_is_told_again_and_the_switch_off_closes_every_row() {
  let stand = Stand::watching().await;
  let lines = Told::default();

  stand.read(1, 4, &testing(), &lines).await;
  stand.warn(&lines, 4).await;
  stand.change(r#"UPDATE "jobs" SET "state" = 'ended'"#).await;
  stand.read(5, 6, &testing(), &lines).await;
  stand.warn(&lines, 7).await;

  let told = stand.told();

  assert_eq!(told.len(), 2, "{told:?}");
  assert!(told[1].contains("Running now: none."), "{}", told[1]);

  stand.switch("false").await;
  stand.warn(&lines, 20).await;
  assert_eq!((stand.told().len(), stand.count(OPEN).await), (2, 0));
}

#[tokio::test]
async fn a_command_asked_about_as_overdue_opens_no_row_until_the_question_is_answered() {
  let stand = Stand::watching().await;
  let lines = Told::default();

  stand
    .change(
      r#"INSERT INTO "run_clocks" ("run", "parent", "work_key", "agent", "what", "started_at", "bound_ms")
         VALUES ('call-1', 'job-61', 'job-worker', 'worker', 'cargo test', 0, 1)"#,
    )
    .await;
  stand
    .change(r#"INSERT INTO "clock_asks" ("run", "facts", "asked_at") VALUES ('call-1', '{}', 0)"#)
    .await;
  stand.read(1, 5, &testing(), &lines).await;
  assert_eq!(stand.count(OPEN).await, 0);

  stand.change(r#"UPDATE "clock_asks" SET "closed_at" = 1"#).await;
  stand.read(6, 6, &testing(), &lines).await;
  assert_eq!(stand.count(OPEN).await, 1);
}

#[tokio::test]
async fn a_queued_job_names_the_runs_ahead_their_long_tests_and_the_checks_that_failed() {
  let stand = Stand::watching().await;
  let entry = |checkout: &str, pid: i64, command: &str, held: Value| json!({ "checkout": checkout, "pid": pid, "command": command, "askedAt": T0, "heldAt": held });
  let run = |state: &str| {
    json!({ "state": state, "command": "bmo check", "logPath": format!("/logs/{state}"),
      "longTests": [{ "name": "slow_one", "seconds": 300 }] })
  };
  let lines = Told {
    status: Some(json!({ "queues": { "items": [{
      "holders": [entry("/w/other", 1, "cargo test --workspace", json!(T0))],
      "waiting": [entry("/w/pipeline", 2, "cargo test", Value::Null)],
      "placed": [],
    }] } })),
    runs: vec![run("running"), run("failed")],
  };

  stand.read(1, 4, &testing(), &lines).await;
  stand.warn(&lines, 4).await;

  let said = &stand.told()[0];

  assert!(said.contains("cargo test (ran 0m, waited 20m)"), "{said}");
  assert!(
    said.contains("Ahead in line: cargo test --workspace in /w/other (20m, log /logs/running, long tests slow_one (300s))."),
    "{said}"
  );
  assert!(said.contains("Failed and came back: bmo check failed 1x."), "{said}");
  assert!(said.contains("Records: /logs/running, /logs/failed."), "{said}");
}
