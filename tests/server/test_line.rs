//! The testbed's line as a launch reads it: the runs of every checkout's lanes, waiting and going.

use agency_jobs::test_line::{Counts, counts};
use serde_json::{Value, json};

#[test]
fn every_checkout_s_runs_are_counted_once_waiting_or_going() {
  let entry =
    |checkout: &str, pid: i64, held: Value| json!({ "checkout": checkout, "pid": pid, "heldAt": held });
  let status = json!({
    "queues": { "items": [
      {
        "holders": [entry("/w/a", 1, json!(1))],
        "waiting": [entry("/w/b", 2, Value::Null)],
        // One run waiting and one going on another machine, and one that stands in a line here too.
        "placed": [entry("/w/c", 3, Value::Null), entry("/w/d", 4, json!(1)), entry("/w/b", 2, Value::Null)],
      },
      { "holders": [], "waiting": [entry("/w/e", 5, Value::Null)], "placed": [] },
    ] },
    "closeLine": { "waiting": [entry("/w/f", 6, Value::Null)] },
  });

  assert_eq!(
    counts(&status),
    Counts {
      waiting: 3,
      running: 2
    }
  );
}
