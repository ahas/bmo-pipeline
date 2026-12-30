//! What an item's `merge-after` label waits for, judged (agency's docs/job-review.md, 「The close's send」).

use agency_jobs::merge_waits::{Never, State, judge};
use agency_server::queue::merge_order::{Part, parts};
use agency_server::queue::orderer::JobService;
use serde_json::{Value, json};

use crate::support::peers::{item, stand};
use crate::support::scratch::Scratch;

// The label of item 1 judged over `items`, part by part.
async fn judged(label: &str, items: Vec<(i64, &str, Value)>) -> Vec<State> {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  for (id, state, extra) in items {
    peers.lock().unwrap().items.insert(id, item(id, state, extra));
  }

  let service = JobService::of(&vars).unwrap();

  judge(scratch.db(), &service, 1, label)
    .await
    .unwrap()
    .parts
    .into_iter()
    .map(|(_, state)| state)
    .collect()
}

fn closes(phase: &str) -> Value {
  json!({ "closeRecord": [{ "repository": "tool", "phase": phase, "commit": "abc" }] })
}

fn labels(key: &str, value: &str) -> Value {
  json!({ "labels": { key: value } })
}

#[tokio::test]
async fn a_named_item_has_come_is_waited_for_or_can_never_come() {
  let states = judged(
    "#2, #3, #4, #5, #6, #7, #8, #9",
    vec![
      (3, "dropped", json!({})),
      (4, "done", closes("open")),
      (5, "leased", closes("waiting-batch")),
      (6, "done", labels("change-merged", "1")),
      (7, "done", json!({ "closeRecord": [] })),
      (8, "leased", json!({})),
      (9, "merged", json!({ "mergedInto": 6 })),
    ],
  )
  .await;

  assert_eq!(
    states,
    [
      State::Never(Never::Gone(2)),
      State::Never(Never::Dropped(3)),
      State::Pending,
      State::Come,
      State::Come,
      State::Never(Never::Unmerged(7)),
      State::Pending,
      State::Come,
    ]
  );
}

#[tokio::test]
async fn items_waiting_for_one_another_can_never_come() {
  let cycle = |items: &[i64]| vec![State::Never(Never::Cycle(items.to_vec()))];

  assert_eq!(judged("#1", vec![(1, "leased", json!({}))]).await, cycle(&[1]));
  assert_eq!(judged("#2", vec![(2, "open", labels("merge-after", "#1"))]).await, cycle(&[1, 2]));
  assert_eq!(
    judged(
      "#2",
      vec![
        (2, "held", json!({ "hold": { "waitsFor": [{ "item": 3, "until": "end" }] } })),
        (3, "open", labels("merge-after", "#1")),
      ],
    )
    .await,
    cycle(&[1, 2, 3])
  );
  assert_eq!(
    judged("#2", vec![(2, "open", labels("waiting-for", "#1:deploy"))]).await,
    cycle(&[1, 2])
  );

  // A merged item waits for nothing, whatever its label still says.
  let merged = json!({ "labels": { "merge-after": "#1", "change-merged": "1" } });

  assert_eq!(judged("#2", vec![(2, "done", merged)]).await, [State::Come]);
}

#[tokio::test]
async fn words_that_name_no_condition_hold_the_merge() {
  let unreadable = |words: &str| State::Never(Never::Unreadable(words.to_owned()));

  assert_eq!(
    judged("release, #2:deploy, later, #0, #-5", Vec::new()).await,
    [
      State::Pending,
      unreadable("#2:deploy"),
      unreadable("later"),
      unreadable("#0"),
      unreadable("#-5"),
    ]
  );
  assert_eq!(judged("", Vec::new()).await, [unreadable("\"\"")]);
  assert_eq!(parts("#7"), [Part::Item(7)]);
}
