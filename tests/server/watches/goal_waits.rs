//! Which repositories may be deployed and which merged commits wait for their goal, read of the job service: a
//! commit waiting while another item of its goal has work left on its repository, the items that are not waited
//! for, and the earlier repositories a change riding in a deployment needs live first.

use std::collections::BTreeMap;
use std::path::Path;

use agency_jobs::watches::goal_waits::{Judged, read};
use agency_server::queue::orderer::JobService;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::support::peers::{Peers, item, stand};
use crate::support::scratch::Scratch;

/// An item under `goal` as `state` with the record `closes`, assigned to `repository`.
pub fn under(id: i64, state: &str, goal: &str, repository: &str, closes: &[(&str, &str)]) -> Value {
  let record: Vec<Value> = closes
    .iter()
    .map(|(repository, commit)| json!({ "repository": repository, "phase": "waiting-batch", "commit": commit }))
    .collect();

  item(
    id,
    state,
    json!({
      "scope": "-700",
      "assigneeName": repository,
      "labels": { "goal": goal },
      "closeRecord": record,
    }),
  )
}

/// The goal `id` set in the stand-in, standing `active`.
pub fn goal(peers: &Peers, id: &str, owner: Value) {
  let mut goal = json!({ "title": format!("goal {id}"), "state": "active" });

  goal.as_object_mut().unwrap().extend(owner.as_object().unwrap().clone());
  peers.lock().unwrap().goals.insert(id.to_owned(), goal);
}

fn put(peers: &Peers, item: Value) {
  peers.lock().unwrap().items.insert(item["id"].as_i64().unwrap(), item);
}

async fn judged(db: &DatabaseConnection, vars: &BTreeMap<String, String>) -> Judged {
  let service = JobService::of(vars).unwrap();

  read(db, &service, &BTreeMap::new(), Path::new("/nonexistent")).await.unwrap()
}

/// Each held commit as its item, its repository and the items it waits for.
fn held(judged: &Judged) -> Vec<(i64, &str, Vec<i64>)> {
  judged
    .held
    .iter()
    .map(|held| (held.item, held.wait.repository.as_str(), held.wait.items.clone()))
    .collect()
}

#[tokio::test]
async fn a_commit_waits_for_the_last_item_of_its_goal_on_its_repository() {
  let scratch = Scratch::new().await;

  for owner in [json!({ "scope": "project:p1" }), json!({ "account": 1 })] {
    let (peers, vars) = stand().await;

    goal(&peers, "g1", owner);
    put(&peers, under(81, "leased", "g1", "web", &[("web", "aaaa1111")]));
    put(&peers, under(82, "open", "g1", "web", &[]));

    let waiting = judged(scratch.db(), &vars).await;

    assert!(waiting.ready.is_empty(), "{waiting:?}");
    assert_eq!(held(&waiting), [(81, "web", vec![82])]);
    assert_eq!(waiting.held[0].wait.goal, "g1");
    assert_eq!(waiting.held[0].wait.title, "goal g1");

    put(&peers, under(82, "leased", "g1", "web", &[("web", "bbbb2222")]));

    let released = judged(scratch.db(), &vars).await;

    assert_eq!(released.ready, ["web"]);
    assert!(released.held.is_empty(), "{released:?}");
  }
}

#[tokio::test]
async fn an_item_with_nothing_to_merge_there_before_a_deployment_is_not_waited_for() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let labelled = |id: i64, label: &str, said: &str| {
    let mut item = under(id, "open", "g1", "web", &[]);

    item["labels"][label] = json!(said);
    item
  };

  goal(&peers, "g1", json!({ "account": 1 }));
  put(&peers, under(81, "leased", "g1", "web", &[("web", "aaaa1111")]));
  put(&peers, under(82, "open", "g1", "drive", &[]));
  put(&peers, under(83, "draft", "g1", "web", &[]));
  put(&peers, under(84, "held", "g1", "web", &[]));
  put(&peers, labelled(85, "waiting-for", "#82:deploy"));
  put(&peers, labelled(86, "waiting-for", "#84"));
  put(&peers, labelled(87, "waiting-for", "#81"));
  put(&peers, labelled(88, "waiting-for", "#86"));
  put(&peers, labelled(89, "wait-reason", "close-wait"));

  let released = judged(scratch.db(), &vars).await;

  assert_eq!(released.ready, ["web"], "{released:?}");

  // An end that needs no deployment is one the item can go on from.
  put(&peers, labelled(90, "waiting-for", "#82"));

  assert_eq!(held(&judged(scratch.db(), &vars).await), [(81, "web", vec![90])]);

  peers.lock().unwrap().goals.get_mut("g1").unwrap()["state"] = json!("done");
  assert_eq!(judged(scratch.db(), &vars).await.ready, ["web"], "a done goal holds nothing back");

  peers.lock().unwrap().goals.clear();
  assert_eq!(judged(scratch.db(), &vars).await.ready, ["web"], "a deleted goal holds nothing back");
}

#[tokio::test]
async fn a_change_riding_in_a_deployment_has_its_earlier_repository_deployed_first() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  goal(&peers, "g1", json!({ "account": 1 }));
  put(&peers, under(81, "leased", "g1", "web", &[("web", "aaaa1111"), ("drive", "bbbb2222")]));
  put(&peers, under(82, "open", "g1", "web", &[]));
  put(&peers, under(83, "leased", "g1", "drive", &[("drive", "cccc3333")]));

  let waiting = judged(scratch.db(), &vars).await;

  assert!(waiting.ready.is_empty(), "{waiting:?}");
  assert_eq!(
    held(&waiting),
    [(81, "web", vec![82]), (81, "drive", vec![82]), (83, "drive", vec![82])],
    "the later repository waits with the earlier one, the goal's other commit there with it"
  );

  put(&peers, under(84, "leased", "none", "drive", &[("drive", "dddd4444")]));

  let released = judged(scratch.db(), &vars).await;

  assert_eq!(released.ready, ["web", "drive"]);
  assert!(released.held.is_empty(), "{released:?}");
}

#[tokio::test]
async fn an_ended_item_still_holding_a_record_is_not_read() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  goal(&peers, "g1", json!({ "account": 1 }));
  put(&peers, under(81, "leased", "g1", "web", &[("web", "aaaa1111")]));
  put(&peers, under(82, "open", "g1", "web", &[]));
  put(&peers, under(83, "leased", "none", "drive", &[("drive", "bbbb2222")]));

  let before = judged(scratch.db(), &vars).await;

  put(&peers, under(84, "done", "g1", "web", &[("web", "cccc3333")]));
  put(&peers, under(85, "dropped", "g1", "brain", &[("brain", "dddd4444")]));
  put(&peers, under(86, "merged", "none", "chat", &[("chat", "eeee5555")]));
  peers.lock().unwrap().calls.clear();

  assert_eq!(judged(scratch.db(), &vars).await, before);

  let held = peers.lock().unwrap();
  let reads: Vec<&str> = held
    .calls
    .iter()
    .filter(|call| call.path == "/items" && call.query.contains("close="))
    .map(|call| call.query.as_str())
    .collect();

  assert!(!reads.is_empty(), "the waiting items were not read");
  assert!(
    reads
      .iter()
      .all(|query| !["done", "dropped", "merged"].iter().any(|state| query.contains(state))),
    "{reads:?}"
  );
}
