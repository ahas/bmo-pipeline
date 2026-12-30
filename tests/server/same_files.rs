//! The same-file order: which job waits for which, and when the wait ends.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use agency_jobs::queue::stage_waits::{self, StageWait};
use agency_jobs::same_files;
use agency_server::places::Ground;
use bmo_agency_client::PlannedChange;
use serde_json::{Value, json};

use crate::support::git::{at, git, git_in, repository_of_one_commit};
use crate::support::grounds::seeded_with;
use crate::support::peers::{Peers, item, stand};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

struct World {
  scratch: Scratch,
  peers: Peers,
  ground: Arc<Ground>,
  _home: tempfile::TempDir,
}

async fn world() -> World {
  let scratch = Scratch::new().await;
  let (peers, vars): (Peers, BTreeMap<String, String>) = stand().await;
  let home = tempfile::tempdir().unwrap();
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  World {
    scratch,
    peers,
    ground,
    _home: home,
  }
}

impl World {
  // An item at work: a running job of it, and the item as the service holds it.
  async fn at_work(&self, id: i64, extra: Value) {
    self.peers.lock().unwrap().items.insert(id, item(id, "leased", extra));
    self
      .scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
             "state", "started_at", "prompt")
           VALUES ($1, $1, $1, 'harness', $1, 'worker', 'running', 0, 'work')"#,
        vec![id.into()],
      )
      .await;
  }

  async fn names(&self, id: i64, paths: &[&str]) {
    let files = paths
      .iter()
      .map(|path| PlannedChange {
        repository: "web".to_owned(),
        path: (*path).to_owned(),
      })
      .collect();

    same_files::declared(self.scratch.db(), id, files).await.unwrap();
  }

  async fn gate(&self, job: i64) -> bool {
    let record = StageWait {
      job,
      item: job,
      key: "implementation".to_owned(),
      ..Default::default()
    };

    same_files::stage_gate(&self.ground, record).await.unwrap()
  }

  async fn waits_for(&self, job: i64) -> Option<Vec<i64>> {
    stage_waits::read(self.scratch.db(), job, "implementation")
      .await
      .unwrap()
      .and_then(|wait| wait.files.map(|files| files.iter().map(|file| file.item).collect()))
  }

  fn merged(&self, id: i64) {
    let mut held = self.peers.lock().unwrap();
    let kept = held.items.get_mut(&id).unwrap();

    kept["state"] = json!("done");
    kept["labels"]["change-merged"] = json!("1");
  }

  async fn pass(&self) {
    same_files::pass(&self.ground).await.unwrap();
  }
}

// The job that began goes first, whatever its place in the queue; a shared lock file is no shared file, and the
// merge lets the waiting job go.
#[tokio::test]
async fn a_job_waits_for_the_one_that_began_until_it_is_merged() {
  let world = world().await;

  world.at_work(1, json!({ "priority": 0 })).await;
  world.at_work(2, json!({ "priority": 9 })).await;
  world.at_work(3, json!({ "priority": 0 })).await;
  world.names(2, &["src/a.rs", "Cargo.lock"]).await;
  world.names(1, &["src/a.rs"]).await;
  world.names(3, &["web/Cargo.lock"]).await;

  assert!(!world.gate(2).await, "nothing began before it");
  assert!(world.gate(1).await);
  assert_eq!(world.waits_for(1).await, Some(vec![2]));
  assert!(!world.gate(3).await, "a lock file holds nothing");

  world.pass().await;
  assert_eq!(world.waits_for(1).await, Some(vec![2]));

  world.merged(2);
  world.pass().await;

  assert_eq!(
    world.waits_for(1).await,
    Some(vec![]),
    "freed, its checkouts still to be brought forward"
  );
  assert!(same_files::changes(world.scratch.db(), 1).await.unwrap().unwrap().begun_at.is_some());
}

// Two jobs waiting on one third: its merge releases the one that stands first, and the other waits for that one.
#[tokio::test]
async fn one_of_two_waiting_jobs_is_released_at_a_time() {
  let world = world().await;

  for (id, priority) in [(1, 0), (2, 5), (3, 0)] {
    world.at_work(id, json!({ "priority": priority })).await;
    world.names(id, &["src/a.rs"]).await;
  }

  assert!(!world.gate(3).await);
  assert!(world.gate(1).await);
  assert!(world.gate(2).await);

  world.merged(3);
  world.pass().await;

  assert_eq!(world.waits_for(1).await, Some(vec![]));
  assert_eq!(world.waits_for(2).await, Some(vec![1]));
}

// A job never waits for one that waits for it, one that stopped holds nobody, and one labelled to start now waits
// for nothing.
#[tokio::test]
async fn no_wait_runs_in_a_circle_past_a_stopped_job_or_on_an_urgent_one() {
  let world = world().await;

  world.at_work(1, json!({})).await;
  world.at_work(2, json!({ "labels": { "merge-after": "#1" } })).await;
  world.at_work(3, json!({ "labels": { "start-now": "true" } })).await;
  world.at_work(4, json!({})).await;

  for id in [1, 2, 3, 4] {
    world.names(id, &["src/a.rs"]).await;
  }

  assert!(!world.gate(2).await);
  assert!(!world.gate(1).await, "the one that began waits for this one's merge");
  assert!(!world.gate(3).await, "labelled to start now");

  world
    .scratch
    .run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" IN (1, 2, 3)"#, vec![])
    .await;

  assert!(!world.gate(4).await, "a stopped job with no merge under way holds nothing");
}

// An item planned from another's investigation is compared by that one's files, and is not launched before the
// earlier job merged.
#[tokio::test]
async fn a_planned_launch_is_held_until_the_earlier_job_merged() {
  let world = world().await;
  let planned = item(5, "open", json!({ "labels": { "plan-from": "#4" } }));

  world.at_work(1, json!({})).await;
  world.names(1, &["src/a.rs"]).await;
  world.names(4, &["src/a.rs"]).await;
  world.peers.lock().unwrap().items.insert(5, planned.clone());
  assert!(!world.gate(1).await);

  let held = same_files::launch_gate(&world.ground, &planned).await.unwrap().err().expect("held");

  assert_eq!(held.iter().map(|file| file.item).collect::<Vec<_>>(), [1]);
  world.pass().await;
  assert!(same_files::launches(world.scratch.db()).await.unwrap().contains_key(&5));

  world.merged(1);
  world.pass().await;

  assert!(same_files::launches(world.scratch.db()).await.unwrap().is_empty());
  assert!(same_files::launch_gate(&world.ground, &planned).await.unwrap().is_ok());
}

// The checkouts of a job that waited are brought to their remote's main, and the testbed is told the checkouts of
// the job another waits for, and nothing once that one merged.
#[tokio::test]
async fn a_waited_for_job_is_told_to_the_testbed_and_a_freed_one_starts_on_main() {
  let scratch = Scratch::new().await;
  let (peers, mut vars) = stand().await;
  let home = tempfile::tempdir().unwrap();
  let root = home.path();
  let (origin, author, checkout) = (root.join("origin.git"), root.join("author"), root.join("web"));

  repository_of_one_commit(&author);
  git(&["clone", "-q", "--bare", &at(&author), &at(&origin)]);
  git(&["clone", "-q", &at(&origin), &at(&checkout)]);
  git_in(&author, &["commit", "-q", "--allow-empty", "-m", "the earlier job's change"]);
  git_in(&author, &["push", "-q", &at(&origin), "main"]);

  let asked = root.join("asked");
  let program = root.join("bmo-testbed");

  std::fs::write(&program, format!("#!/bin/sh\necho \"$@\" >> '{}'\n", asked.display())).unwrap();
  std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
  vars.insert("PATH".to_owned(), at(root));
  crate::support::grounds::standalone(&root.join("data"));

  let ground = Arc::new(seeded_with(scratch.db(), root, &vars).await);
  let world = World {
    scratch,
    peers,
    ground,
    _home: home,
  };
  let db = world.scratch.db();

  repository(db, "web", &at(&checkout), &[]).await;
  world.at_work(1, json!({})).await;
  world.at_work(2, json!({ "labels": { "merge-after": "#1" } })).await;
  world.peers.lock().unwrap().items.get_mut(&2).unwrap()["state"] = json!("open");
  world
    .scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (1, 1, 'harness', 'web', 'running', 0, 0)"#,
      vec![],
    )
    .await;

  agency_jobs::ahead::pass(&world.ground).await.unwrap();

  let told = std::fs::read_to_string(&asked).unwrap();

  assert_eq!(told, format!("ahead --checkout {}\n", at(&checkout)));

  world.merged(1);
  agency_jobs::ahead::pass(&world.ground).await.unwrap();
  assert!(std::fs::read_to_string(&asked).unwrap().ends_with("\nahead\n"), "the set is told empty");

  assert!(agency_jobs::job_review::brought_to_main(db, 1, 1).await.is_empty());
  assert_eq!(
    git_in(&checkout, &["rev-parse", "HEAD"]),
    git_in(&author, &["rev-parse", "HEAD"]),
    "the checkout stands on the remote's main"
  );
}
