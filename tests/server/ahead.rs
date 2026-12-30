//! The jobs waited for told to the testbed, and a freed job's checkouts brought forward.

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use serde_json::json;

use crate::support::git::{at, git, git_in, repository_of_one_commit};
use crate::support::grounds::seeded_with;
use crate::support::peers::{item, stand};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

// The checkouts of the job another waits for are told to the testbed, the waiter's left out, and nothing once
// that one merged; the checkouts of a freed job are brought to their remote's main.
#[tokio::test]
async fn a_waited_for_job_is_told_to_the_testbed_and_a_freed_one_starts_on_main() {
  let scratch = Scratch::new().await;
  let (peers, mut vars) = stand().await;
  let home = tempfile::tempdir().unwrap();
  let root = home.path();
  let (origin, author) = (root.join("origin.git"), root.join("author"));
  let (checkout, other) = (root.join("web"), root.join("other"));

  repository_of_one_commit(&author);
  git(&["clone", "-q", "--bare", &at(&author), &at(&origin)]);
  git(&["clone", "-q", &at(&origin), &at(&checkout)]);
  git(&["clone", "-q", &at(&origin), &at(&other)]);
  git_in(&author, &["commit", "-q", "--allow-empty", "-m", "the earlier job's change"]);
  git_in(&author, &["push", "-q", &at(&origin), "main"]);

  let asked = root.join("asked");
  let program = root.join("bmo-testbed");

  std::fs::write(&program, format!("#!/bin/sh\necho \"$@\" >> '{}'\n", asked.display())).unwrap();
  std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
  vars.insert("PATH".to_owned(), at(root));
  crate::support::grounds::standalone(&root.join("data"));

  let ground = Arc::new(seeded_with(scratch.db(), root, &vars).await);
  let db = scratch.db();

  repository(db, "web", &at(&checkout), &[]).await;
  repository(db, "other", &at(&other), &[]).await;

  for (id, name, labels) in [(1, "web", json!({})), (2, "other", json!({ "merge-after": "#1" }))] {
    peers.lock().unwrap().items.insert(id, item(id, "leased", json!({ "labels": labels })));
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
             "changed_at")
           VALUES ($1, $1, 'harness', $2, 'running', 0, 0)"#,
        vec![id.into(), name.into()],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
             "state", "started_at", "prompt")
           VALUES ($1, $1, $1, 'harness', $1, $2, 'running', 0, 'work')"#,
        vec![id.into(), name.into()],
      )
      .await;
  }

  agency_jobs::ahead::pass(&ground).await.unwrap();
  assert_eq!(
    std::fs::read_to_string(&asked).unwrap(),
    format!("ahead --checkout {}\n", at(&checkout))
  );

  {
    let mut held = peers.lock().unwrap();
    let merged = held.items.get_mut(&1).unwrap();

    merged["state"] = json!("done");
    merged["labels"]["change-merged"] = json!("1");
  }

  agency_jobs::ahead::pass(&ground).await.unwrap();
  assert!(std::fs::read_to_string(&asked).unwrap().ends_with("\nahead\n"), "the set is told empty");

  assert!(agency_jobs::job_review::brought_to_main(db, 1, 1).await.is_empty());
  assert_eq!(
    git_in(&checkout, &["rev-parse", "HEAD"]),
    git_in(&author, &["rev-parse", "HEAD"]),
    "the checkout stands on the remote's main"
  );
}
