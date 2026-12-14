//! Where an item's closes stand (the job service's docs/api.md, 「Where its closes stand」): the record the item
//! carries is read in its own order, an entry naming no repository stands for the repository a one-repository
//! change was closed in, and only a `waiting-batch` entry leaves a commit waiting.

use agency_jobs::watches::closes::{Close, entry, of, waiting_in};
use serde_json::json;

fn close(repository: Option<&str>, phase: &str, commit: Option<&str>) -> Close {
  Close {
    repository: repository.map(str::to_owned),
    phase: phase.to_owned(),
    commit: commit.map(str::to_owned),
  }
}

#[test]
fn the_record_is_read_in_its_own_order_and_only_a_waiting_entry_holds_a_commit() {
  let spanning = of(&json!({
    "closeRecord": [
      { "repository": "drive", "phase": "testing", "commit": null },
      { "repository": "web", "phase": "waiting-batch", "commit": "aaa" },
    ],
    "series": "s",
  }));

  assert_eq!(
    spanning,
    [close(Some("drive"), "testing", None), close(Some("web"), "waiting-batch", Some("aaa"))],
    "the record's own order, which is the order the change goes live"
  );
  assert_eq!(
    spanning.iter().filter_map(Close::waiting).collect::<Vec<_>>(),
    ["aaa"],
    "a testing close waits on nothing, and a permitted one holds no commit back"
  );
  assert_eq!(waiting_in(&spanning, "web"), Some("aaa"));
  assert_eq!(waiting_in(&spanning, "drive"), None, "its repository's entry stands testing");
  assert_eq!(waiting_in(&spanning, "mail"), None, "no other repository's entry stands for mail");
  assert!(
    entry(&spanning, "drive").is_some_and(Close::testing),
    "a repository's own entry is read by its name"
  );
  assert!(!spanning.iter().any(Close::open), "no entry of it stands permitted");
}

#[test]
fn an_entry_naming_no_repository_stands_for_the_repository_asking_only_while_none_names_one() {
  let one = of(&json!({
    "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": "bbb" }],
  }));

  assert_eq!(one, [close(None, "waiting-batch", Some("bbb"))]);
  assert_eq!(
    waiting_in(&one, "web"),
    Some("bbb"),
    "a change closed in one repository that named none"
  );

  let mixed = of(&json!({
    "closeRecord": [
      { "repository": null, "phase": "waiting-batch", "commit": "bbb" },
      { "repository": "web", "phase": "waiting-batch", "commit": "ccc" },
    ],
  }));

  assert_eq!(waiting_in(&mixed, "web"), Some("ccc"), "the entry naming the repository answers for it");
  assert_eq!(
    waiting_in(&mixed, "mail"),
    None,
    "an entry naming no repository stands for no other repository beside the named ones"
  );
}

#[test]
fn an_item_carrying_no_record_stands_at_no_close() {
  assert!(of(&json!({ "closeRecord": [], "series": "s" })).is_empty());
  assert!(of(&json!({ "series": "s" })).is_empty(), "an item that never closed carries nothing");
}
