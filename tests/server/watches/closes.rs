//! Where an item's closes stand (the job service's docs/api.md, 「Where its closes stand」): the record the item
//! carries is read in its own order, an entry naming no repository stands for the repository a one-repository
//! change was closed in, only a `waiting-batch` entry leaves a commit waiting, and a repository's two names —
//! with a leading `bmo-` and without it — are one repository wherever a name is read.

use std::collections::BTreeMap;
use std::path::PathBuf;

use agency_jobs::watches::closes::{
  Close, canonical_item, canonical_repository, entry, of, same_name, waiting_in,
};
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

#[test]
fn a_repository_s_two_names_are_one_entry_whichever_name_asks() {
  assert!(same_name("bmo-web", "web") && same_name("web", "bmo-web"));
  assert!(same_name(" bmo-web ", "web"), "the ends are trimmed before the names are compared");
  assert!(same_name("bmo-web", "bmo-web"));
  assert!(!same_name("bmo-bmo-web", "bmo-web"), "only one leading bmo- comes off");
  assert!(!same_name("web", "drive"), "two repositories are never one");

  let old = of(&json!({
    "closeRecord": [{ "repository": "web", "phase": "waiting-batch", "commit": "aaa" }],
  }));

  assert_eq!(
    waiting_in(&old, "bmo-web"),
    Some("aaa"),
    "the entry written under the old name answers for the declared one"
  );
  assert!(entry(&old, "bmo-web").is_some_and(Close::awaits));

  let declared = of(&json!({
    "closeRecord": [{ "repository": "bmo-web", "phase": "waiting-batch", "commit": "aaa" }],
  }));

  assert_eq!(
    waiting_in(&declared, "web"),
    Some("aaa"),
    "the entry written under the declared name answers for the old one"
  );
  assert!(entry(&old, "bmo-mail").is_none(), "no other repository is the same under either name");
}

#[test]
fn a_record_written_under_the_old_name_reads_under_the_name_the_checkouts_give() {
  let checkouts: BTreeMap<String, PathBuf> =
    [("bmo-agency".to_owned(), PathBuf::from("/checkouts/bmo-agency"))].into();

  assert_eq!(canonical_repository(&checkouts, "agency"), "bmo-agency");
  assert_eq!(canonical_repository(&checkouts, "bmo-agency"), "bmo-agency");
  assert_eq!(
    canonical_repository(&checkouts, "lost"),
    "lost",
    "a repository with no checkout here keeps the name its record gave"
  );

  let item = json!({
    "closeRecord": [
      { "repository": "agency", "phase": "waiting-batch", "commit": "aaa" },
      { "repository": "lost", "phase": "open", "commit": null },
      { "repository": null, "phase": "testing", "commit": null },
    ],
  });
  let named = canonical_item(&item, &checkouts);

  assert_eq!(
    named["closeRecord"],
    json!([
      { "repository": "bmo-agency", "phase": "waiting-batch", "commit": "aaa" },
      { "repository": "lost", "phase": "open", "commit": null },
      { "repository": null, "phase": "testing", "commit": null },
    ]),
    "the entry whose repository stands in a checkout takes its declared name; the rest stand as they were"
  );
  assert_eq!(item["closeRecord"][0]["repository"], "agency", "the item read is left as it was");
}
