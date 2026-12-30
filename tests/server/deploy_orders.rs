//! How an item's `deploy-order` label reads: which of its orders still hold, and which parts name none.

use std::path::Path;

use agency_jobs::deploy_orders::{Order, Standing, standing};
use serde_json::{Value, json};

use crate::server::watches::goal_waits::deploying;
use crate::support::peers::item;

fn ordered(label: &str, record: &[(&str, &str)], live: &str) -> Value {
  let record: Vec<Value> = record
    .iter()
    .map(|(repository, phase)| json!({ "repository": repository, "phase": phase, "commit": "aaaa1111" }))
    .collect();

  item(
    81,
    "leased",
    json!({ "labels": { "deploy-order": label, "live-repositories": live }, "closeRecord": record }),
  )
}

#[test]
fn an_order_holds_while_its_first_repository_has_an_entry_or_was_never_seen_live() {
  let (_folder, checkouts) = deploying(&["bmo-web", "drive"]);
  let waiting = [("drive".to_owned(), "aaaa1111".to_owned())];
  let held =
    |item: &Value, lived: &[String]| standing(item, &waiting, lived, &checkouts, Path::new("/nonexistent"));
  let holds = Standing {
    orders: vec![Order {
      first: "bmo-web".to_owned(),
      then: "drive".to_owned(),
    }],
    unreadable: vec![],
  };
  let drive = ("drive", "waiting-batch");

  assert_eq!(held(&ordered("web>drive", &[("web", "open"), drive], "web"), &[]), holds);
  assert_eq!(held(&ordered("web>drive", &[drive], ""), &[]), holds, "no entry, never seen live");
  assert_eq!(held(&ordered("web>drive", &[drive], "web"), &[]), Standing::default());
  assert_eq!(
    held(&ordered("web>drive", &[("web", "waiting-batch"), drive], ""), &["bmo-web".to_owned()]),
    Standing::default(),
    "read live now"
  );

  std::fs::remove_file(checkouts["bmo-web"].join("testbed.toml")).unwrap();
  assert_eq!(
    held(&ordered("web>drive", &[drive], ""), &[]),
    Standing::default(),
    "a repository nothing deploys is live at its merge"
  );
}

#[test]
fn a_part_that_is_no_pair_of_two_repositories_here_is_unreadable() {
  let (_folder, checkouts) = deploying(&["web", "drive"]);
  let item = ordered("web, web>web,bmo-web>web,web>lost,web>drive>web", &[], "");
  let read = standing(&item, &[], &[], &checkouts, Path::new("/nonexistent"));

  assert_eq!(read.unreadable, ["web", "web>web", "bmo-web>web", "web>lost", "web>drive>web"]);
}
