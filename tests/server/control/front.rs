//! The boundary's routes with the pipeline's among them: each answered once and described, and the committed
//! API document the one made from them all.

use agency_server::control::{linked_routes, moved_routes, route_faults, route_name};
use agency_server::openapi::{description, openapi_json};
use serde_json::Value;

/// The document agency's repository keeps, checked out beside this one.
const COMMITTED: &str = include_str!("../../../../agency/docs/openapi.json");

#[test]
fn every_route_is_answered_once() {
  assert_eq!(route_faults(), Vec::<String>::new());
}

#[test]
fn every_route_describes_itself() {
  let undescribed: Vec<String> = linked_routes()
    .filter(|route| description(route).is_none())
    .map(|route| route_name(&route.0.method(), route.0.path()))
    .collect();

  assert_eq!(undescribed, Vec::<String>::new());
}

#[test]
fn the_committed_document_holds_the_linked_routes_and_no_other() {
  let mut linked: Vec<String> =
    moved_routes().map(|route| route_name(&route.method(), route.path())).collect();
  let document: Value = serde_json::from_str(COMMITTED).expect("the committed document is JSON");
  let mut stated: Vec<String> = document["paths"]
    .as_object()
    .expect("the document lists its paths")
    .iter()
    .flat_map(|(path, methods)| {
      let methods = methods.as_object().expect("a path lists its methods");

      methods.keys().map(move |method| format!("{} {path}", method.to_uppercase()))
    })
    .collect();

  linked.sort();
  stated.sort();

  assert_eq!(linked, stated);
}

// Written anew by `bmo-pipeline openapi` after a route of the pipeline's changes.
#[test]
fn the_document_made_from_the_routes_is_the_committed_one() {
  let made = openapi_json();
  let differs = made.lines().zip(COMMITTED.lines()).position(|(made, committed)| made != committed);

  assert_eq!(differs, None, "the first line that differs, counted from 0");
  assert_eq!(made.len(), COMMITTED.len());
}
