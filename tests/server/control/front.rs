//! The boundary's routes with the pipeline's among them: each answered once, and the document's whole list linked in.

use agency_server::control::{moved_routes, route_faults, route_name};

#[test]
fn every_route_is_answered_once() {
  assert_eq!(route_faults(), Vec::<String>::new());
}

#[test]
fn the_boundary_s_routes_are_linked_in() {
  let mut linked: Vec<String> =
    moved_routes().map(|route| route_name(&route.method(), route.path())).collect();
  let mut stated: Vec<String> = agency_server::openapi::OPERATIONS
    .iter()
    .map(|operation| format!("{} {}", operation.method, operation.path))
    .collect();

  linked.sort();
  stated.sort();

  assert_eq!(linked, stated);
}
