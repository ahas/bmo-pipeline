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
  let document = agency_server::openapi::openapi();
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
