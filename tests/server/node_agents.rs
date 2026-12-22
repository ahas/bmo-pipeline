//! The agents a pipeline's nodes declare: registered with agency as the pipeline's own on `stand`, changed under
//! the same name where the node's definition changed, and removed with their seats where the node or the pipeline
//! goes.

use agency_jobs::node_agents::{SERVICE, declaration_name, seat_of};
use agency_jobs::pipeline_graph::remove;
use agency_server::control::declarations;
use agency_server::places::Ground;
use agency_server::role_agents::{self, RoleAgent};
use policy::job_review::{NodeAgent, Pipeline};

use crate::server::control::node_stages::stand;
use crate::support::access;
use crate::support::grounds::openrouter_road;
use crate::support::scratch::Scratch;

const CODER: &str = "implementation";
const ACCOUNT: i64 = 7;

fn declared(pipeline: &str, prompt: &str, provider: &str, model: &str) -> Pipeline {
  let mut graph = agency_jobs::pipeline_graph::default().as_ref().clone();

  graph.name = pipeline.to_owned();
  graph.node.iter_mut().filter(|node| node.key == CODER).for_each(|node| {
    node.declare = Some(NodeAgent {
      prompt: prompt.to_owned(),
      provider: provider.to_owned(),
      model: model.to_owned(),
      effort: Some("low".to_owned()),
    });
  });

  graph
}

fn name_of(graph: &Pipeline) -> String {
  declaration_name(&graph.name, graph.find(CODER).unwrap())
}

async fn held(ground: &Ground, name: &str) -> Option<RoleAgent> {
  role_agents::named(&ground.db, name).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_node_is_registered_changed_under_its_name_and_removed_with_its_seat() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();

  let (ground, _stub) = access::ground(&scratch, home.path()).await;

  openrouter_road(home.path(), &[("or-large", "vendor/large", Some(false))]);

  let first = declared("Declaring test", "Work in small steps.", "deepseek", "deepseek-flash");
  let name = name_of(&first);

  stand(&ground, first.clone()).await.unwrap();

  let made = held(&ground, &name).await.expect("standing the pipeline declares the node's agent");

  assert_eq!(
    (
      made.declared,
      made.declared_by.as_deref(),
      made.role.as_str(),
      made.owner_unit,
      made.owner_account
    ),
    (true, Some(SERVICE), "coder", None, None)
  );
  assert_eq!(
    (
      made.provider.as_deref(),
      made.model.as_deref(),
      made.effort.as_deref(),
      made.prompt.as_deref()
    ),
    (Some("deepseek"), Some("deepseek-flash"), Some("low"), Some("Work in small steps."))
  );
  assert_eq!(made.label.as_deref(), Some("Declaring test / Implementation"));

  let node = first.find(CODER).unwrap();
  let seat = seat_of(&ground, &first.name, node, Some(ACCOUNT)).await.unwrap().unwrap();

  assert_eq!(seat, format!("{name}-u{ACCOUNT}"));
  assert_eq!(seat_of(&ground, &first.name, node, Some(ACCOUNT)).await, Ok(Some(seat.clone())));

  let given = held(&ground, &seat).await.unwrap();

  assert_eq!(
    (
      given.declared_from.as_deref(),
      given.owner_account,
      given.place.as_deref(),
      given.model.as_deref()
    ),
    (Some(name.as_str()), Some(ACCOUNT), None, Some("deepseek-flash"))
  );

  let others = first.find("investigation").unwrap();

  assert_eq!(seat_of(&ground, &first.name, others, Some(ACCOUNT)).await, Ok(None));

  // A changed definition keeps the declaration's name and reaches the seat given of it.
  let second = declared("Declaring test", "Work in large steps.", "openrouter", "or-large");

  assert_eq!(name_of(&second), name);
  stand(&ground, second).await.unwrap();

  let changed = held(&ground, &name).await.unwrap();

  assert_eq!(
    (changed.model.as_deref(), changed.prompt.as_deref()),
    (Some("or-large"), Some("Work in large steps."))
  );
  assert_eq!(
    role_agents::service_declarations(&ground.db, SERVICE).await.unwrap().len(),
    1,
    "the same declaration is changed, none is added"
  );

  let reached = held(&ground, &seat).await.unwrap();

  assert_eq!(
    (reached.model.as_deref(), reached.prompt.as_deref()),
    (Some("or-large"), Some("Work in large steps."))
  );

  // Another pipeline's declaration stands apart from the first's.
  let other = declared("Declaring other", "Work.", "deepseek", "deepseek-flash");

  stand(&ground, other.clone()).await.unwrap();
  assert_eq!(role_agents::service_declarations(&ground.db, SERVICE).await.unwrap().len(), 2);

  // A node that declares none any more takes its declaration and seat with it.
  let mut bare = first.clone();

  bare.node.iter_mut().for_each(|node| node.declare = None);
  stand(&ground, bare).await.unwrap();
  assert!(held(&ground, &name).await.is_none() && held(&ground, &seat).await.is_none());
  assert!(held(&ground, &name_of(&other)).await.is_some(), "only this pipeline's rows go");

  // A pipeline taken off takes its declarations and their seats with it.
  let other_seat = seat_of(&ground, &other.name, other.find(CODER).unwrap(), None).await.unwrap().unwrap();

  assert_eq!(other_seat, format!("{}-p", name_of(&other)));
  assert!(held(&ground, &other_seat).await.is_some());
  remove(&ground, &other.name).await.unwrap();
  assert!(held(&ground, &name_of(&other)).await.is_none() && held(&ground, &other_seat).await.is_none());
  assert!(role_agents::service_declarations(&ground.db, SERVICE).await.unwrap().is_empty());

  let refused = declarations::remove_service(&ground, &name).await.unwrap_err();

  assert_eq!(refused.status, axum::http::StatusCode::NOT_FOUND);
}
