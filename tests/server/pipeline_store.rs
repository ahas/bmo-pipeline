//! The pipelines the store keeps: written as versions, loaded at take-up, installed from the policy without
//! overwriting an edit, and refused at save where a node names a role or an agent nobody holds.

use agency_jobs::pipeline_graph::{Progress, default, named, of};
use agency_jobs::pipeline_store::{
  DEFAULT_SETTING, Failure, current, default_name, install_default, install_pipeline, load_all, save,
  validate,
};
use policy::job_review::{JOB_REVIEW, Pipeline};
use sea_orm::DatabaseConnection;
use store::{all, run};

use crate::support::access;
use crate::support::scratch::Scratch;

const SCOUT: &str = "investigation";

fn own(name: &str) -> Pipeline {
  let mut graph = JOB_REVIEW.pipeline.clone();

  graph.name = name.to_owned();
  graph
}

fn worded(graph: &Pipeline, words: &str) -> Pipeline {
  let mut graph = graph.clone();

  graph
    .node
    .iter_mut()
    .filter(|node| node.key == SCOUT)
    .for_each(|node| node.instruction = words.to_owned());
  graph
}

fn instruction(graph: &Pipeline) -> String {
  graph.find(SCOUT).unwrap().instruction.clone()
}

async fn versions(db: &DatabaseConnection, name: &str) -> Vec<(i64, String)> {
  all(
    db,
    r#"SELECT "version", "written_by" FROM "pipeline_versions" WHERE "name" = $1 ORDER BY "version""#,
    vec![name.into()],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| (row.try_get("", "version").unwrap(), row.try_get("", "written_by").unwrap()))
  .collect()
}

fn invalid(failure: Failure) -> String {
  match failure {
    Failure::Invalid(why) => why,
    Failure::Store(why) => panic!("expected a refusal of the definition, the store failed: {why}"),
  }
}

fn kept(name: &str, version: i64) -> Progress {
  Progress {
    pipeline: name.to_owned(),
    version,
    nodes: Default::default(),
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_policys_pipeline_is_written_once_and_loaded_as_it_is_run() {
  let scratch = Scratch::new().await;
  let db = scratch.db();

  install_default(db).await.unwrap();
  install_default(db).await.unwrap();

  assert_eq!(versions(db, &JOB_REVIEW.pipeline.name).await, [(1, "install".to_owned())]);
  assert!(load_all(db).await.unwrap().is_empty());

  let held = current(db, &JOB_REVIEW.pipeline.name).await.unwrap().unwrap();
  let keys = |graph: &Pipeline| graph.node.iter().map(|node| node.key.clone()).collect::<Vec<_>>();

  assert_eq!((held.version, keys(&held)), (1, keys(&JOB_REVIEW.pipeline)));
  assert_eq!(keys(&of(Some(&kept(&held.name, 1)))), keys(&default()));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_pipeline_is_the_settings_and_else_the_policys() {
  let scratch = Scratch::new().await;
  let db = scratch.db();

  assert_eq!(default_name(db).await.unwrap(), JOB_REVIEW.pipeline.name);

  agency_server::queue::settings::set(db, DEFAULT_SETTING, "Chosen").await.unwrap();

  assert_eq!(default_name(db).await.unwrap(), "Chosen");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edited_pipeline_is_not_written_over_by_the_installation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let db = &ground.db;
  let first = own("Store edit test");

  install_pipeline(db, &first).await.unwrap();

  let edited = worded(&first, "Investigate it the owner's way.");

  assert_eq!(
    save(db, &first.name, edited.node.clone(), edited.edge.clone(), "tester").await.unwrap(),
    2
  );

  install_pipeline(db, &first).await.unwrap();
  install_pipeline(db, &worded(&first, "A newer policy's words.")).await.unwrap();

  assert_eq!(versions(db, &first.name).await, [(1, "install".to_owned()), (2, "tester".to_owned())]);
  assert_eq!(
    instruction(&current(db, &first.name).await.unwrap().unwrap()),
    "Investigate it the owner's way."
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_policy_definition_is_a_new_version_where_nobody_edited() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let first = own("Store upgrade test");
  let later = worded(&first, "The policy's later words.");

  install_pipeline(db, &first).await.unwrap();
  install_pipeline(db, &later).await.unwrap();
  install_pipeline(db, &later).await.unwrap();

  assert_eq!(versions(db, &first.name).await, [(1, "install".to_owned()), (2, "install".to_owned())]);

  let held = current(db, &first.name).await.unwrap().unwrap();

  assert_eq!((held.version, instruction(&held)), (2, "The policy's later words.".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_pipeline_is_not_installed_again_and_its_number_is_not_reused() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let db = &ground.db;
  let first = own("Store removed test");

  install_pipeline(db, &first).await.unwrap();
  run(
    db,
    r#"UPDATE "pipelines" SET "removed_at" = 1 WHERE "name" = $1"#,
    vec![first.name.clone().into()],
  )
  .await
  .unwrap();
  install_pipeline(db, &worded(&first, "Words after the removal.")).await.unwrap();

  assert_eq!(versions(db, &first.name).await, [(1, "install".to_owned())]);
  assert!(current(db, &first.name).await.unwrap().is_none());

  let again = save(db, &first.name, first.node.clone(), first.edge.clone(), "tester").await.unwrap();

  assert_eq!(again, 2);
  assert_eq!(current(db, &first.name).await.unwrap().unwrap().version, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_finds_the_version_it_began_on_after_the_store_is_loaded() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let db = &ground.db;
  let first = own("Store version test");
  let later = worded(&first, "Words of the second version.");

  save(db, &first.name, first.node.clone(), first.edge.clone(), "tester").await.unwrap();
  save(db, &first.name, later.node.clone(), later.edge.clone(), "tester").await.unwrap();

  assert!(load_all(db).await.unwrap().is_empty());
  assert_eq!(instruction(&of(Some(&kept(&first.name, 1)))), instruction(&first));
  assert_eq!(instruction(&of(Some(&kept(&first.name, 2)))), "Words of the second version.");
  assert_eq!(instruction(&named(&first.name)), "Words of the second version.");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_naming_a_role_or_an_agent_nobody_holds_is_refused_by_name() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let db = &ground.db;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "label", "provider", "model", "owner_account")
         VALUES ('store-pinned', 'coder', 'The Store Pinned One', 'deepseek', 'deepseek-flash', 1)"#,
      vec![],
    )
    .await;

  validate(db, &own("Store valid test")).await.unwrap();

  let mut roleless = own("Store role test");

  roleless
    .node
    .iter_mut()
    .filter(|node| node.key == SCOUT)
    .for_each(|node| node.agent = "no-such-role".into());

  let why = invalid(validate(db, &roleless).await.unwrap_err());

  assert!(
    why.contains("Store role test") && why.contains(SCOUT) && why.contains("no-such-role"),
    "{why}"
  );
  assert!(save(db, &roleless.name, roleless.node, roleless.edge, "tester").await.is_err());
  assert!(versions(db, "Store role test").await.is_empty());

  let mut seated = own("Store seat test");

  seated
    .node
    .iter_mut()
    .filter(|node| node.key == SCOUT)
    .for_each(|node| node.seat = Some("Nobody".into()));

  let why = invalid(validate(db, &seated).await.unwrap_err());

  assert!(why.contains(SCOUT) && why.contains("Nobody"), "{why}");

  for held in ["store-pinned", "the store pinned one"] {
    seated
      .node
      .iter_mut()
      .filter(|node| node.key == SCOUT)
      .for_each(|node| node.seat = Some(held.into()));
    validate(db, &seated).await.unwrap();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_definition_that_cannot_be_run_is_refused_before_it_is_written() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let db = &ground.db;
  let mut two_starts = own("Store start test");

  two_starts.edge.retain(|edge| edge.to != "implementation");

  let why = invalid(
    save(db, &two_starts.name, two_starts.node, two_starts.edge, "tester")
      .await
      .unwrap_err(),
  );

  assert!(why.contains("Store start test"), "{why}");
  assert!(versions(db, "Store start test").await.is_empty());
}
