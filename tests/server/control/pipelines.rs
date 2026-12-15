//! The job pipelines' routes (docs/api.md, 「Pipelines」): defined, read by version, written as a next version and
//! removed, with every refusal naming the node or the edge and why, and the default one named.

use agency_jobs::pipeline_graph::default;
use agency_jobs::pipeline_store::install_default;
use agency_server::now_ms;
use policy::job_review::{Condition, Edge, JOB_REVIEW, Node, Pipeline};
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::server::pipeline_graph::forked;
use crate::support::access::{TOKEN, front, ground};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

const SCOUT: &str = "investigation";
const CODER: &str = "implementation";
const VERIFIER: &str = "verification";

async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

async fn stood() -> (Scratch, u16) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (served, stub) = ground(&scratch, home.path()).await;

  install_default(&served.db).await.unwrap();

  let port = front(served).await;

  // Kept for the test's life: the home holds the ground's machine and the relations stand-in.
  std::mem::forget(home);
  std::mem::forget(stub);

  (scratch, port)
}

fn definition(pipeline: &Pipeline) -> Value {
  json!({ "node": pipeline.node, "edge": pipeline.edge })
}

fn created(name: &str, pipeline: &Pipeline) -> Value {
  let mut body = definition(pipeline);

  body["name"] = json!(name);
  body
}

fn code(answer: &Value) -> Option<&str> {
  answer["code"].as_str()
}

fn node_words(record: &Value, key: &str) -> String {
  record["node"]
    .as_array()
    .unwrap()
    .iter()
    .find(|node| node["key"] == key)
    .map(|node| node["instruction"].as_str().unwrap().to_owned())
    .unwrap()
}

fn worded(pipeline: &Pipeline, words: &str) -> Pipeline {
  let mut pipeline = pipeline.clone();

  pipeline
    .node
    .iter_mut()
    .filter(|node| node.key == SCOUT)
    .for_each(|node| node.instruction = words.to_owned());
  pipeline
}

fn plain(key: &str) -> Node {
  let mut node = default().find(SCOUT).unwrap().clone();

  node.key = key.to_owned();
  node
}

fn always(from: &str, to: &str, when: Condition, max: Option<i64>) -> Edge {
  Edge {
    from: from.to_owned(),
    to: to.to_owned(),
    when,
    max,
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pipeline_is_defined_read_by_version_changed_and_removed_with_its_versions_kept() {
  let (_scratch, port) = stood().await;
  let first = default().as_ref().clone();

  let (status, listed) = call(port, reqwest::Method::GET, "/pipelines", None).await;

  assert_eq!(status, 200, "{listed}");
  assert_eq!(listed["default"], JOB_REVIEW.pipeline.name);
  assert_eq!(
    listed["pipelines"],
    json!([{
      "name": JOB_REVIEW.pipeline.name,
      "version": 1,
      "default": true,
      "writtenBy": "install",
      "writtenAt": listed["pipelines"][0]["writtenAt"],
    }])
  );

  let (status, made) =
    call(port, reqwest::Method::POST, "/pipelines", Some(created("Api crud test", &first))).await;

  assert_eq!(status, 201, "{made}");
  assert_eq!(
    (made["name"].as_str(), made["version"].as_i64(), made["default"].as_bool()),
    (Some("Api crud test"), Some(1), Some(false))
  );
  assert_eq!(made["versions"].as_array().unwrap().len(), 1);
  assert_eq!(made["versions"][0]["writtenBy"], "control");
  assert_eq!(made["node"].as_array().unwrap().len(), first.node.len());
  assert_eq!(made["edge"].as_array().unwrap().len(), first.edge.len());

  let (status, again) =
    call(port, reqwest::Method::POST, "/pipelines", Some(created("Api crud test", &first))).await;

  assert_eq!((status, code(&again)), (409, Some("pipeline-exists")), "{again}");

  let later = worded(&first, "Investigate it the second way.");
  let (status, changed) =
    call(port, reqwest::Method::PUT, "/pipelines/Api%20crud%20test", Some(definition(&later))).await;

  assert_eq!(status, 200, "{changed}");
  assert_eq!(changed["version"], 2);
  assert_eq!(changed["versions"].as_array().unwrap().len(), 2);

  let (_, latest) = call(port, reqwest::Method::GET, "/pipelines/Api%20crud%20test", None).await;
  let (_, oldest) = call(port, reqwest::Method::GET, "/pipelines/Api%20crud%20test?version=1", None).await;

  assert_eq!(latest["version"], 2);
  assert_eq!(node_words(&latest, SCOUT), "Investigate it the second way.");
  assert_eq!(oldest["version"], 1);
  assert_eq!(node_words(&oldest, SCOUT), first.find(SCOUT).unwrap().instruction);
  assert_eq!(oldest["versions"], latest["versions"]);

  for path in ["/pipelines/Api%20crud%20test?version=9", "/pipelines/Nobody%20Made%20This"] {
    let (status, missing) = call(port, reqwest::Method::GET, path, None).await;

    assert_eq!((status, code(&missing)), (404, Some("no-pipeline")), "{path}: {missing}");
  }

  let (status, missing) =
    call(port, reqwest::Method::PUT, "/pipelines/Nobody%20Made%20This", Some(definition(&later))).await;

  assert_eq!((status, code(&missing)), (404, Some("no-pipeline")), "{missing}");

  let (status, _) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20crud%20test", None).await;

  assert_eq!(status, 204);

  let (status, gone) = call(port, reqwest::Method::GET, "/pipelines/Api%20crud%20test", None).await;
  let (_, listed) = call(port, reqwest::Method::GET, "/pipelines", None).await;

  assert_eq!((status, code(&gone)), (404, Some("no-pipeline")), "{gone}");
  assert_eq!(listed["pipelines"].as_array().unwrap().len(), 1, "{listed}");

  let (status, again) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20crud%20test", None).await;

  assert_eq!((status, code(&again)), (404, Some("no-pipeline")), "{again}");

  let (status, remade) =
    call(port, reqwest::Method::POST, "/pipelines", Some(created("Api crud test", &first))).await;

  assert_eq!(status, 201, "{remade}");
  assert_eq!(remade["version"], 3, "a removed pipeline's numbers are not used again");
  assert_eq!(remade["versions"].as_array().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_definition_that_cannot_be_run_is_refused_naming_its_node_or_edge_and_nothing_is_written() {
  let (_scratch, port) = stood().await;
  let broken: [(&str, &str, Pipeline, &[&str]); 6] = [
    (
      "two starts",
      "Api two starts",
      {
        let mut pipeline = default().as_ref().clone();

        pipeline.node.push(plain("second"));
        pipeline
      },
      &["investigation, second"],
    ),
    (
      "a loop with no most",
      "Api open loop",
      {
        let mut pipeline = default().as_ref().clone();

        pipeline.node.push(plain("release"));
        pipeline.edge.extend([
          always(VERIFIER, "release", Condition::Pass, None),
          always("release", CODER, Condition::Always, None),
        ]);
        pipeline
      },
      &["a loop with no most", "release -> implementation"],
    ),
    (
      "a join short of a branch",
      "Api short join",
      {
        let mut pipeline = forked();

        pipeline.edge.retain(|edge| !(edge.from == "review_b" && edge.to == "join"));
        pipeline
      },
      &["join"],
    ),
    (
      "a committing node in parallel",
      "Api parallel commits",
      {
        let mut pipeline = forked();

        pipeline
          .node
          .iter_mut()
          .filter(|node| node.key == "review_b")
          .for_each(|node| node.commits = true);
        pipeline
      },
      &["only nodes that commit nothing run in parallel"],
    ),
    (
      "a role nobody holds",
      "Api no role",
      {
        let mut pipeline = default().as_ref().clone();

        pipeline
          .node
          .iter_mut()
          .filter(|node| node.key == SCOUT)
          .for_each(|node| node.agent = "no-such-role".into());
        pipeline
      },
      &["investigation", "no-such-role"],
    ),
    (
      "an agent nobody holds",
      "Api no agent",
      {
        let mut pipeline = default().as_ref().clone();

        pipeline
          .node
          .iter_mut()
          .filter(|node| node.key == CODER)
          .for_each(|node| node.seat = Some("Nobody".into()));
        pipeline
      },
      &["implementation", "Nobody"],
    ),
  ];

  for (why, name, pipeline, said) in broken {
    let (status, refused) =
      call(port, reqwest::Method::POST, "/pipelines", Some(created(name, &pipeline))).await;

    assert_eq!((status, code(&refused)), (400, Some("pipeline-invalid")), "{why}: {refused}");

    let error = refused["error"].as_str().unwrap();

    assert!(error.contains(name), "{why}: {error}");

    for part in said {
      assert!(error.contains(part), "{why} should say {part}: {error}");
    }

    let (status, held) =
      call(port, reqwest::Method::GET, &format!("/pipelines/{}", name.replace(' ', "%20")), None).await;

    assert_eq!((status, code(&held)), (404, Some("no-pipeline")), "{why}: refused, yet written: {held}");
  }

  let (status, made) = call(
    port,
    reqwest::Method::POST,
    "/pipelines",
    Some(created("Api to break", default().as_ref())),
  )
  .await;

  assert_eq!(status, 201, "{made}");

  let mut open = default().as_ref().clone();

  open.node.push(plain("release"));
  open.edge.extend([
    always(VERIFIER, "release", Condition::Pass, None),
    always("release", CODER, Condition::Always, None),
  ]);

  let (status, refused) =
    call(port, reqwest::Method::PUT, "/pipelines/Api%20to%20break", Some(definition(&open))).await;

  assert_eq!((status, code(&refused)), (400, Some("pipeline-invalid")), "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("release -> implementation"), "{refused}");

  let (_, held) = call(port, reqwest::Method::GET, "/pipelines/Api%20to%20break", None).await;

  assert_eq!(held["version"], 1, "a refused change writes no version");

  for (why, body) in [
    (
      "a node no kind",
      json!({ "name": "Api odd", "node": [{ "key": "a", "name": "A", "kind": "dance" }], "edge": [] }),
    ),
    ("an unknown field", json!({ "name": "Api odd", "node": [], "edge": [], "extra": true })),
  ] {
    let (status, refused) = call(port, reqwest::Method::POST, "/pipelines", Some(body)).await;

    assert_eq!(status, 400, "{why}: {refused}");
  }

  let (status, refused) =
    call(port, reqwest::Method::POST, "/pipelines", Some(created("a/b", default().as_ref()))).await;

  assert_eq!((status, code(&refused)), (400, Some("pipeline-invalid")), "{refused}");
}

async fn unfinished_job(db: &DatabaseConnection, scratch: &Scratch, pipeline: &str) {
  let now = now_ms();

  repository(db, "worker-pl", "/checkouts/worker-pl", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (5, 55, 'harness', 'worker-pl', 'running', $1, $1)"#,
      vec![now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "role", "review_nodes")
         VALUES (5, 55, 0, 'harness', 5, 'worker-pl', 'running', $1, 'work', 'coder', $2)"#,
      vec![
        now.into(),
        json!({ "pipeline": pipeline, "version": 1, "nodes": {} }).to_string().into(),
      ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_pipeline_is_not_removed_nor_one_an_unfinished_job_runs_on() {
  let (scratch, port) = stood().await;
  let first = default().as_ref().clone();

  for name in ["Api other", "Api used"] {
    let (status, made) = call(port, reqwest::Method::POST, "/pipelines", Some(created(name, &first))).await;

    assert_eq!(status, 201, "{made}");
  }

  let (status, refused) = call(
    port,
    reqwest::Method::DELETE,
    &format!("/pipelines/{}", JOB_REVIEW.pipeline.name.replace(' ', "%20")),
    None,
  )
  .await;

  assert_eq!((status, code(&refused)), (409, Some("default-pipeline")), "{refused}");

  let (status, refused) =
    call(port, reqwest::Method::PUT, "/pipeline-default", Some(json!({ "name": "Api nobody" }))).await;

  assert_eq!((status, code(&refused)), (404, Some("no-pipeline")), "{refused}");

  let (status, named) =
    call(port, reqwest::Method::PUT, "/pipeline-default", Some(json!({ "name": "Api other" }))).await;
  let (_, listed) = call(port, reqwest::Method::GET, "/pipelines", None).await;
  let defaults: Vec<&str> = listed["pipelines"]
    .as_array()
    .unwrap()
    .iter()
    .filter(|held| held["default"] == true)
    .map(|held| held["name"].as_str().unwrap())
    .collect();

  assert_eq!((status, &named["name"]), (200, &json!("Api other")), "{named}");
  assert_eq!(listed["default"], "Api other");
  assert_eq!(defaults, ["Api other"]);

  let (status, refused) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20other", None).await;

  assert_eq!((status, code(&refused)), (409, Some("default-pipeline")), "{refused}");

  unfinished_job(scratch.db(), &scratch, "Api used").await;

  let (status, refused) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20used", None).await;

  assert_eq!((status, code(&refused)), (409, Some("pipeline-in-use")), "{refused}");

  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 5"#, vec![]).await;

  let (status, _) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20used", None).await;

  assert_eq!(status, 204);

  let (status, _) = call(
    port,
    reqwest::Method::PUT,
    "/pipeline-default",
    Some(json!({ "name": JOB_REVIEW.pipeline.name })),
  )
  .await;
  let (status_other, _) = call(port, reqwest::Method::DELETE, "/pipelines/Api%20other", None).await;

  assert_eq!((status, status_other), (200, 204));
}
