//! What finished items left in the workbenches, swept: with the job service unreadable, only an empty workbench
//! no agent's row names goes; with it read, every scratch folder and database of an item neither agency nor the
//! job service holds open goes, a finished item's whose close still waits for its batch deployment among them,
//! while an open item's, one whose job keeps its lease, a folder named for no item and what stands beside the
//! items stay; and a look with nothing changed acts on nothing. The
//! items' databases are a stand-in's, since the suite's cluster may be the machine's own; the store's cluster is
//! asked only of a database of the test's own.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::support::grounds::deployment;
use agency_jobs::places::item_sweep::{ItemDatabases, StoreCluster, Sweep};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::places::Ground;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use harness_providers::Machine;
use policy::job_prompt::JOB_PROMPT;
use serde_json::json;
use server_base::Refusal;

use crate::support::peers::item;
use crate::support::scratch::Scratch;

// The job service standing in: item 5 open and the rest finished, item 8 among them with its close waiting for
// the batch deployment; while `failing` is set, it answers every read 503.
async fn jobs(
  State(failing): State<Arc<AtomicBool>>,
  Query(query): Query<HashMap<String, String>>,
) -> Response {
  if failing.load(Ordering::SeqCst) {
    return StatusCode::SERVICE_UNAVAILABLE.into_response();
  }

  let items = match query.get("state") {
    Some(states) if states.split(',').any(|state| state == "open") => vec![item(5, "open", json!({}))],
    Some(states) if states.split(',').any(|state| state == "done") => vec![item(
      8,
      "done",
      json!({ "closeRecord": [{ "repository": "helper", "phase": "waiting-batch", "commit": "abc" }] }),
    )],
    _ => vec![],
  };

  axum::Json(json!({ "items": items, "more": false })).into_response()
}

// Databases standing in for the cluster's: the names held, and those dropped.
struct Databases {
  held: Mutex<Vec<String>>,
  dropped: Mutex<Vec<String>>,
}

impl ItemDatabases for Databases {
  async fn list<'a>(&'a self, prefix: &'a str) -> Result<Vec<String>, Refusal> {
    Ok(
      self
        .held
        .lock()
        .unwrap()
        .iter()
        .filter(|name| name.starts_with(prefix))
        .cloned()
        .collect(),
    )
  }

  async fn drop<'a>(&'a self, name: &'a str) -> Result<(), String> {
    self.held.lock().unwrap().retain(|held| held != name);
    self.dropped.lock().unwrap().push(name.to_owned());

    Ok(())
  }
}

fn database(item: &str) -> String {
  format!("{}{item}_check", JOB_PROMPT.workbench.item_database)
}

async fn ground(scratch: &Scratch, home: &std::path::Path, job_service: &str) -> Arc<Ground> {
  let machine = Machine::with_env(
    BTreeMap::from([
      ("HOME".to_owned(), home.to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("BMO_JOB_URL".to_owned(), job_service.to_owned()),
      ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
    ]),
    home.join("data"),
  );

  store::seed::settle(scratch.db(), &deployment(&machine)).await.unwrap();

  let variables: HashMap<String, String> = HashMap::new();
  let service =
    Service::new(scratch.db().clone(), Config::read(|name| variables.get(name).cloned()).unwrap());

  Arc::new(Ground::new(&service, &machine, None))
}

#[tokio::test]
async fn a_finished_item_s_scratch_goes_once_the_open_items_are_read() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let failing = Arc::new(AtomicBool::new(true));
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().fallback(jobs).with_state(failing.clone());
  let served = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  let ground = ground(&scratch, home.path(), &address).await;
  let benches = home.path().join("data").join("workbench");
  let items = benches.join("helper").join(&JOB_PROMPT.workbench.scratch);

  crate::support::rows::repository(scratch.db(), "helper", "/checkouts/helper", &[]).await;

  // Items 7 and 12 are finished for the job service, but agency still runs a job of item 7 and item 12's ended
  // job keeps its lease; item 10's job has ended.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "token_count", "started_at", "prompt", "lease_kept")
         VALUES (7, 1, 'coder-05', 1, 'helper', 'running', 0, 0, 'p', false),
                (10, 2, 'coder-05', 2, 'helper', 'ended', 0, 0, 'p', false),
                (12, 3, 'coder-05', 3, 'helper', 'ended', 0, 0, 'p', true)"#,
      vec![],
    )
    .await;

  for folder in ["5", "6", "7", "8", "10", "12", "notes"].map(|name| items.join(name)) {
    std::fs::create_dir_all(folder).unwrap();
  }

  std::fs::create_dir_all(benches.join("helper").join("dev-data")).unwrap();
  std::fs::create_dir_all(benches.join("gone")).unwrap();
  std::fs::create_dir_all(benches.join("left")).unwrap();
  std::fs::write(benches.join("left").join("kept"), "").unwrap();

  let databases = Databases {
    held: Mutex::new(vec![database("5"), database("6"), "other_database".to_owned()]),
    dropped: Mutex::default(),
  };
  let sweep = Sweep::default();

  // The job service cannot be read: only the empty workbench no row names goes.
  assert_eq!(sweep.sweep(&ground, &databases).await.unwrap(), ["gone/"]);
  assert!(items.join("6").is_dir() && databases.dropped.lock().unwrap().is_empty());

  // The open items read: the finished items' folders and database go, the rest stays.
  failing.store(false, Ordering::SeqCst);

  let removed = sweep.sweep(&ground, &databases).await.unwrap();
  let folder = |item: &str| format!("helper/{}/{item}", JOB_PROMPT.workbench.scratch);
  let mut gone = removed.clone();

  gone.sort();
  assert_eq!(gone, [database("6"), folder("10"), folder("6"), folder("8")]);
  assert_eq!(*databases.dropped.lock().unwrap(), [database("6")]);
  assert!(["5", "7", "12", "notes"].iter().all(|name| items.join(name).is_dir()));
  assert!(["6", "8", "10"].iter().all(|name| !items.join(name).exists()));
  assert!(benches.join("helper").join("dev-data").is_dir() && benches.join("left").join("kept").exists());

  // Nothing changed since: nothing is acted on.
  std::fs::create_dir_all(items.join("11")).unwrap();
  assert!(sweep.sweep(&ground, &databases).await.unwrap().is_empty());
  assert!(items.join("11").is_dir());

  served.abort();
}

#[tokio::test]
async fn the_store_s_cluster_lists_an_item_s_database_and_drops_it() {
  let scratch = Scratch::new().await;
  // A database of the test's own, numbered apart from every item's.
  let name = database(&format!("{}", 900_000_000 + std::process::id()));
  let cluster = StoreCluster(scratch.db());

  scratch.run(&format!(r#"CREATE DATABASE "{name}""#), vec![]).await;
  assert!(cluster.list(&JOB_PROMPT.workbench.item_database).await.unwrap().contains(&name));
  cluster.drop(&name).await.unwrap();
  assert!(!cluster.list(&JOB_PROMPT.workbench.item_database).await.unwrap().contains(&name));
}
