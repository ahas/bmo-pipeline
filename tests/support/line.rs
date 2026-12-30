//! A `bmo-testbed` on a ground's `PATH` whose `status` answers the lanes a test wrote, so a launch reads a line of
//! the test's own.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use agency_server::places::Ground;
use sea_orm::DatabaseConnection;
use serde_json::json;

use super::grounds::{seeded_with, standalone};

pub struct TestLine(tempfile::TempDir);

impl TestLine {
  pub fn new() -> Self {
    let bin = tempfile::tempdir().unwrap();
    let program = bin.path().join("bmo-testbed");
    let status = bin.path().join("status.json");

    std::fs::write(&program, format!("#!/bin/sh\nexec /bin/cat '{}'\n", status.display())).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();

    TestLine(bin)
  }

  pub fn stands(&self, waiting: usize, running: usize) {
    let runs = |count: usize| vec![json!({}); count];
    let status = json!({
      "queues": { "items": [{ "holders": runs(running), "waiting": runs(waiting), "placed": [] }] },
    });

    std::fs::write(self.0.path().join("status.json"), status.to_string()).unwrap();
  }

  pub fn unreadable(&self) {
    std::fs::remove_file(self.0.path().join("status.json")).unwrap();
  }

  /// A seeded ground that finds this testbed.
  pub async fn ground(&self, db: &DatabaseConnection, home: &Path) -> Arc<Ground> {
    let path = self.0.path().to_string_lossy().into_owned();

    standalone(&home.join("data"));

    Arc::new(seeded_with(db, home, &BTreeMap::from([("PATH".to_owned(), path)])).await)
  }
}
