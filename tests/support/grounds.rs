//! `agency-testing`'s grounds, the seeded ones standing with no work check: a test of the pipeline lays down its own.

use std::collections::BTreeMap;
use std::sync::Arc;

use agency_server::control::Front;
use agency_server::places::Ground;
use sea_orm::DatabaseConnection;

pub use agency_testing::grounds::*;

pub async fn seeded(db: &DatabaseConnection, home: &std::path::Path) -> Ground {
  let ground = agency_testing::grounds::seeded(db, home).await;

  clear_work_checks(db).await;
  ground
}

pub async fn seeded_with(
  db: &DatabaseConnection,
  home: &std::path::Path,
  more: &BTreeMap<String, String>,
) -> Ground {
  let ground = agency_testing::grounds::seeded_with(db, home, more).await;

  clear_work_checks(db).await;
  ground
}

pub async fn front_seeded(db: &DatabaseConnection, home: &std::path::Path) -> Arc<Front> {
  let front = agency_testing::grounds::front_seeded(db, home).await;

  clear_work_checks(db).await;
  front
}
