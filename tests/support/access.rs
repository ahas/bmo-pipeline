//! `agency-testing`'s fronts, their seeded grounds standing with no work check, and its call as a holder.

use std::sync::Arc;

use agency_server::places::Ground;
use agency_testing::grounds::clear_work_checks;
use agency_testing::relations::Stub;

use super::scratch::Scratch;

pub use agency_testing::access::call_as_holder as call;
pub use agency_testing::access::*;

pub async fn ground(scratch: &Scratch, home: &std::path::Path) -> (Arc<Ground>, Stub) {
  let stood = agency_testing::access::ground(scratch, home).await;

  clear_work_checks(scratch.db()).await;
  stood
}

pub async fn seeded_front(scratch: &Scratch, home: &std::path::Path) -> u16 {
  let port = agency_testing::access::seeded_front(scratch, home).await;

  clear_work_checks(scratch.db()).await;
  port
}

pub async fn granted(scratch: &Scratch, home: &std::path::Path) -> (u16, Stub) {
  let stood = agency_testing::access::granted(scratch, home).await;

  clear_work_checks(scratch.db()).await;
  stood
}
