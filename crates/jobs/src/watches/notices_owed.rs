//! The pipeline's notices brought up to date before the outbox's sender goes through the due ones
//! (docs/agent-control.md, 「An item's change is told to its orderer」): the standing ones whose condition ended are let
//! go first, a review's check no longer due, so none is told again once it is no longer owed; then those a stop cut off
//! before their row was written are owed, a job's end, a review's check due, a job's wait. A commit waiting to go live is
//! let go by the job service's events, once its item no longer reads so.

use std::collections::BTreeMap;

use agency_server::peers::brain::Brain;
use sea_orm::DatabaseConnection;

/// One pass before the sender's. A condition that could not be read is said and lets nothing go, and owes nothing.
pub async fn pass(db: &DatabaseConnection, vars: &BTreeMap<String, String>, brain: &dyn Brain) {
  if let Err(why) = crate::job_review::checks_owed(db, vars).await {
    eprintln!("notices owed: the checks owed were not brought up to date: {why}");
  }

  if let Err(why) = crate::job_review::unowed_checks(db, vars).await {
    eprintln!("notices owed: the checks due with no row were not owed: {why}");
  }

  if let Err(why) = crate::job_notices::unowed_waits(db, vars).await {
    eprintln!("notices owed: the waits with no notice were not owed: {why}");
  }

  if let Err(why) = crate::job_end::unowed_ends(db, vars, brain).await {
    eprintln!("notices owed: the ends with no notice were not owed: {why}");
  }
}
