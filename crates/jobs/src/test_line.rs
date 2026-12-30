//! The testbed's line as a launch reads it (docs/agent-control.md, 「A launch waits for the test line」): how many
//! runs of this machine's lanes wait and how many go.

use std::collections::BTreeMap;
use std::path::Path;

use agency_server::peers::named::test_ground;
use serde_json::Value;

use crate::stage_time::{TESTBED, answered, in_lanes};

/// The runs of every lane, of every checkout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
  pub waiting: usize,
  pub running: usize,
}

/// The counts of what `status` answers.
pub fn counts(status: &Value) -> Counts {
  let (waiting, running) = in_lanes(status);

  Counts {
    waiting: waiting.len(),
    running: running.len(),
  }
}

/// The testbed on the ground's `PATH`, run from `home`; none on a test's server.
pub(crate) fn testbed(vars: &BTreeMap<String, String>, home: &Path) -> Option<tokio::process::Command> {
  if test_ground(vars) {
    return None;
  }

  let mut asked = tokio::process::Command::new(TESTBED);

  asked.current_dir(home);

  if let Some(path) = vars.get("PATH") {
    asked.env("PATH", path);
  }

  Some(asked)
}

/// This machine's line as the testbed tells it, asking no placed machine; none where it cannot be read, and none
/// on a test's server.
pub async fn read(vars: &BTreeMap<String, String>, home: &Path) -> Option<Counts> {
  let mut asked = testbed(vars, home)?;

  asked.args(["status", "--json"]).env("BMO_TESTBED_PLACED", "1");

  answered(asked).await.map(|status| counts(&status))
}
