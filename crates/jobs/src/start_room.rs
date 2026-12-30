//! What holds a new job's start (docs/agent-control.md, 「A launch waits for room」 and 「A launch waits for the
//! test line」): the machine's room, the testbed's line and the gap between starts, and which of them a job
//! labelled to start now passes.

use agency_server::Refusal;
use agency_server::peers::machines::Machines;
use agency_server::repositories::named_by;
use agency_server::watches::machine::{launch_room, machine_limit, urgent_room};
use policy::fill_marks;
use policy::machine_room::MACHINE_ROOM;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use crate::queue::take::{CODE_LINE, CODE_ROOM};
use crate::test_line::Counts;

/// The reasons one reading holds a start on; empty where nothing does.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartRoom {
  /// The machine's, as the launcher reads its room.
  pub machine: Vec<String>,
  /// The test line's and the gap's.
  pub line: Vec<String>,
  /// The machine's memory and disk alone, which no job starts past.
  pub urgent: Vec<String>,
}

/// A start held: the code it is answered by and its reasons.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
  pub code: &'static str,
  pub reasons: String,
}

impl Held {
  /// The sentence an item's line says.
  pub fn said(&self) -> String {
    let what = match self.code {
      CODE_LINE => "the test line holds new work",
      _ => "the machine has no room for a launch",
    };

    format!("{what}: {}", self.reasons)
  }
}

impl StartRoom {
  /// What holds the start of a job, `start_now` saying whether its item is labelled to start now.
  pub fn held(&self, start_now: bool) -> Option<Held> {
    let held = |code, reasons: &[String]| {
      (!reasons.is_empty()).then(|| Held {
        code,
        reasons: reasons.join("; "),
      })
    };

    if start_now {
      return held(CODE_ROOM, &self.urgent);
    }

    held(CODE_ROOM, &self.machine).or_else(|| {
      held(CODE_LINE, &self.line).map(|line| Held {
        reasons: format!("{}; {}", line.reasons, hint()),
        ..line
      })
    })
  }
}

fn hint() -> String {
  fill_marks(&MACHINE_ROOM.start_now.hint, &[("label", &MACHINE_ROOM.start_now.label)])
}

/// Whether an item's labels ask for its job to start now.
pub fn start_now(labels: &Value) -> bool {
  named_by(labels, &MACHINE_ROOM.start_now.label) == Some("true")
}

/// The room read now, `line` being the testbed's line where it could be read: a line not read holds nothing.
pub async fn read(
  db: &DatabaseConnection,
  nodes: &dyn Machines,
  line: Option<Counts>,
  now: i64,
) -> Result<StartRoom, Refusal> {
  let machine = launch_room(db, nodes).await?.reasons;
  // Memory and disk are among the machine's reasons, so a machine that holds nothing is not read twice.
  let urgent = match machine.is_empty() {
    true => Vec::new(),
    false => urgent_room(db, nodes).await?.reasons,
  };
  let line = match line {
    Some(line) => line_reasons(db, line, now).await?,
    None => Vec::new(),
  };

  Ok(StartRoom {
    machine,
    line,
    urgent,
  })
}

async fn line_reasons(db: &DatabaseConnection, line: Counts, now: i64) -> Result<Vec<String>, Refusal> {
  let mut held = Vec::new();
  let (waiting, running) = (line.waiting.to_string(), line.running.to_string());
  let per = &MACHINE_ROOM.launch_line_per_running;
  let limit = machine_limit(db, "launch_line_per_running", per).await?;

  if line.waiting as f64 >= line.running.max(1) as f64 * limit {
    held.push(fill_marks(
      &per.held,
      &[("waiting", &waiting), ("running", &running), ("limit", &limit.to_string())],
    ));
  }

  if line.waiting == 0 {
    return Ok(held);
  }

  let gap = &MACHINE_ROOM.launch_line_gap_seconds;
  let limit = machine_limit(db, "launch_line_gap_seconds", gap).await?;

  if let Some(started) = crate::job_rows::last_started(db).await? {
    let since = (now - started) as f64 / 1000.0;

    if since < limit {
      held.push(fill_marks(
        &gap.held,
        &[
          ("waiting", &waiting),
          ("running", &running),
          ("value", &format!("{}", since.max(0.0) as u64)),
          ("limit", &limit.to_string()),
        ],
      ));
    }
  }

  Ok(held)
}
