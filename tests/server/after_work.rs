//! The memories an orderer keeps about an item, added to the order of a notice of its job.

use std::sync::Mutex;

use agency_jobs::after_work::{attached, with_memories};
use agency_server::peers::brain::{Brain, BrainReset, Made, Rendered};
use agency_server::peers::{Asking, PeerFault};
use serde_json::{Value, json};

/// A brain that answers each item's memories from `held`, faults where `down`, and writes down each read.
#[derive(Default)]
pub(crate) struct Held {
  held: Vec<(i64, i64, &'static str)>,
  down: bool,
  read: Mutex<Vec<(String, i64)>>,
}

impl Held {
  pub(crate) fn holding(held: &[(i64, i64, &'static str)]) -> Self {
    Self {
      held: held.to_vec(),
      ..Self::default()
    }
  }

  /// Each read so far, by the agent asked of and the item.
  pub(crate) fn read(&self) -> Vec<(String, i64)> {
    self.read.lock().unwrap().clone()
  }
}

fn unreachable() -> PeerFault {
  PeerFault::Unreachable {
    peer: "brain",
    detail: "refused".into(),
  }
}

impl Brain for Held {
  fn make<'a>(&'a self, _agent: &'a str, _name: &'a str, _owner: Option<i64>) -> Asking<'a, Made> {
    Box::pin(async { Ok(Made::Undeployed) })
  }

  fn forget<'a>(&'a self, _agent: &'a str) -> Asking<'a, ()> {
    Box::pin(async { Ok(()) })
  }

  fn reset<'a>(&'a self, _agent: &'a str, _preview: bool) -> Asking<'a, BrainReset> {
    Box::pin(async { Ok(BrainReset::default()) })
  }

  fn discipline(&self) -> Asking<'_, String> {
    Box::pin(async { Ok(String::new()) })
  }

  fn persona<'a>(&'a self, _agent: &'a str, _layers: &'a str) -> Asking<'a, Rendered> {
    Box::pin(async { Ok(Rendered::Undeployed) })
  }

  fn item_memories<'a>(&'a self, agent: &'a str, item: i64) -> Asking<'a, Vec<(i64, String)>> {
    Box::pin(async move {
      self.read.lock().unwrap().push((agent.to_owned(), item));

      if self.down {
        return Err(unreachable());
      }

      Ok(
        self
          .held
          .iter()
          .filter(|(about, ..)| *about == item)
          .map(|(_, id, text)| (*id, (*text).to_owned()))
          .collect(),
      )
    })
  }
}

fn body() -> Value {
  json!({ "room": "room-1", "said": { "order": "Job#41 closed: done" } })
}

fn order(body: &Value) -> &str {
  body["said"]["order"].as_str().unwrap()
}

#[test]
fn each_memory_is_named_by_its_id_and_text_on_the_one_line_of_the_order() {
  let memories = vec![(11, "Tell the owner".to_owned()), (12, "Turn the {item} flag\non".to_owned())];
  let said = with_memories(body(), 41, Ok(memories));
  let line = order(&said);

  assert!(line.starts_with("Job#41 closed: done; Job#41 "), "{line}");
  assert!(
    line.contains("memory 11: Tell the owner; memory 12: Turn the {item} flag; on"),
    "{line}"
  );
  assert!(line.contains("bmo/brain_move"), "{line}");
  assert!(!line.contains('\n'), "{line}");
  assert_eq!(said["room"], "room-1");
}

#[test]
fn an_item_with_no_memory_leaves_the_notice_as_it_was() {
  assert_eq!(with_memories(body(), 41, Ok(Vec::new())), body());
}

#[test]
fn a_brain_that_did_not_answer_is_said_with_where_the_memories_stand() {
  let said = with_memories(body(), 41, Err(unreachable()));
  let line = order(&said);

  assert!(line.starts_with("Job#41 closed: done; Job#41 "), "{line}");
  assert!(line.contains("bmo/brain_list") && line.contains("key 41"), "{line}");
}

#[tokio::test]
async fn the_supervisor_s_brain_is_read_for_each_item_and_says_whether_anything_was_added() {
  let brain = Held {
    held: vec![(41, 11, "Tell the owner"), (43, 13, "Turn the flag on")],
    ..Held::default()
  };
  let (said, added) = attached(&brain, Some("keeper"), &[41, 42, 43], body()).await;
  let line = order(&said);

  assert!(added);
  assert!(
    line.contains("memory 11: Tell the owner") && line.contains("memory 13: Turn the flag on"),
    "{line}"
  );
  assert_eq!(
    *brain.read.lock().unwrap(),
    [("keeper".to_owned(), 41), ("keeper".to_owned(), 42), ("keeper".to_owned(), 43)]
  );

  assert_eq!(attached(&brain, Some("keeper"), &[42], body()).await, (body(), false));

  let down = Held {
    down: true,
    ..Held::default()
  };

  assert!(attached(&down, Some("keeper"), &[41], body()).await.1);
}

#[tokio::test]
async fn nothing_is_read_where_no_supervisor_is_named() {
  let brain = Held {
    held: vec![(41, 11, "Tell the owner")],
    ..Held::default()
  };

  assert_eq!(attached(&brain, None, &[41], body()).await, (body(), false));
  assert!(brain.read.lock().unwrap().is_empty());
}
