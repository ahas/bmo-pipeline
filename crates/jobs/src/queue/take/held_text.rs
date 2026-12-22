use policy::queue_idle::QUEUE_IDLE;
use serde_json::{Value, json};

/// What a `wait` answer names the item waits for. An item's `waiting-for` label keeps each one as a part of a
/// comma-separated list: `#<number>` for that item's end, `#<number>:deploy` for its going live, `@<seat>` for
/// that seat freeing, and epoch milliseconds for a moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wait {
  /// That item comes to an end: it is `done`, `dropped` or `merged`, or its job has ended.
  ItemEnd(i64),
  /// That item's commits are live.
  ItemDeploy(i64),
  /// That seat frees.
  Seat(String),
  /// That moment passes.
  At(i64),
}

impl Wait {
  /// The part of the label this wait is kept as.
  pub fn part(&self) -> String {
    match self {
      Wait::ItemEnd(id) => format!("#{id}"),
      Wait::ItemDeploy(id) => format!("#{id}:deploy"),
      Wait::Seat(seat) => format!("@{seat}"),
      Wait::At(at) => at.to_string(),
    }
  }

  /// What is said of it.
  pub fn said(&self) -> String {
    match self {
      Wait::ItemEnd(id) => format!("Job#{id} to end"),
      Wait::ItemDeploy(id) => format!("Job#{id} to go live"),
      Wait::Seat(seat) => format!("the seat @{seat} to free"),
      Wait::At(at) => format!("the moment {}", clock(*at)),
    }
  }

  /// Whether this wait names `seat` itself: a `wait` answer that named the seat a job of its own stands on holds
  /// that seat off until the job it holds ends.
  pub fn names_seat(&self, seat: &str) -> bool {
    matches!(self, Wait::Seat(named) if named == seat)
  }

  /// The form as the item's state answer carries it (docs/api.md, 「item states」): the code a consumer matches,
  /// and the value of that form under the key that holds it — an item's number, a seat's name or the moment in
  /// epoch milliseconds.
  pub fn carried(&self) -> Value {
    match self {
      Wait::ItemEnd(id) => json!({ "kind": "item-end", "item": id }),
      Wait::ItemDeploy(id) => json!({ "kind": "item-deploy", "item": id }),
      Wait::Seat(seat) => json!({ "kind": "seat", "seat": seat }),
      Wait::At(at) => json!({ "kind": "moment", "at": at }),
    }
  }
}

/// One part of a `waiting-for` label as the label holds it: the thing it names where the grammar knows the form
/// it is written in, and none where it knows none, beside the words themselves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
  pub wait: Option<Wait>,
  pub raw: String,
}

impl Part {
  /// The part as the item's state answer carries it: its form and the value of that form, or `unknown` where the
  /// grammar knows none of these, beside the words as the label holds them. Whether the thing named has come is
  /// read beside this (`parts_come`), for it needs the store and the job service.
  pub fn carried(&self) -> Value {
    let mut row = match &self.wait {
      Some(wait) => wait.carried(),
      None => json!({ "kind": "unknown" }),
    };

    row["raw"] = self.raw.clone().into();

    row
  }

  /// The item this part names, for its end or for its going live; none where it names a seat, a moment or nothing
  /// the grammar knows.
  pub fn named_item(&self) -> Option<i64> {
    match &self.wait {
      Some(Wait::ItemEnd(id)) | Some(Wait::ItemDeploy(id)) => Some(*id),
      _ => None,
    }
  }
}

/// Why an item stands at wait, in one sentence naming which of the two labels carries it: the `waiting-for` label
/// a `wait` answer left, and the `waiting-why` reason the orderer or the supervisor wrote. The ask of the item and
/// the row of the item are told the same whole reason, in the one reading (`docs/agent-control.md`, 「A seat asks
/// for an item and is answered」).
pub fn waiting_whole(why: Option<&str>, waits: &[Wait]) -> String {
  let reason = why.unwrap_or_default().trim();
  let mut said: Vec<String> = Vec::new();

  if !waits.is_empty() {
    said.push(format!(
      "its `waiting-for` label, left by a `wait` answer, waits for {}",
      waits_said(waits)
    ));
  }

  if !reason.is_empty() {
    said.push(format!("its `waiting-why` reason: {reason}"));
  }

  if said.is_empty() {
    return "nothing".to_owned();
  }

  said.join("; ")
}

/// The moment as it is said in a sentence.
fn clock(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at)
    .map(|moment| moment.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string())
    .unwrap_or_else(|| at.to_string())
}

/// Every part of a `waiting-for` label, in the order the label holds them, each with its own words. A comma piece of
/// several words that the grammar all knows is one part per word. A part
/// naming nothing the grammar knows is kept as one it does not, so the whole of what was written can be told
/// back as it stands; a label with no part at all names nothing.
pub fn parts_of(held: &str) -> Vec<Part> {
  held
    .split(',')
    .map(|part| part.trim())
    .filter(|part| !part.is_empty())
    .flat_map(|piece| {
      let words: Vec<&str> = piece.split_whitespace().collect();

      if words.len() > 1 && words.iter().all(|word| wait_in(word).is_some()) {
        return words.into_iter().map(str::to_owned).collect::<Vec<_>>();
      }

      vec![piece.to_owned()]
    })
    .map(|part| Part {
      wait: wait_in(&part),
      raw: part,
    })
    .collect()
}

/// The parts of a `waiting-for` label the grammar knows. A part naming nothing of these is left out, so a label
/// written by hand still reads as far as it goes and the take never waits on a thing it cannot tell whether has
/// come; the whole of the label, that part among them, stands in the item's state answer (`parts_of`).
pub fn waits_of(held: &str) -> Vec<Wait> {
  parts_of(held).into_iter().filter_map(|part| part.wait).collect()
}

/// The one thing a part names, or none where the grammar knows no form it is written in.
fn wait_in(part: &str) -> Option<Wait> {
  if let Some(id) = part.strip_prefix('#') {
    let (id, deploy) = match id.split_once(':') {
      Some((id, "deploy")) => (id, true),
      Some(_) => return None,
      None => (id, false),
    };

    return id
      .trim()
      .parse::<i64>()
      .ok()
      .filter(|id| *id > 0)
      .map(|id| if deploy { Wait::ItemDeploy(id) } else { Wait::ItemEnd(id) });
  }

  if let Some(seat) = part.strip_prefix('@') {
    let seat = seat.trim();

    return (!seat.is_empty()).then(|| Wait::Seat(seat.to_owned()));
  }

  part.parse::<i64>().ok().filter(|at| *at > 0).map(Wait::At)
}

/// The parts `waits` are kept as, in one label value; none where nothing is named.
pub fn kept(waits: &[Wait]) -> Option<String> {
  (!waits.is_empty()).then(|| waits.iter().map(Wait::part).collect::<Vec<_>>().join(","))
}

/// What is said of what an item waits for; nothing where it names nothing.
pub fn waits_said(waits: &[Wait]) -> String {
  waits.iter().map(Wait::said).collect::<Vec<_>>().join(", ")
}

/// The answers an ask offers: the two, and nothing beside them.
pub fn choices() -> Vec<String> {
  QUEUE_IDLE.ask_choices.to_vec()
}
