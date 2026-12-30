//! Where items stand, answered for a screen (docs/api.md, 「item states」): the items the call names, each with the
//! one code that says where it stands on its whole road and the facts of that state, so the list, an item's page
//! and a job's page all read the same answer and the words stay the consumer's.

use std::collections::BTreeSet;

use axum::http::{Method, StatusCode};
use axum::response::Response;

use crate::item_states;
use agency_server::control::{Call, Refused, Route, answer};

/// How many items one call answers: as many as a page of the queue holds.
const MOST: usize = 500;

/// The one name the call narrows by.
const QUERY: [&str; 1] = ["itemIds"];

fn bad(code: &str, error: impl Into<String>) -> Refused {
  Refused::new(StatusCode::BAD_REQUEST, error).with_code(code)
}

/// The items the call names under `itemIds`, each once, in the order it named them.
pub fn named(named: Option<&str>) -> Result<Vec<i64>, Refused> {
  let mut seen = BTreeSet::new();
  let mut ids = vec![];

  for name in named.unwrap_or_default().split(',').map(str::trim).filter(|name| !name.is_empty()) {
    let id: i64 = name
      .parse()
      .map_err(|_| bad("item-ids-not-numbers", format!("{name} is not an item's number")))?;

    if id < 1 {
      return Err(bad("item-ids-not-numbers", format!("{name} is not an item's number")));
    }

    if seen.insert(id) {
      ids.push(id);
    }
  }

  if ids.is_empty() {
    return Err(bad("item-ids-unsaid", "itemIds names no item"));
  }

  if ids.len() > MOST {
    return Err(bad(
      "too-many-items",
      format!("one call answers at most {MOST} items, not {}", ids.len()),
    ));
  }

  Ok(ids)
}

/// Where the items named stand.
pub struct ReadItemStates;

impl Route for ReadItemStates {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/item-states";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    if let Some(name) = call.query_names().into_iter().find(|name| !QUERY.contains(&name.as_str())) {
      return Err(bad("unknown-query", format!("the item states are not narrowed by {name}")));
    }

    let ids = named(call.query("itemIds").as_deref())?;

    Ok(answer(StatusCode::OK, item_states::read(call.ground(), &ids).await))
  }
}

agency_server::moved!(ReadItemStates {
  id: "readItemStates",
  summary: "Where each item named stands on its whole road: one kebab-case code, and the facts of that state; the words a person reads are the consumer's.",
  params: [
    Param {
      name: "itemIds",
      place: "query",
      required: true,
      kind: "string",
      description: "the item numbers, a comma between each two, at most 500",
    },
  ],
  answers: [200: ItemStates],
  codes: ["bad-request", "item-ids-unsaid", "too-many-items", "item-ids-not-numbers", "unknown-query"],
});
