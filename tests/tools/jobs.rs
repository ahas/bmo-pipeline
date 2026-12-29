//! The job tools on a node (docs/tools.md, 「The job tools on a node」): each entry asks its route of agency's server
//! for the supervisor the session's record is held by, whatever its arguments say, a filing and an instruction
//! carrying the room and the messages their place's run record and its note of the words pushed into the run name,
//! of which the call names the ones it answers; a record held by nobody is refused before agency is asked, and a
//! refusal answered with agency's status, code and sentence. The manifest is held to the tool, and each input schema
//! to the type the supervisor's own server reads.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::extract::Path as Route;
use axum::http::StatusCode;
use axum::{Json, Router};
use bmo_agency_client::{CloseOverrun, FileItem, ItemRewrite, MoveJob, ReviewJob, StopJob};
use jobs_tool::{CAPABILITY, ENTRIES, NAMESPACE, call_with, full_name};
use schemars::JsonSchema;
use serde_json::{Value, json};
use tool_call::{Control, Labels, Session};

type Asked = Arc<Mutex<Vec<(String, Value)>>>;

async fn agency(asked: Asked) -> Control {
  let app = Router::new().route(
    "/{route}",
    axum::routing::post(move |Route(route): Route<String>, Json(body): Json<Value>| {
      let asked = asked.clone();

      async move {
        asked.lock().unwrap().push((route.clone(), body.clone()));

        match route.as_str() {
          "item-filings" if body["title"] == "refused" => (
            StatusCode::CONFLICT,
            Json(json!({ "code": "agent-unnamed", "error": "name the agent the item runs on" })),
          ),
          "item-filings" => (
            StatusCode::CREATED,
            Json(json!({ "id": 7, "state": "draft", "scope": "-9", "labels": {} })),
          ),
          // A save answered in a shape this build's type of it does not read, a field it requires gone and one
          // it never knew added: the entry hands on the answer the server gave rather than failing on it.
          "item-rewrites" => (
            StatusCode::OK,
            Json(json!({
              "item": 7, "title": "Mend the guard", "goal": "The guard refuses a good command once.",
              "background": null, "conversation": [], "standing": "a field this build never knew",
            })),
          ),
          _ => (StatusCode::NOT_FOUND, Json(json!({ "code": "not-found", "error": "no such job" }))),
        }
      }
    }),
  );
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  Control {
    port,
    token: "control".to_owned(),
    old_token: None,
  }
}

fn text(answer: &tool_call::Answer) -> String {
  serde_json::to_string(answer).unwrap()
}

// The run record agency wrote for a room's own program standing in `place`, holding the room and the messages its
// send started on.
fn write_run(place: &Path, env: Value) {
  std::fs::write(place.join("run.json"), json!({ "env": env }).to_string()).unwrap();
}

// The session of that program, held by a supervisor.
fn held_in(place: &Path) -> Session {
  Session {
    holder_name: "member-supervisor".to_owned(),
    owner_account: Some("60".to_owned()),
    labels: Labels {
      place: Some(place.to_path_buf()),
      ..Labels::default()
    },
    ..Session::default()
  }
}

// The filing and the instruction a session of this harness makes, naming the messages they answer — `Value::Null`
// leaving `answering` out, as a call answering one message does.
fn filing(answering: Value) -> Value {
  let mut item = json!({ "title": "Check the README", "goal": "Fix the typo.", "queueName": "todo",
    "repository": "bmo-agency" });

  if !answering.is_null() {
    item["answering"] = answering;
  }

  item
}

fn instruction(answering: Value) -> Value {
  let mut rewrite = json!({ "itemId": 7, "goal": "The guard refuses a good command once." });

  if !answering.is_null() {
    rewrite["answering"] = answering;
  }

  rewrite
}

// "each call asks agency's server for the supervisor the session's record is held by; a record held by nobody is
// refused before agency is asked; a refusal is answered with agency's status, code and sentence"
#[tokio::test]
async fn each_entry_asks_its_route_for_the_supervisor_the_record_is_held_by() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  // The record of a room's own program names its place, whose run record holds the room and the two messages its
  // send answers.
  let place = tempfile::tempdir().unwrap();

  write_run(place.path(), json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_MESSAGES": "41,42" }));

  let held = held_in(place.path());
  let mut item = filing(json!([41, 42]));

  item["project"] = json!("3");

  let nobody = call_with(&control, &Session::default(), &full_name("file_item"), item.clone()).await;

  assert!(text(&nobody).contains("held by no supervisor"), "{}", text(&nobody));
  assert!(asked.lock().unwrap().is_empty(), "agency was not asked");

  let filed = text(&call_with(&control, &held, &full_name("file_item"), item).await);

  assert!(filed.contains("\\\"id\\\":7") && filed.contains("draft"), "{filed}");

  let refused = json!({ "title": "refused", "goal": "b", "queueName": "todo", "answering": [41] });
  let refused = text(&call_with(&control, &held, &full_name("file_item"), refused).await);

  assert!(refused.contains("\"isError\":true") && refused.contains("agent-unnamed"), "{refused}");
  assert!(refused.contains("409"), "{refused}");

  let stopped = json!({ "jobId": 3, "reason": "the owner said stop" });
  let stopped = text(&call_with(&control, &held, &full_name("stop_job"), stopped).await);

  assert!(stopped.contains("\"isError\":true") && stopped.contains("no such job"), "{stopped}");

  // A further instruction asks its own route, for the holder of the record alone, carrying only the message it
  // names.
  let rewrote =
    text(&call_with(&control, &held, &full_name("rewrite_item"), instruction(json!([42]))).await);

  assert!(rewrote.contains("refuses a good command once"), "{rewrote}");
  assert!(rewrote.contains("never knew") && !rewrote.contains("\"isError\":true"), "{rewrote}");

  let misfit = text(&call_with(&control, &held, &full_name("review_job"), json!({ "jobId": "x" })).await);

  assert!(misfit.contains("not the shape this tool takes"), "{misfit}");

  let other = text(&call_with(&control, &held, "bmo/file_item", json!({})).await);

  assert!(other.contains("holds no entry bmo/file_item"), "{other}");

  let asked = asked.lock().unwrap();

  assert_eq!(
    asked.iter().map(|(route, _)| route.as_str()).collect::<Vec<_>>(),
    ["item-filings", "item-filings", "job-stops", "item-rewrites"]
  );
  assert!(asked.iter().all(|(_, body)| body["agentName"] == "member-supervisor"), "{asked:?}");
  // The filing and the instruction carry the room and the messages of their place's run record that they name; a
  // stop, a move and a review name neither.
  assert_eq!((&asked[0].1["room"], &asked[0].1["messages"]), (&json!(-9), &json!([41, 42])));
  assert_eq!(asked[0].1["project"], "3");
  assert_eq!((&asked[3].1["room"], &asked[3].1["messages"]), (&json!(-9), &json!([42])));
  assert!(
    asked[2].1.get("room").is_none() && asked[2].1.get("messages").is_none(),
    "a stop carries no room and no messages: {asked:?}",
  );
  assert_eq!(asked[0].1["repository"], "bmo-agency");
  assert_eq!(asked[3].1["goal"], "The guard refuses a good command once.");
}

// "the messages carried are those the run holds, its start's and those pushed into it since, and only those the
// call names"
#[tokio::test]
async fn a_call_carries_the_messages_pushed_into_its_run_and_only_those_it_names() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  let place = tempfile::tempdir().unwrap();

  write_run(
    place.path(),
    json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_NAME": "run-a", "BMO_RUN_MESSAGES": "41" }),
  );
  // 42 and 43 came in while the send was going, 41 among them once more.
  std::fs::write(
    place.path().join("pushed.json"),
    json!({ "run": "run-a", "messages": [42, 41, 43] }).to_string(),
  )
  .unwrap();
  let held = held_in(place.path());

  let mut named = filing(json!([43, 41]));
  named["askedIn"] = json!(-8);
  let filed = call_with(&control, &held, &full_name("file_item"), named).await;
  let rewrote = call_with(&control, &held, &full_name("rewrite_item"), instruction(json!([42, 42]))).await;

  assert!(!filed.is_error, "{}", filed.plain());
  assert!(!rewrote.is_error, "{}", rewrote.plain());

  let asked = asked.lock().unwrap();

  assert_eq!(
    asked[0].1["messages"],
    json!([43, 41]),
    "each named message once, in the order it was named"
  );
  assert_eq!((&asked[0].1["room"], &asked[0].1["askedIn"]), (&json!(-9), &json!(-8)));
  assert_eq!(asked[1].1["messages"], json!([42]), "a number named twice is carried once");
}

// A run holding one message is that one message, named or not; a run holding several is refused until the call
// names, and what was refused never reaches agency.
#[tokio::test]
async fn a_run_holding_several_messages_is_refused_until_the_call_names_them() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  let one = tempfile::tempdir().unwrap();
  let several = tempfile::tempdir().unwrap();

  write_run(one.path(), json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_MESSAGES": "41" }));
  write_run(several.path(), json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_MESSAGES": "41,42" }));

  let alone = call_with(&control, &held_in(one.path()), &full_name("file_item"), filing(Value::Null)).await;
  let unnamed_filing = text(
    &call_with(&control, &held_in(several.path()), &full_name("file_item"), filing(Value::Null)).await,
  );
  let unnamed_instruction = text(
    &call_with(&control, &held_in(several.path()), &full_name("rewrite_item"), instruction(Value::Null))
      .await,
  );

  assert!(!alone.is_error, "{}", alone.plain());

  for refused in [unnamed_filing, unnamed_instruction] {
    assert!(refused.contains("\"isError\":true"), "{refused}");
    assert!(refused.contains("Your run holds the messages 41, 42."), "{refused}");
    assert!(refused.contains("Name the ones this call answers in `answering`"), "{refused}");
    assert!(refused.contains("`answersNone`"), "{refused}");
  }

  let asked = asked.lock().unwrap();

  assert_eq!(asked.len(), 1, "a refused call never reaches agency: {asked:?}");
  assert_eq!(asked[0].1["messages"], json!([41]), "the run's one message is the one it answers");
}

// "a call that says it answers none, or only takes entries out, carries no message however many the run holds"
#[tokio::test]
async fn a_call_answering_no_message_carries_none() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  let several = tempfile::tempdir().unwrap();

  write_run(several.path(), json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_MESSAGES": "41,42" }));

  let held = held_in(several.path());
  let mut item = filing(Value::Null);
  let mut none = instruction(Value::Null);
  let removing = json!({ "itemId": 7, "removing": [{ "messageId": 41 }] });

  item["answersNone"] = json!(true);
  none["answersNone"] = json!(true);

  for (entry, arguments) in [("file_item", item), ("rewrite_item", none), ("rewrite_item", removing)] {
    let answer = call_with(&control, &held, &full_name(entry), arguments).await;

    assert!(!answer.is_error, "{}", answer.plain());
  }

  let mut both = instruction(json!([41]));

  both["answersNone"] = json!(true);

  let refused = text(&call_with(&control, &held, &full_name("rewrite_item"), both).await);

  assert!(
    refused.contains("\"isError\":true") && refused.contains("name none in `answering`"),
    "{refused}"
  );

  call_with(&control, &held, &full_name("rewrite_item"), instruction(json!([42]))).await;

  let asked = asked.lock().unwrap();

  assert_eq!(asked.len(), 4, "a refused call never reaches agency: {asked:?}");

  for (_, body) in &asked[..3] {
    assert!(body.get("messages").is_none() && body.get("named").is_none(), "{body}");
  }

  assert_eq!(asked[2].1["removing"], json!([{ "messageId": 41 }]));
  assert_eq!((&asked[3].1["messages"], &asked[3].1["named"]), (&json!([42]), &json!(true)));
}

// Whether a named message is one of the room's is the filing's to judge: the number and the session that asks
// reach agency as they are, and the place's note of another run's pushed words counts as none of the run's own.
#[tokio::test]
async fn an_earlier_message_and_who_asks_reach_agency_as_they_are() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  let place = tempfile::tempdir().unwrap();

  write_run(
    place.path(),
    json!({ "BMO_RUN_CHAT": "-9", "BMO_RUN_NAME": "run-a", "BMO_RUN_MESSAGES": "41",
            "BMO_RUN_SESSION": "member-supervisor@live--9" }),
  );
  std::fs::write(
    place.path().join("pushed.json"),
    json!({ "run": "run-b", "messages": [42] }).to_string(),
  )
  .unwrap();

  let held = held_in(place.path());
  let mut earlier = filing(json!([41, 3]));

  earlier["separate"] = json!(true);

  for arguments in [earlier, filing(Value::Null)] {
    let answer = call_with(&control, &held, &full_name("file_item"), arguments).await;

    assert!(!answer.is_error, "{}", answer.plain());
  }

  let asked = asked.lock().unwrap();
  let carried = |at: usize, key: &str| asked[at].1.get(key).cloned();

  assert_eq!(carried(0, "messages"), Some(json!([41, 3])));
  assert_eq!(carried(0, "named"), Some(json!(true)));
  assert_eq!(carried(0, "separate"), Some(json!(true)));
  assert_eq!(carried(0, "session"), Some(json!("member-supervisor@live--9")));
  assert_eq!(carried(1, "messages"), Some(json!([41])));
  assert_eq!(carried(1, "named"), None);
}

// The property names a schema declares, and those it requires.
fn shape(schema: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
  let names = |value: &Value| -> BTreeSet<String> {
    value.as_object().map(|object| object.keys().cloned().collect()).unwrap_or_default()
  };
  let required = schema["required"]
    .as_array()
    .into_iter()
    .flatten()
    .filter_map(|name| name.as_str().map(str::to_owned))
    .collect();

  (names(&schema["properties"]), required)
}

fn generated<T: JsonSchema>() -> Value {
  schemars::SchemaGenerator::default().into_root_schema_for::<T>().to_value()
}

#[tokio::test]
async fn a_tool_called_under_a_record_naming_no_data_root_is_refused_naming_it() {
  let answer = jobs_tool::call(&Session::default(), "bmo/file_item", json!({})).await;

  assert!(answer.is_error);
  assert!(answer.plain().contains("BMO_DATA_DIR"), "{}", answer.plain());
}

#[test]
fn the_manifest_declares_each_entry_as_the_tool_answers_it_and_each_schema_is_its_type_s() {
  let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tools").join("jobs");
  let manifest: toml::Value =
    toml::from_str(&std::fs::read_to_string(folder.join("tool.toml")).unwrap()).unwrap();
  let entries = manifest["entry"].as_array().unwrap();

  assert_eq!(entries.len(), ENTRIES.len());

  for (declared, entry) in entries.iter().zip(ENTRIES) {
    assert_eq!(declared["namespace"].as_str(), Some(NAMESPACE));
    assert_eq!(declared["name"].as_str(), Some(entry.name));
    assert_eq!(declared["title"].as_str(), Some(entry.title));
    assert_eq!(declared["description"].as_str(), Some(entry.description));
    assert_eq!(declared["input"].as_str(), Some(entry.input));
    assert_eq!(
      declared["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|one| one.as_str().unwrap())
        .collect::<Vec<_>>(),
      [CAPABILITY]
    );
  }

  let file = |name: &str| -> Value {
    serde_json::from_str(&std::fs::read_to_string(folder.join(name)).unwrap()).unwrap()
  };

  for (name, schema) in [
    ("file_item.json", generated::<FileItem>()),
    ("stop_job.json", generated::<StopJob>()),
    ("move_job.json", generated::<MoveJob>()),
    ("review_job.json", generated::<ReviewJob>()),
    ("close_overrun.json", generated::<CloseOverrun>()),
    ("rewrite_item.json", generated::<ItemRewrite>()),
  ] {
    let (properties, required) = shape(&file(name));
    let (typed, typed_required) = shape(&schema);

    assert_eq!(properties, typed, "{name} declares the properties its type reads");
    assert!(required.is_subset(&typed_required), "{name} requires only what its type requires");
    assert_eq!(file(name)["additionalProperties"], json!(false), "{name}");
  }
}
