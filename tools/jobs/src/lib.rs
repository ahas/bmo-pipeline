//! `jobs`: the supervisor's own filing, stopping, moving, reviewing and overrun closing, served by the tool host for a supervisor
//! whose program stands on a node, which holds neither agency's address nor its token (docs/tools.md, 「The job
//! tools on a node」). Each call is one route of agency's server, asked at home for the supervisor the session's
//! record is held by, as the supervisor's own server asks it for the agent it was started for.

use bmo_agency_client::{
  AgencyClient, CLOSE_OVERRUN, ClientFailure, CloseOverrun, FILE_ITEM, FileItem, ItemFilingAsk,
  ItemRewrite, ItemRewriteAsk, JobMoveAsk, JobReviewAsk, JobStopAsk, MOVE_JOB, Method, MoveJob,
  OverrunCloseAsk, REVIEW_JOB, REWRITE_ITEM, ReviewJob, STOP_JOB, StopJob,
};
use serde_json::{Value, json};
use tool_call::{Answer, Asked, CHAT_VARIABLE, Control, Handed, Session};

/// The run record's variable naming the messages the send started on, their numbers comma-separated
/// (agency's `door::place_run::run_environment`).
const MESSAGES_VARIABLE: &str = "BMO_RUN_MESSAGES";
/// The run record's variable naming the run standing in the calling program's place, which the place's note of
/// the words pushed into it stands under (agency's `door::place_run`).
const RUN_NAME_VARIABLE: &str = "BMO_RUN_NAME";
/// The place's note of the room messages pushed into the run standing in it, beside its run record (agency's
/// `door::place_run::pushed_file`).
const PUSHED_FILE: &str = "pushed.json";
/// The run record's variable naming the id of the run's session.
const SESSION_VARIABLE: &str = "BMO_RUN_SESSION";

/// The namespace the entries are shown under, the name the supervisor's own server stands under, so a program
/// calls each by the same name wherever it stands.
pub const NAMESPACE: &str = "agency";

/// The capability a session must hold to be shown them, the one the chat line's filing servers stand under.
pub const CAPABILITY: &str = "jobs.file";

/// One entry: its name, title and description, and its input's schema file beside the manifest.
pub struct Entry {
  pub name: &'static str,
  pub title: &'static str,
  pub description: &'static str,
  pub input: &'static str,
}

/// The entries the manifest declares, in its order.
pub const ENTRIES: [Entry; 6] = [
  Entry {
    name: "file_item",
    title: "File an item",
    description: FILE_ITEM,
    input: "file_item.json",
  },
  Entry {
    name: "rewrite_item",
    title: "Put a further instruction on an item",
    description: REWRITE_ITEM,
    input: "rewrite_item.json",
  },
  Entry {
    name: "stop_job",
    title: "Stop a job",
    description: STOP_JOB,
    input: "stop_job.json",
  },
  Entry {
    name: "move_job",
    title: "Move a job's stage to another seat",
    description: MOVE_JOB,
    input: "move_job.json",
  },
  Entry {
    name: "review_job",
    title: "Review a job",
    description: REVIEW_JOB,
    input: "review_job.json",
  },
  Entry {
    name: "close_overrun",
    title: "Close an overrun",
    description: CLOSE_OVERRUN,
    input: "close_overrun.json",
  },
];

/// An entry's full name.
pub fn full_name(name: &str) -> String {
  format!("{NAMESPACE}/{name}")
}

/// One call against agency's server as the record's data root describes it.
pub async fn call(session: &Session, entry: &str, arguments: Value) -> Answer {
  let control = match session
    .data_root()
    .and_then(|root| Control::read(&root, |name| std::env::var(name).ok()))
  {
    Ok(control) => control,
    Err(why) => return Answer::failure(why),
  };

  call_with(&control, session, entry, arguments).await
}

/// The same call against the server the caller names, for a test of the refusals and the round trip.
pub async fn call_with(control: &Control, session: &Session, entry: &str, arguments: Value) -> Answer {
  // The supervisor the record is held by is the agent the work is filed, stopped, reviewed and closed for: agency writes
  // the holder of every record it issues, and no argument names another.
  let agent = session.holder_name.trim();

  if agent.is_empty() {
    return Answer::failure(
      "this session is held by no supervisor, so nothing is filed, stopped or reviewed for it",
    );
  }

  let client = match AgencyClient::new(&control.base(), control.token.clone()) {
    Ok(client) => client.with_old_token(control.old_token.clone()),
    Err(why) => return Answer::failure(format!("agency's server cannot be named: {why}")),
  };
  let agent = agent.to_owned();
  let answered = match entry.strip_prefix(&format!("{NAMESPACE}/")) {
    Some("file_item") => match read::<FileItem>(arguments) {
      Ok(item) => {
        let (room, held) = answered_send(session);
        let messages = match chosen_messages(held, &item.answering, item.answers_none) {
          Ok(messages) => messages,
          Err(refused) => return refused,
        };
        let ask = ItemFilingAsk {
          agent_name: agent,
          room,
          asked_in: item.asked_in,
          messages,
          named: !item.answering.is_empty(),
          session: session.run_variable(SESSION_VARIABLE).filter(|id| !id.is_empty()),
          separate: item.separate,
          title: item.title,
          goal: item.goal,
          background: item.background,
          found: item.found,
          conversation: item.conversation,
          brief: item.brief,
          queue_name: item.queue_name,
          repository: item.repository,
          project: item.project,
          priority: item.priority,
          assignee_name: item.assignee_name,
          requester_name: item.requester_name,
          labels: item.labels,
        };

        relayed(&client, "item-filings", &ask).await
      }
      Err(refused) => return refused,
    },
    Some("rewrite_item") => match read::<ItemRewrite>(arguments) {
      Ok(rewrite) => {
        let (room, held) = answered_send(session);
        // A call that only takes entries out was asked for in words that are no part of the item.
        let only_removing = !rewrite.removing.is_empty()
          && rewrite.answering.is_empty()
          && rewrite.goal.is_none()
          && rewrite.background.is_none()
          && rewrite.found.is_none()
          && rewrite.conversation.is_empty();
        let answers_none = rewrite.answers_none || only_removing;
        let messages = match chosen_messages(held, &rewrite.answering, answers_none) {
          Ok(messages) => messages,
          Err(refused) => return refused,
        };
        let ask = ItemRewriteAsk {
          agent_name: agent,
          room,
          messages,
          named: !rewrite.answering.is_empty(),
          item_id: rewrite.item_id,
          goal: rewrite.goal,
          background: rewrite.background,
          found: rewrite.found,
          conversation: rewrite.conversation,
          removing: rewrite.removing,
        };

        relayed(&client, "item-rewrites", &ask).await
      }
      Err(refused) => return refused,
    },
    Some("stop_job") => match read::<StopJob>(arguments) {
      Ok(stop) => {
        let ask = JobStopAsk {
          agent_name: agent,
          job_id: stop.job_id,
          item_id: stop.item_id,
          reason: stop.reason,
        };

        relayed(&client, "job-stops", &ask).await
      }
      Err(refused) => return refused,
    },
    Some("move_job") => match read::<MoveJob>(arguments) {
      Ok(change) => {
        let ask = JobMoveAsk {
          agent_name: agent,
          job_id: change.job_id,
          item_id: change.item_id,
          stage: change.stage,
          agent: change.agent,
          model: change.model,
        };

        relayed(&client, "job-moves", &ask).await
      }
      Err(refused) => return refused,
    },
    Some("review_job") => match read::<ReviewJob>(arguments) {
      Ok(review) => {
        let ask = JobReviewAsk {
          agent_name: agent,
          job_id: review.job_id,
          action: review.action,
          text: review.text,
          report: review.report,
        };

        relayed(&client, "job-reviews", &ask).await
      }
      Err(refused) => return refused,
    },
    Some("close_overrun") => match read::<CloseOverrun>(arguments) {
      Ok(close) => {
        let ask = OverrunCloseAsk {
          agent_name: agent,
          overrun_id: close.overrun_id,
          found: close.found,
          cause: close.cause,
          done: close.done,
          evidence: close.evidence,
          fix_item: close.fix_item,
          separate: close.separate,
        };

        relayed(&client, "overrun-closings", &ask).await
      }
      Err(refused) => return refused,
    },
    _ => return Answer::failure(format!("this executable holds no entry {entry}")),
  };

  match answered {
    Ok(text) => Answer::text(text),
    Err(failure) => Answer::failure(refusal(&failure)),
  }
}

// The room the session's send answers and the numbers of the messages its run holds, read off the record agency
// wrote for the calling program (`tool_call::session::Session::run_variable`): the messages it started on, then
// those pushed into it since. None where its run answers no room, empty where it holds no messages. A filing and
// an instruction carry those of them they answer so the item can say where and in what words it was asked.
fn answered_send(session: &Session) -> (Option<i64>, Vec<i64>) {
  let room = session.run_variable(CHAT_VARIABLE).and_then(|room| room.trim().parse().ok());
  let mut messages: Vec<i64> = session
    .run_variable(MESSAGES_VARIABLE)
    .map(|messages| messages.split(',').filter_map(|number| number.trim().parse().ok()).collect())
    .unwrap_or_default();

  for message in pushed_messages(session) {
    if !messages.contains(&message) {
      messages.push(message);
    }
  }

  (room, messages)
}

// The numbers of the room messages agency noted as pushed into the run standing in the session's place, in the
// order they went in; none where the place, its run or its note is missing, or the note stands under another
// run's name (agency's `door::place_run::pushed_messages`).
fn pushed_messages(session: &Session) -> Vec<i64> {
  #[derive(serde::Deserialize)]
  struct Pushed {
    run: String,
    messages: Vec<i64>,
  }

  let Some(place) = session.labels.place.as_deref() else { return vec![] };
  let Some(run) = session.run_variable(RUN_NAME_VARIABLE) else { return vec![] };
  let Ok(record) = std::fs::read_to_string(place.join(PUSHED_FILE)) else {
    return vec![];
  };
  let Ok(noted) = serde_json::from_str::<Pushed>(&record) else { return vec![] };

  if noted.run == run { noted.messages } else { vec![] }
}

// The messages a filing or an instruction answers: none where the call says it answers none, else those it names,
// earlier ones of the room among them, which the filing checks, or the run's one message where it names none. A
// run holding several, with none named, is refused rather than guessed at, as agency's own server refuses it
// (agency's `crates/server/src/mcp.rs`), in the same words.
fn chosen_messages(held: Vec<i64>, answering: &[i64], answers_none: bool) -> Result<Vec<i64>, Answer> {
  if answers_none {
    return match answering {
      [] => Ok(vec![]),
      _ => Err(Answer::failure(
        "`answersNone` says the call answers no message, so name none in `answering`, or leave `answersNone` out.",
      )),
    };
  }

  if answering.is_empty() {
    return match held.len() {
      0 | 1 => Ok(held),
      _ => Err(Answer::failure(format!(
        "Your run holds the messages {}. Name the ones this call answers in `answering`, or set `answersNone` where it answers none.",
        held.iter().map(i64::to_string).collect::<Vec<_>>().join(", ")
      ))),
    };
  }

  let mut chosen = Vec::new();

  for number in answering {
    if !chosen.contains(number) {
      chosen.push(*number);
    }
  }

  Ok(chosen)
}

// The arguments as the entry takes them, or a failed call saying why they do not fit.
fn read<T: serde::de::DeserializeOwned>(arguments: Value) -> Result<T, Answer> {
  serde_json::from_value(arguments)
    .map_err(|why| Answer::failure(format!("the arguments are not the shape this tool takes: {why}")))
}

// One entry's route asked with its body, its answer the text a call answers: the JSON the route gave, read into
// no type of this build's, so a save agency made is never answered as a failure for a field its server has
// stopped or started giving.
async fn relayed(
  client: &AgencyClient,
  route: &str,
  body: &impl serde::Serialize,
) -> Result<String, ClientFailure> {
  let answer = client.relayed(Method::POST, &[route], Some(body)).await?;

  Ok(answer.to_string())
}

// A refusal as the supervisor's own server words it: the route's status, code and sentence.
fn refusal(failure: &ClientFailure) -> String {
  match failure {
    ClientFailure::Answered {
      status,
      answer: Some(answer),
    } => json!({ "status": status, "code": answer.code, "error": answer.error }).to_string(),
    ClientFailure::Answered { status, .. } => {
      json!({ "status": status, "error": failure.to_string() }).to_string()
    }
    other => json!({ "error": other.to_string() }).to_string(),
  }
}

pub async fn answer(handed: Handed) -> Result<Value, String> {
  let answered = match handed.asked {
    Asked::Call {
      entry, arguments, ..
    } => call(&handed.session, &entry, arguments).await,
    Asked::ResourcesList => return Ok(json!({ "resources": [] })),
    Asked::ResourcesRead { .. } => return Ok(json!({ "error": "this executable serves no resources" })),
    Asked::Other => return Err("this executable answers calls alone".to_owned()),
  };

  serde_json::to_value(answered).map_err(|why| format!("the answer could not be written: {why}"))
}
