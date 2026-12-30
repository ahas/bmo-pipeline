//! The hook points the job pipeline answers, asked by address (docs/api.md, 「Hook points」): an agency whose
//! process holds no pipeline posts each ask here, and the pipeline's answer in this process is what it reads back.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{JobHookAnswered, JobHookAsk};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use agency_server::control::{Call, Refused, Route, answer};
use agency_server::hooks::{HookPoint, Hooks};
use agency_server::job_listener::{AgentsChanged, JobMoment, JobRoadLeft, SessionHandedOver};

/// One ask of a point, answered by the pipeline.
pub struct AnswerJobHook;

impl Route for AnswerJobHook {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/job-hooks";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let JobHookAsk { point, ask } = serde_json::from_value(call.body().await?)
      .map_err(|why| Refused::new(StatusCode::BAD_REQUEST, format!("the ask does not read: {why}")))?;
    let hooks = &call.ground().hooks;
    let answered = match point.as_str() {
      JobMoment::NAME => asked::<JobMoment>(hooks, ask).await?,
      JobRoadLeft::NAME => asked::<JobRoadLeft>(hooks, ask).await?,
      SessionHandedOver::NAME => asked::<SessionHandedOver>(hooks, ask).await?,
      AgentsChanged::NAME => asked::<AgentsChanged>(hooks, ask).await?,
      _ => {
        return Err(Refused::new(
          StatusCode::NOT_FOUND,
          format!("the job pipeline answers no point named {point}"),
        ));
      }
    };

    Ok(answer(StatusCode::OK, json!(JobHookAnswered { answer: answered })))
  }
}

agency_server::moved!(AnswerJobHook {
  id: "createJobHooks",
  summary: "Ask the job pipeline at one of its hook points.",
  body: JobHookAsk,
  answers: [200: JobHookAnswered],
  codes: ["bad-request", "not-found", "service-unavailable"],
});

// A point only the pipeline's own answer is read at: where this process holds none, the point's default or an
// address registered at it would answer in the pipeline's name.
async fn asked<H>(hooks: &Hooks, ask: Value) -> Result<Value, Refused>
where
  H: HookPoint,
  H::Ask: DeserializeOwned,
  H::Answer: Serialize,
{
  if !hooks.held_here::<H>() {
    return Err(Refused::new(
      StatusCode::SERVICE_UNAVAILABLE,
      format!("no job pipeline of this process answers {}", H::NAME),
    ));
  }

  let ask = serde_json::from_value(ask)
    .map_err(|why| Refused::new(StatusCode::BAD_REQUEST, format!("the ask does not read: {why}")))?;

  serde_json::to_value(hooks.ask::<H>(ask).await).map_err(Refused::failed)
}
