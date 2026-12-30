//! The ground a job's run stands on (docs/account-isolation.md, 「A hosted entry's path」): the ground of the
//! account its run acts for, the account its orderer's own variables hand it, then the worker's own work folder
//! and its workbench folder.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::RunGround;

use agency_server::access::Acting;
use agency_server::control::person_ground_routes::{account_ground, workspace};
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::supervisors::{ACCOUNT_VARIABLE, own_variables};

/// The ground of the job running now on a worker.
pub struct GetRunGround;

impl Route for GetRunGround {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/run-ground/{worker}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let worker = call
      .param("worker")
      .map(str::trim)
      .filter(|worker| !worker.is_empty())
      .ok_or_else(|| Refused::new(StatusCode::BAD_REQUEST, "a worker is required"))?
      .to_owned();
    let acting = Acting::of(&call).await?;
    let ground = call.ground();
    let job = crate::job_words::running_at(&ground.db, &worker).await?.ok_or_else(|| {
      Refused::new(StatusCode::NOT_FOUND, format!("No job runs on the worker {worker} now"))
        .with_code("no-running-job")
    })?;
    let account = acting_account(ground, job.orderer()).await?;

    if acting.person().is_some_and(|person| person != account) {
      return Err(
        Refused::new(StatusCode::FORBIDDEN, "The signed-in person acts on their own account alone")
          .with_code("forbidden"),
      );
    }

    let mut folders = account_ground(ground, account).await?;

    for folder in [
      workspace(&ground.roots.data, &worker),
      agency_server::places::dev::workbench(ground, &worker).to_string_lossy().into_owned(),
    ] {
      if !folders.contains(&folder) {
        folders.push(folder);
      }
    }

    Ok(answer(
      StatusCode::OK,
      serde_json::to_value(RunGround {
        worker,
        job: job.id,
        item: job.item,
        account,
        folders,
      })
      .expect("the answer is a plain record"),
    ))
  }
}

/// The account a job's run acts for: the one its orderer's own variables hand the run, refused as they refuse a
/// supervisor filed under no account. An orderer that is no supervisor hands the run no account, so its run acts
/// for nobody and is refused the same way.
async fn acting_account(ground: &agency_server::places::Ground, orderer: &str) -> Result<i64, Refused> {
  let refused =
    |refusal: server_base::Refusal| Refused::new(refusal.status, refusal.detail).with_code(refusal.code);
  let variables = own_variables(&ground.db, orderer).await.map_err(refused)?;

  variables
    .iter()
    .find(|(name, _)| name == ACCOUNT_VARIABLE)
    .and_then(|(_, account)| account.parse::<i64>().ok())
    .ok_or_else(|| {
      Refused::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        format!(
          "The job's orderer {orderer} is no supervisor filed under an account, so its run acts for nobody"
        ),
      )
      .with_code("no-owner")
    })
}

agency_server::moved!(GetRunGround {
  id: "getRunGround",
  tag: "person-ground",
  summary: "The ground the job running now on a worker stands on: its acting account's ground, then the worker's own work folder and its workbench folder.",
  params: [
    Param {
      name: "worker",
      place: "path",
      required: true,
      kind: "string",
      description: "the worker the job runs on",
    },
  ],
  answers: [200: RunGround],
  codes: ["bad-request", "forbidden", "no-running-job", "no-owner"],
});
