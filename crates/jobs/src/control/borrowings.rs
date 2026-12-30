//! A checkout of another repository lent to a running job (docs/api.md, 「assignments and jobs」;
//! docs/worker-slots.md, 「A job writes only in its own checkout」, 「A checkout lent to a job」): chosen, held in
//! the job's name, made and put on the job's branch as every loan is, so everything that reads what is held reads
//! it and nothing is launched into it. It stands until the job gives its checkout up. The job's own program asks
//! for it with its session token, since it holds no control token, and is lent only for the job running in its
//! own checkout. An ask that waits holds until a checkout comes free, for at most the policy's seconds, and is
//! then answered that it still waits, for the verb to ask again.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{BorrowAsk, Borrowing};
use policy::workers::WORKERS;

use crate::control::loans::{Borrower, Lending, loan_watch, next_look};
use crate::control::{bad_request, refused};
use agency_server::control::{Bearer, Call, Refused, Route, answer};
use agency_server::queue::holds::release_ended;
use agency_server::queue::workers::workers;
use agency_server::relations::{Kind, Relation};
use agency_server::run_acting::{self, Needs};

/// The variable a deployment names, in milliseconds, how long a borrowing that waits holds its ask, in place of
/// the policy's seconds.
pub const BORROW_WAIT: &str = "BMO_BORROW_WAIT_MS";

/// A checkout lent to the job working in the run the ask names.
pub struct Borrow;

impl Route for Borrow {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/borrowings";
  const TAKES_RUN_TOKEN: bool = true;

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: BorrowAsk = serde_json::from_value(call.body().await?)
      .map_err(|why| bad_request(format!("a borrowing: {why}")))?;
    let run_name = ask.run_name.trim();
    let repository = ask.repository_name.trim();

    if run_name.is_empty() || repository.is_empty() {
      return Err(bad_request("a borrowing names its runName and its repositoryName".to_owned()));
    }

    let ground = call.ground();
    let job = crate::control::work_done::running_job(ground, call.bearer(), run_name).await?;
    let job_id = job.id;

    // A run's program borrows only while its run is open and stands for an owner who edits the repository.
    if matches!(call.bearer(), Bearer::Run { .. }) {
      let runs = run_acting::of_job(ground, job.run, &job.checkout, run_name).await?;

      run_acting::judge(ground, &runs, &Needs::on(Relation::Editor, &Kind::Repository.object(repository)))
        .await?;
    }

    // A job borrows only a repository its holder's work may stand on (docs/api.md, 「assignments and jobs」).
    let account = crate::control::work::job_account(ground, job_id, &job.holder)
      .await
      .map_err(Refused::failed)?;

    agency_server::access::works_on(ground, account, repository).await?;

    let borrower = Borrower::of_job(ground, job_id)
      .await?
      .ok_or_else(|| refused(StatusCode::NOT_FOUND, "no-job", format!("no job runs under {run_name}")))?;
    let bound = ground.vars().get(BORROW_WAIT).and_then(|ms| ms.trim().parse().ok()).map_or(
      std::time::Duration::from_secs(WORKERS.borrow_wait_seconds),
      std::time::Duration::from_millis,
    );
    let until = std::time::Instant::now() + bound;
    let mut moved = loan_watch(ground).await;

    loop {
      release_ended(&ground.db).await?;

      let known = workers(&ground.db).await?;
      let busy = match borrower.lend(ground, &known, repository).await? {
        Lending::Lent(lent) => {
          // One the job holds already stands where the job left it.
          if lent.fresh {
            borrower.place(ground, &lent).await?;
          }

          // The job's checkouts link one another again, this one among them (docs/worker-slots.md, 「A checkout lent
          // to a job」).
          crate::control::loans::wire_job(ground, job_id).await?;

          let borrowing = Borrowing {
            worker_name: lent.checkout.name.clone(),
            cwd: lent.checkout.cwd.clone(),
            assignment_id: lent.assignment_id,
          };
          let status = if lent.fresh { StatusCode::CREATED } else { StatusCode::OK };

          return Ok(answer(status, serde_json::to_value(borrowing).map_err(Refused::failed)?));
        }
        Lending::Busy(code, why) => (code, why),
      };
      let (code, busy) = busy;

      if !ask.wait {
        return Err(refused(
          StatusCode::UNPROCESSABLE_ENTITY,
          code,
          format!("{busy}; borrow once it frees, or wait with --wait"),
        ));
      }

      if std::time::Instant::now() >= until {
        return Err(refused(StatusCode::ACCEPTED, "still-waiting", busy));
      }

      // The wait never outlasts its bound, whatever look comes round after it.
      let left = until.saturating_duration_since(std::time::Instant::now());
      let _ = tokio::time::timeout(left, next_look(&mut moved)).await;
    }
  }
}

agency_server::moved!(Borrow {
  id: "createBorrowings",
  tag: "assignments",
  summary: "Lend a running job a free checkout of another repository on its own machine, held in the job's name until the job no longer runs. Asked with the control token or a unit's key, or with the job's own session token.",
  body: BorrowAsk,
  answers: [200: Borrowing, 201: Borrowing],
  codes: [
    "bad-request",
    "not-this-job",
    "no-job",
    "own-repository",
    "no-checkout-here",
    "checkout-held",
    "machine-room-held",
    "checkout-not-made",
  ],
});
