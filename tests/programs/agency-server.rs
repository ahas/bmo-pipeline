//! Agency's server with the job pipeline over it in one process, as the pipeline's tests stand it.

use std::process::ExitCode;
use std::sync::Arc;

#[tokio::main]
async fn main() -> ExitCode {
  agency_server::program::run(Arc::new(agency_jobs::Pipeline)).await
}
