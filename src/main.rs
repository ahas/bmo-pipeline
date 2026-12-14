//! The job pipeline in a process of its own beside agency's server (agency's `agency_jobs::apart`).

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
  agency_jobs::apart::run().await
}
