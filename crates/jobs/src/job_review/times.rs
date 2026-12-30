//! The time each stage of a job took, put under its report (agency's docs/job-review.md, 「The record」).

use super::plan::stage_key;
use super::standing::Standing;
use crate::stage_times;
use agency_server::places::Ground;

// `report` with the job's time by stage; unchanged where none was counted, or where it cannot be read.
pub(super) async fn with_stage_times(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  report: String,
) -> String {
  let pipeline = standing.pipeline();
  let key_of = |stage| stage_key(&pipeline, stage, standing.stages.len()).map(str::to_owned);

  match stage_times::told(&ground.db, id, agency_server::now_ms(), key_of).await {
    Ok(Some(section)) => format!("{report}{section}"),
    Ok(None) => report,
    Err(why) => {
      eprintln!("job {id}: its time by stage was not read into its report: {why}");
      report
    }
  }
}
