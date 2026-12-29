//! The paid calls a job made on its permits, as its report carries them (agency's docs/paid-calls.md,
//! 「In the report」).

use super::record::job_chain;
use agency_server::paid_calls::{self, MICROS, Permit};
use agency_server::places::Ground;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;

// `report` with the paid calls of the job and of those it was resumed from under it; unchanged where no permit
// was granted, or where they cannot be read.
pub(super) async fn with_paid_calls(ground: &Ground, id: i64, report: String) -> String {
  let permits = match job_chain(ground, id).await {
    Ok(jobs) => paid_calls::granted_to(&ground.db, &jobs).await.map_err(|why| why.to_string()),
    Err(why) => Err(why),
  };

  match permits {
    Ok(permits) if !permits.is_empty() => {
      let lines = permits.iter().map(line).collect::<Vec<_>>().join("\n");

      format!("{report}{}", fill_marks(&JOB_REVIEW.paid_calls_told, &[("permits", &lines)]))
    }
    Ok(_) => report,
    Err(why) => {
      eprintln!("job {id}: its paid calls were not read into its report: {why}");
      report
    }
  }
}

fn line(permit: &Permit) -> String {
  let limit = permit.usd_micros.map_or_else(String::new, |usd| {
    // A bound is stated as it was given, whole cents and finer.
    fill_marks(&JOB_REVIEW.paid_call_limit, &[("usd", &(usd as f64 / MICROS).to_string())])
  });
  let unknown = match permit.unpriced + permit.pending {
    0 => String::new(),
    calls => fill_marks(&JOB_REVIEW.paid_call_unknown, &[("calls", &calls.to_string())]),
  };

  fill_marks(
    &JOB_REVIEW.paid_call_one,
    &[
      ("permit", &permit.id.to_string()),
      ("model", &permit.model),
      ("key_file", &permit.key_file),
      ("used", &permit.used.to_string()),
      ("calls", &permit.calls.to_string()),
      ("spent", &paid_calls::dollars(permit.spent_micros)),
      ("limit", &limit),
      ("unknown", &unknown),
    ],
  )
}
