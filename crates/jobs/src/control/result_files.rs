//! The files a job's word that its work is done names as made for whoever asked for the work (docs/job-review.md,
//! 「The worker's word that the work is done」): each stands on the job's own ground, and its name and SHA-256 are
//! kept on the job.

use std::path::{Component, Path, PathBuf};

use axum::http::StatusCode;
use bmo_agency_client::{JobResult, ResultFile};
use policy::job_review::JOB_REVIEW;
use sea_orm::DatabaseConnection;
use store::{one, run};

use crate::control::{bad_request, refused};
use crate::job_review::{checkout_names, held_checkouts};
use agency_server::control::Refused;
use agency_server::places::{Ground, dev};

/// Refused where the word names more files than one may, or one without a name or a SHA-256.
pub(super) fn shaped(files: &[ResultFile]) -> Result<(), Refused> {
  if files.len() > JOB_REVIEW.results_most {
    return Err(bad_request(format!(
      "a word that work is done names at most {} result files",
      JOB_REVIEW.results_most
    )));
  }

  let unnamed = |file: &ResultFile| {
    file.name.trim().is_empty()
      || file.sha256.len() != 64
      || !file.sha256.bytes().all(|digit| digit.is_ascii_hexdigit())
  };

  if files.iter().any(unnamed) {
    return Err(bad_request(
      "a result file has a name and a SHA-256 of 64 hexadecimal digits".to_owned(),
    ));
  }

  Ok(())
}

/// Refused where a file stands neither in a checkout the job holds nor in the item's folder of one of their
/// workbenches.
pub(super) async fn on_job_ground(ground: &Ground, job: i64, files: &[ResultFile]) -> Result<(), Refused> {
  if files.is_empty() {
    return Ok(());
  }

  let row = one(
    &ground.db,
    r#"SELECT "item_id", "assignment_id" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await?
  .ok_or_else(|| Refused::failed(format!("job {job}: the store holds no such job")))?;
  let item: i64 = row.try_get("", "item_id")?;
  let assignment: i64 = row.try_get("", "assignment_id")?;
  let checkouts = held_checkouts(&ground.db, job, assignment).await;
  let scratches = checkout_names(&ground.db, job, assignment)
    .await
    .into_iter()
    .map(|name| dev::item_scratches(ground, &name).join(item.to_string()));
  // A root that does not stand holds no file.
  let roots: Vec<PathBuf> = checkouts
    .into_iter()
    .map(|(_, path)| path)
    .chain(scratches)
    .filter_map(|root| std::fs::canonicalize(root).ok())
    .collect();

  for file in files {
    let path = Path::new(&file.path);
    let inside = path.is_absolute()
      && !path.components().any(|part| part == Component::ParentDir)
      && roots.iter().any(|root| path.starts_with(root));

    if !inside {
      return Err(refused(
        StatusCode::UNPROCESSABLE_ENTITY,
        "result-outside",
        format!(
          "the result {} stands outside this job's ground: a result is a file in a checkout the job holds or in the \
           item's folder of its workbench; put it there and name it again",
          file.path
        ),
      ));
    }
  }

  Ok(())
}

/// The files added to those the job keeps, each content once, in one statement so that branches saying their words
/// at once lose none.
pub(super) async fn keep(
  db: &DatabaseConnection,
  job: i64,
  files: Vec<ResultFile>,
) -> Result<Vec<JobResult>, Refused> {
  let named: Vec<JobResult> = files
    .into_iter()
    .map(|file| JobResult {
      name: file.name,
      sha256: file.sha256.to_ascii_lowercase(),
    })
    .collect();

  if !named.is_empty() {
    let added = serde_json::to_string(&named).map_err(Refused::failed)?;

    run(
      db,
      r#"UPDATE "jobs" SET "results" = (
           SELECT jsonb_agg("entry" ORDER BY "at")::text FROM (
             SELECT DISTINCT ON ("entry" ->> 'sha256') "entry", "at"
             FROM jsonb_array_elements(COALESCE("jobs"."results", '[]')::jsonb || $1::jsonb)
               WITH ORDINALITY AS "named"("entry", "at")
             ORDER BY "entry" ->> 'sha256', "at"
           ) AS "kept"
         ) WHERE "id" = $2"#,
      vec![added.into(), job.into()],
    )
    .await
    .map_err(|why| Refused::failed(why.detail))?;
  }

  Ok(named)
}
