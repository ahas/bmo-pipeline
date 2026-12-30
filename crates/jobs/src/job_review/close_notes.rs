//! The notes written while a job was verified, carried behind its close's instruction (agency's
//! docs/job-review.md, 「The close's send」). A note no send took yet goes with the next send as every word does,
//! so these are the ones a send of the verification already took.

use std::collections::BTreeSet;

use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use store::all;

use super::record::service_of;
use super::words::reviews_of;
use agency_server::places::Ground;

/// What the close's instruction is followed by, empty where no note of the verification was taken; an error where
/// the record or the notes could not be read.
pub(super) async fn close_notes(ground: &Ground, id: i64, item: i64) -> Result<String, String> {
  let taken: BTreeSet<i64> = all(
    &ground.db,
    r#"SELECT "note_id" FROM "job_words"
         WHERE "job_id" = $1 AND "note_id" IS NOT NULL AND "handed_at" IS NOT NULL"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.detail)?
  .iter()
  .filter_map(|row| row.try_get::<i64>("", "note_id").ok())
  .collect();
  let Some(service) = service_of(ground.vars()).filter(|_| !taken.is_empty()) else {
    return Ok(String::new());
  };
  let page = reviews_of(&service, item, id).await?;
  let reports: Vec<_> = page["items"]
    .as_array()
    .into_iter()
    .flatten()
    .filter(|entry| entry["kind"] == "report" && entry["stage"].is_i64())
    .collect();
  let Some(last) = reports.last() else { return Ok(String::new()) };
  // The verification began once the latest report of another stage was in.
  let since = reports
    .iter()
    .rev()
    .find(|entry| entry["stage"] != last["stage"])
    .and_then(|entry| entry["createdAt"].as_i64())
    .unwrap_or_default();
  let notes: Vec<_> = service
    .every_page(&format!("/items/{item}/notes"), &[])
    .await?
    .into_iter()
    .filter(|note| note["id"].as_i64().is_some_and(|id| taken.contains(&id)))
    .filter(|note| note["createdAt"].as_i64().unwrap_or_default() > since)
    .collect();

  if notes.is_empty() {
    return Ok(String::new());
  }

  let texts = notes
    .iter()
    .map(|note| note["text"].as_str().unwrap_or_default().trim().to_owned())
    .collect();
  let texts = agency_server::worker_english::english(ground.peers.gate.as_ref(), texts).await;
  let said: String = notes
    .iter()
    .zip(texts)
    .map(|(note, text)| {
      let actor = note["actorName"].as_str().unwrap_or_default();

      format!("\n\n{}", fill_marks(&JOB_REVIEW.close_note, &[("actor", actor), ("note", &text)]))
    })
    .collect();

  Ok(format!("\n\n{}", fill_marks(&JOB_REVIEW.close_notes, &[("notes", &said)])))
}
