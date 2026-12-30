use super::heads::{held_checkouts, held_heads, keep_work_heads};
use super::plan::{part_handed, stage_key};
use super::run_on::uncommitted;
use super::standing::{Standing, standing};
use super::verify::work_checked;
use crate::control::refused;
use crate::pipeline_graph::{self};
use crate::same_files::NO_CHANGES_NOTE;
use agency_server::Refusal;
use agency_server::control::Refused;
use agency_server::job_facts::CLOSE;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use axum::http::StatusCode;
use bmo_agency_client::PlannedChange;
use policy::fill_marks;
use policy::job_handoff::JOB_HANDOFF;
use policy::job_review::JOB_REVIEW;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use store::run;

/// The settings row a job's word that the step its send works is done stands under, from `bmo job done` until the
/// send's end takes it (docs/job-review.md, 「The worker's word that the work is done」); the word of the branch at
/// `node` stands under a row of its own.
pub fn said_done_key(job: i64, node: Option<&str>) -> String {
  match node {
    Some(node) => format!("job_done:{job}:{node}"),
    None => format!("job_done:{job}"),
  }
}

/// Lets go every word of a job that its work is done: the job's own and each branch's.
pub async fn forget_said(db: &DatabaseConnection, id: i64) -> Result<(), Refusal> {
  let own = said_done_key(id, None);

  for node in agency_server::queue::settings::named(db, &format!("{own}:")).await? {
    agency_server::queue::settings::forget(db, &said_done_key(id, Some(&node))).await?;
  }

  agency_server::queue::settings::forget(db, &own).await
}

// A job's word that the step its send works is done, as `bmo job done` said it: where each checkout the job holds
// stood, and the checks owed once the change is live.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SaidDone {
  heads: BTreeMap<String, String>,
  #[serde(default)]
  live_checks: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  blocked: Option<String>,
  /// When the send first said it, in epoch milliseconds: the report is the answer that ended from then on.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  said_at: Option<i64>,
}

/// When the send under way said its step done, the word left standing for the send's end to take; none where it
/// said nothing or the word cannot be read.
pub(crate) async fn said_at(db: &DatabaseConnection, id: i64, node: Option<&str>) -> Option<i64> {
  match agency_server::queue::settings::get(db, &said_done_key(id, node)).await {
    Ok(kept) => serde_json::from_str::<SaidDone>(&kept?).ok()?.said_at,
    Err(why) => {
      eprintln!("job {id}: when its work was said done was not read: {}", why.detail);

      None
    }
  }
}

/// What a send's end made of the word that its work is done (docs/job-review.md, 「The worker's word that the work
/// is done」): never said, said and then left behind by a checkout that moved, or standing with the checks owed once
/// the change is live that it named.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Said {
  #[default]
  Unsaid,
  Moved,
  Stands {
    live_checks: Vec<String>,
  },
  /// The word that work is left which only the supervisor can unblock: what blocks it and the answer needed.
  Blocked {
    why: String,
  },
}

impl Said {
  // Whether the send came back without a word that stands, and without one that it is blocked.
  pub(super) fn left_undone(&self) -> bool {
    matches!(self, Self::Unsaid | Self::Moved)
  }
}

/// The word that the step the job's send works is done, said with `bmo job done` (docs/job-review.md, 「The
/// worker's word that the work is done」): refused while a checkout the job holds keeps files no commit took, else
/// kept with where each checkout stands and the checks owed once the change is live, for the send's end to take.
/// The word of a branch's send names its `node` and is kept apart. Answers where each checkout stands.
#[allow(clippy::too_many_arguments)]
pub async fn say_done(
  ground: &Ground,
  id: i64,
  node: Option<&str>,
  live_checks: Vec<String>,
  parts: Vec<String>,
  part_repositories: Vec<String>,
  blocked: Option<String>,
  did_part: Option<i64>,
  changes: Option<Vec<PlannedChange>>,
) -> Result<(BTreeMap<String, String>, Option<Vec<PlannedChange>>), Refused> {
  let standing = standing(&ground.db, id).await?;

  let pipeline = standing.pipeline();
  let under_way =
    node.or_else(|| stage_key(&pipeline, standing.stage.unwrap_or_default(), standing.stages.len()));

  // Only the investigation divides the work: the parts are what its report hands every implementation after it.
  let start = pipeline_graph::start(&pipeline).map(|node| node.key.as_str());

  if !parts.is_empty() && under_way != start {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-investigation",
      format!(
        "job {id} is not at its investigation, so only the investigation divides the work: say the word without \
         --part"
      ),
    ));
  }

  if changes.as_ref().is_some_and(|changes| !changes.is_empty()) && under_way != start {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-investigation",
      format!(
        "job {id} is not at its investigation, so only the investigation names the files to be changed: say the \
         word without --changes"
      ),
    ));
  }

  // The checks owed once the change is live were named as the work ended, so the close names them no second time.
  if standing.step.as_deref() == Some(CLOSE) && !live_checks.is_empty() {
    return Err(refused(
      StatusCode::UNPROCESSABLE_ENTITY,
      "close-names-no-check",
      "the close's send names no check owed once the change is live: those were named as the work ended, so say it \
       again without --live-check"
        .to_owned(),
    ));
  }

  // A part's send says which part it carried out, before anything of its checkouts is looked at: a part that changes
  // no file is done all the same, and a part whose word names another is not the one the send was handed. A blocked
  // word says its part is not done, so it carries no part's number.
  let handed = match (node, standing.step.as_deref() == Some(CLOSE), &blocked) {
    (None, false, None) => standing.stage.and_then(|stage| part_handed(&standing, stage)),
    _ => None,
  };

  match (handed, did_part) {
    (Some((index, _, _)), Some(said)) if i64::try_from(index) == Ok(said) => {}
    (Some((index, count, part)), said) => {
      let said = said.map_or_else(|| "no part".to_owned(), |number| format!("part {number}"));

      return Err(refused(
        StatusCode::CONFLICT,
        "not-this-part",
        format!(
          "this send was handed part {index} of {count}, {part}, and the word names {said}: carry out part {index}, \
           commit what it changes, and say it again with --did-part {index}; where only a decision of your \
           supervisor's lets it go on, say `bmo job done --blocked '<what blocks it and the answer needed>'`"
        ),
      ));
    }
    (None, Some(number)) => {
      return Err(refused(
        StatusCode::CONFLICT,
        "no-part",
        format!(
          "job {id}'s send was handed no part of the work, so it names none: say the word again without \
           --did-part {number}"
        ),
      ));
    }
    (None, None) => {}
  }

  let found = uncommitted(&held_checkouts(&ground.db, id, standing.assignment).await).await;

  if !found.is_empty() {
    return Err(refused(
      StatusCode::CONFLICT,
      "uncommitted",
      format!(
        "files stand outside a commit, so the work is not said to be done; commit them, or take out what does not \
         belong to the work, and say it again:\n{}",
        found.join("\n")
      ),
    ));
  }

  // Where the checkouts stood before the checks ran is what the word keeps.
  let heads = held_heads(&ground.db, id, &standing).await;

  if node.is_none() && blocked.is_none() && standing.step.as_deref() != Some(CLOSE) {
    work_checked(ground, id, &standing, &heads).await?;
  }

  // The parts the investigation named stand on the job before the word does, so the send's end reads both
  // (docs/job-review.md, 「Parts」). A word said again without them keeps the ones it named before.
  if !parts.is_empty() {
    let kept = serde_json::to_string(&parts).map_err(Refused::failed)?;
    let repositories = (!part_repositories.is_empty())
      .then(|| serde_json::to_string(&part_repositories))
      .transpose()
      .map_err(Refused::failed)?;

    run(
      &ground.db,
      r#"UPDATE "jobs" SET "review_parts" = $1, "review_part_repositories" = $2 WHERE "id" = $3"#,
      vec![kept.into(), repositories.into(), id.into()],
    )
    .await
    .map_err(|why| Refused::failed(why.detail))?;
  }

  let investigated = node.is_none() && blocked.is_none() && under_way == start;
  let changes = match changes.filter(|_| investigated) {
    Some(changes) => Some(keep_changes(ground, id, standing.item, changes).await?),
    None => None,
  };

  keep_work_heads(&ground.db, id, standing.assignment, &heads).await?;
  let said = SaidDone {
    heads: heads.clone(),
    live_checks,
    blocked,
    said_at: said_at(&ground.db, id, node).await.or_else(|| Some(agency_server::now_ms())),
  };
  let kept = serde_json::to_string(&said).map_err(Refused::failed)?;

  agency_server::queue::settings::set(&ground.db, &said_done_key(id, node), &kept)
    .await
    .map_err(|why| Refused::failed(why.detail))?;

  Ok((heads, changes))
}

// The files the investigation named kept on the item. An investigation that names none is said once on the item's
// record, so how often that happens can be counted later.
async fn keep_changes(
  ground: &Ground,
  id: i64,
  item: i64,
  changes: Vec<PlannedChange>,
) -> Result<Vec<PlannedChange>, Refused> {
  let (kept, first) =
    crate::same_files::declared(&ground.db, item, changes).await.map_err(Refused::failed)?;

  if first
    && kept.is_empty()
    && let Some(service) = JobService::of(ground.vars())
  {
    let note = serde_json::json!({
      "text": format!("Job {id}'s investigation named no file to be changed, so it waits for no other job's."),
      "actorName": JOB_HANDOFF.actor,
      "labels": { "kind": NO_CHANGES_NOTE, "job": id.to_string() },
    });
    let posted = service.call(reqwest::Method::POST, &format!("/items/{item}/notes"), Some(&note)).await;

    if let Err(why) = posted {
      eprintln!("job {id}: that no file was named was not noted on item {item}: {why}");
    }
  }

  Ok(kept)
}

/// The words the close's send goes out with: the close the review permitted, `permitted`, and how the send says
/// that it merged, naming no check (docs/job-review.md, 「The worker's word that the work is done」).
pub fn close_words(permitted: &str) -> String {
  format!(
    "{}{}",
    fill_marks(&JOB_REVIEW.close_ask, &[("permitted", permitted)]),
    JOB_REVIEW.close_done_ask
  )
}

// What the send that just ended made of the word that its work is done, the word taken so that no later send reads
// it: it stands where every checkout the job holds stands where it stood as the word was said.
pub(crate) async fn heard_said(
  db: &DatabaseConnection,
  id: i64,
  standing: &Standing,
  node: Option<&str>,
) -> Said {
  let kept = match agency_server::queue::settings::take(db, &said_done_key(id, node)).await {
    Ok(Some(kept)) => kept,
    Ok(None) => return Said::Unsaid,
    Err(why) => {
      eprintln!("job {id}: its word that the work is done was not read: {}", why.detail);

      return Said::Unsaid;
    }
  };
  let Ok(said) = serde_json::from_str::<SaidDone>(&kept) else {
    return Said::Unsaid;
  };

  if held_heads(db, id, standing).await != said.heads {
    return Said::Moved;
  }

  if let Some(why) = said.blocked {
    return Said::Blocked { why };
  }

  Said::Stands {
    live_checks: said.live_checks,
  }
}
