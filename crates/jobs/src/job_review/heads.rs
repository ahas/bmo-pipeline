use super::run_on::open_files;
use super::standing::Standing;
use crate::watches::{closes, deploy_flush};
use agency_server::control::Refused;
use agency_server::queue::holds::JOB_HOLDER;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use store::{all, one};

// The labels of a report's entry: the heads its job's checkouts stand on.
pub(crate) async fn head_labels(db: &DatabaseConnection, id: i64, standing: &Standing) -> Value {
  let mut labels = json!({});
  tell_heads(&mut labels, held_heads(db, id, standing).await);

  labels
}

/// The settings row the heads a job's words named stand under, one per repository, until the close that is handed
/// them or the job's end (agency's docs/job-review.md, 「The close's send」).
pub(crate) fn work_heads_key(job: i64) -> String {
  format!("job_heads:{job}")
}

/// The settings row the close last handed to a job stands under, until a work send or the job's end (agency's
/// docs/job-review.md, 「The close's send」).
pub(crate) fn handed_close_key(job: i64) -> String {
  format!("job_close:{job}")
}

/// The commit the handed close was permitted to merge per repository, and whether the supervisor was asked over it.
#[derive(Serialize, Deserialize)]
pub(super) struct HandedClose {
  pub(super) commits: BTreeMap<String, String>,
  pub(super) asked: bool,
}

pub(super) async fn handed_close(db: &DatabaseConnection, job: i64) -> Option<HandedClose> {
  match agency_server::queue::settings::get(db, &handed_close_key(job)).await {
    Ok(kept) => kept.and_then(|kept| serde_json::from_str(&kept).ok()),
    Err(why) => {
      eprintln!("job {job}: the close it was handed was not read: {}", why.detail);

      None
    }
  }
}

pub(super) async fn set_handed_close(
  db: &DatabaseConnection,
  job: i64,
  handed: &HandedClose,
) -> Result<(), Refused> {
  let handed = serde_json::to_string(handed).map_err(Refused::failed)?;

  agency_server::queue::settings::set(db, &handed_close_key(job), &handed)
    .await
    .map_err(|why| Refused::failed(why.detail))
}

pub(super) async fn forget_handed_close(db: &DatabaseConnection, job: i64) -> Result<(), Refused> {
  agency_server::queue::settings::forget(db, &handed_close_key(job))
    .await
    .map_err(|why| Refused::failed(why.detail))
}

async fn work_heads(db: &DatabaseConnection, job: i64) -> BTreeMap<String, String> {
  match agency_server::queue::settings::get(db, &work_heads_key(job)).await {
    Ok(kept) => kept.and_then(|kept| serde_json::from_str(&kept).ok()).unwrap_or_default(),
    Err(why) => {
      eprintln!("job {job}: the heads its words named were not read: {}", why.detail);

      BTreeMap::new()
    }
  }
}

async fn set_work_heads(
  db: &DatabaseConnection,
  job: i64,
  kept: &BTreeMap<String, String>,
) -> Result<(), Refused> {
  let kept = serde_json::to_string(kept).map_err(Refused::failed)?;

  agency_server::queue::settings::set(db, &work_heads_key(job), &kept)
    .await
    .map_err(|why| Refused::failed(why.detail))
}

// The heads a word names kept beside the earlier ones, so a checkout that later leaves a commit behind still owes it.
pub(super) async fn keep_work_heads(
  db: &DatabaseConnection,
  job: i64,
  assignment: i64,
  heads: &BTreeMap<String, String>,
) -> Result<(), Refused> {
  let mut kept = work_heads(db, job).await;

  for (repository, checkout) in held_checkouts(db, job, assignment).await {
    let Some(head) = heads.get(&repository) else { continue };

    if let Some(before) = kept.get(&repository)
      && !takes_place(&checkout, head, before).await
    {
      continue;
    }

    kept.insert(repository, head.clone());
  }

  set_work_heads(db, job, &kept).await
}

// A head with no commit of its own never takes the place of a kept one main lacks; one that rewrote it does.
async fn takes_place(checkout: &std::path::Path, head: &str, before: &str) -> bool {
  use crate::watches::deploy_flush::Deployments as _;

  if agency_server::deployed::held_by(checkout, before, head).await == Some(true) {
    return true;
  }

  let Ok(main) = deploy_flush::Testbed.main_commit(checkout).await else { return false };

  main_holds_content(checkout, before, &main).await == Some(true)
    || main_holds(checkout, head, &main).await == Some(false)
}

// The close rebases what it is handed, so a kept head the checkout carries into it is let go: main then holds it
// under another name, and it would be owed a second time.
pub(super) async fn let_carried_heads_go(
  db: &DatabaseConnection,
  job: i64,
  assignment: i64,
) -> Result<(), Refused> {
  let mut kept = work_heads(db, job).await;

  for (repository, checkout) in held_checkouts(db, job, assignment).await {
    let (Some(commit), Ok(head)) = (kept.get(&repository), read_head(&checkout).await) else {
      continue;
    };

    if agency_server::deployed::held_by(&checkout, commit, &head).await == Some(true) {
      kept.remove(&repository);
    }
  }

  set_work_heads(db, job, &kept).await
}

/// The key a report entry's commit for one repository stands under. An entry's labels are the job service's
/// metadata of strings, which refuses any other value, so what the review holds per repository takes a key of its
/// own rather than a structure (docs/job-review.md, 「The record」).
pub(super) const HEAD_LABEL: &str = "head.";

fn head_key(repository: &str) -> String {
  format!("{HEAD_LABEL}{repository}")
}

/// Writes where each checkout stood as one string label per repository.
pub(super) fn tell_heads(labels: &mut Value, heads: BTreeMap<String, String>) {
  let held = labels.as_object_mut().expect("the review writes its labels as an object");

  for (repository, head) in heads {
    held.insert(head_key(&repository), Value::String(head));
  }
}

// What a stage that ran on whole is entered with: the mark, and where each checkout stood.
pub(super) async fn ran_on_labels(db: &DatabaseConnection, id: i64, standing: &Standing) -> Value {
  let mut labels = json!({ "ran_on": "whole" });
  let heads = held_heads(db, id, standing).await;

  tell_heads(&mut labels, heads);

  labels
}

// Where each checkout the job holds stood as the report was written: the commit the next step's commits are told
// from, and what its own report stands on.
pub(super) async fn held_heads(
  db: &DatabaseConnection,
  id: i64,
  standing: &Standing,
) -> BTreeMap<String, String> {
  let mut heads = BTreeMap::new();

  for (repository, checkout) in held_checkouts(db, id, standing.assignment).await {
    if let Ok(head) = read_head(&checkout).await {
      heads.insert(repository, head);
    }
  }

  heads
}

// Where the job's change still stands outside the main branch of the repository it belongs to: each checkout it
// holds whose head that main does not hold, by the name its close writes its record under. A commit a word named
// whose content main lacks and the head has left is owed in the head's place, the checkout fast-forwarded to it
// where it can be. A git reading that cannot be made holds no work back: the close is not owed, and a close the
// worker asks for is answered by the job service's own refusal.
pub(super) async fn unmerged(db: &DatabaseConnection, job: i64, assignment: i64) -> Vec<closes::Close> {
  use crate::watches::deploy_flush::Deployments as _;

  let kept = work_heads(db, job).await;
  let mut owed = Vec::new();

  for (repository, checkout) in held_checkouts(db, job, assignment).await {
    let Ok(mut head) = read_head(&checkout).await else { continue };
    let Ok(main) = deploy_flush::Testbed.main_commit(&checkout).await else { continue };

    if let Some(left) = kept.get(&repository)
      && agency_server::deployed::held_by(&checkout, left, &head).await == Some(false)
      && main_holds_content(&checkout, left, &main).await == Some(false)
    {
      match brought_forward(&checkout, left).await {
        Ok(()) => println!("job {job}: {repository} had left {left}, and was fast-forwarded to it"),
        Err(why) => eprintln!(
          "job {job}: {repository} stands at {head} without {left}, which its main lacks and is still owed: {why}"
        ),
      }

      head.clone_from(left);
    }

    if main_holds(&checkout, &head, &main).await == Some(true) {
      continue;
    }

    owed.push(closes::Close {
      repository: Some(repository),
      phase: closes::OPEN.to_owned(),
      commit: Some(head),
    });
  }

  owed
}

// Whether the remote's main, standing at `main`, holds `commit`; none where git cannot tell. A main another merge
// moved on may not stand in the checkout yet, so it is fetched before the commit counts as outside it.
pub(crate) async fn main_holds(checkout: &std::path::Path, commit: &str, main: &str) -> Option<bool> {
  let held = agency_server::deployed::held_by(checkout, commit, main).await;

  if held.is_some() {
    return held;
  }

  deploy_flush::fetch_main(checkout).await;
  agency_server::deployed::held_by(checkout, commit, main).await
}

// Whether main, standing at `main`, holds what `commit` changes, though a rebase gave it another name there; none
// where git cannot tell. The patches tell a change main has since written over, the merge one whose patch reads
// otherwise for a line changed beside it.
async fn main_holds_content(checkout: &std::path::Path, commit: &str, main: &str) -> Option<bool> {
  if main_holds(checkout, commit, main).await? {
    return Some(true);
  }

  Some(patches_taken(checkout, commit, main).await || merge_adds_nothing(checkout, commit, main).await)
}

// Whether main took every commit of `commit` it lacks as a patch of its own; a merge has no patch to compare.
async fn patches_taken(checkout: &std::path::Path, commit: &str, main: &str) -> bool {
  let range = format!("{main}..{commit}");
  let merges = git_said(checkout, &["rev-list", "--merges", &range]).await;

  if merges.is_none_or(|merges| !merges.is_empty()) {
    return false;
  }

  git_said(checkout, &["cherry", main, commit])
    .await
    .is_some_and(|said| said.lines().all(|line| line.starts_with('-')))
}

// Whether merging `commit` into main would leave main's tree as it stands; a conflict fails the merge.
async fn merge_adds_nothing(checkout: &std::path::Path, commit: &str, main: &str) -> bool {
  let merged = git_said(checkout, &["merge-tree", "--write-tree", main, commit]).await;

  merged.is_some() && merged == git_said(checkout, &["rev-parse", &format!("{main}^{{tree}}")]).await
}

// What a git reading in `checkout` printed; none where git did not run or refused.
async fn git_said(checkout: &std::path::Path, args: &[&str]) -> Option<String> {
  let output = tokio::process::Command::new("git")
    .args(args)
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .ok()?;

  output
    .status
    .success()
    .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

// The checkout fast-forwarded to `commit`, where it holds no file outside a commit and its head stands behind it.
async fn brought_forward(checkout: &std::path::Path, commit: &str) -> Result<(), String> {
  if !open_files(checkout).await?.is_empty() {
    return Err("it holds files outside a commit".to_owned());
  }

  let output = tokio::process::Command::new("git")
    .args(["merge", "--ff-only", "--quiet", commit])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
  }

  Ok(())
}

// The checkouts the job holds, each with the repository name its close writes under: the name its testbed
// declaration gives, else the name of the repository row its checkout stands for.
pub async fn held_checkouts(
  db: &DatabaseConnection,
  job: i64,
  assignment: i64,
) -> Vec<(String, std::path::PathBuf)> {
  let mut held = Vec::new();

  for name in checkout_names(db, job, assignment).await {
    let Ok(Some(path)) = agency_server::worker_session::records::checkout_path(db, &name).await else {
      continue;
    };
    let path = std::path::PathBuf::from(&path);
    let repository = repository_name(db, &name, &path).await;

    held.push((repository, path));
  }

  held
}

/// The names of the checkouts the job holds: the one its own assignment took and every one lent to it while it
/// runs. A loan is read by the job's own holder name, never by the holder of its own assignment — that holder is
/// the seat or a supervisor, which may hold several jobs at the same time, so reading the loans by it would pull
/// in another job's checkout and miss this job's. The two readings `verbs::job_guard::checkouts` and
/// `control::loans` make are these (docs/job-review.md, 「The close's send」).
pub async fn checkout_names(db: &DatabaseConnection, job: i64, assignment: i64) -> Vec<String> {
  let mut names: Vec<String> = Vec::new();

  let own = one(
    db,
    r#"SELECT "worker_name" FROM "assignments" WHERE "id" = $1"#,
    vec![assignment.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<String>("", "worker_name").ok());

  if let Some(name) = own {
    names.push(name);
  }

  match all(
    db,
    r#"SELECT "worker_name" FROM "assignments"
        WHERE "holder_name" = $1 AND "state" IN ('held', 'running')"#,
    vec![format!("{JOB_HOLDER}{job}").into()],
  )
  .await
  {
    Ok(rows) => {
      for row in rows {
        let Ok(name) = row.try_get::<String>("", "worker_name") else { continue };

        if !names.contains(&name) {
          names.push(name);
        }
      }
    }
    Err(why) => eprintln!("job {job}'s loans were not read: {}", why.detail),
  }

  names
}

// The commit a checkout stands at.
pub(crate) async fn read_head(checkout: &std::path::Path) -> Result<String, String> {
  let output = tokio::process::Command::new("git")
    .args(["rev-parse", "HEAD"])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
  }

  Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

// The repository a checkout stands for: the name its testbed declaration gives, else the name of its repository
// row, else the checkout's own name.
pub(super) async fn checkout_repository(db: &DatabaseConnection, worker: &str) -> String {
  match agency_server::worker_session::records::checkout_path(db, worker).await {
    Ok(Some(path)) => repository_name(db, worker, std::path::Path::new(&path)).await,
    _ => worker.to_owned(),
  }
}

async fn repository_name(db: &DatabaseConnection, worker: &str, path: &std::path::Path) -> String {
  if let Some(declared) = agency_server::deployed::declared_name(path) {
    return declared;
  }

  match agency_server::queue::workers::repository_of(db, worker).await {
    Ok(Some(row)) => row.name,
    _ => worker.to_owned(),
  }
}
