use super::run_on::{open_files, open_files_each, under_git};
use super::standing::Standing;
use crate::watches::{closes, deploy_flush};
use agency_server::control::Refused;
use agency_server::places::loan_branch::{is_job_branch, job_branch, standing_branch};
use agency_server::queue::holds::{JOB_HOLDER, base_of};
use agency_server::queue::workers::workers;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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

async fn read_work_heads(db: &DatabaseConnection, job: i64) -> Result<BTreeMap<String, String>, String> {
  let kept = agency_server::queue::settings::get(db, &work_heads_key(job))
    .await
    .map_err(|why| format!("the heads its words named were not read: {}", why.detail))?;

  Ok(kept.and_then(|kept| serde_json::from_str(&kept).ok()).unwrap_or_default())
}

async fn work_heads(db: &DatabaseConnection, job: i64) -> BTreeMap<String, String> {
  read_work_heads(db, job).await.unwrap_or_else(|why| {
    eprintln!("job {job}: {why}");

    BTreeMap::new()
  })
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

// The close rebases what it is handed, so a kept head the job's commit carries into it is let go: main then holds
// it under another name, and it would be owed a second time.
pub(super) async fn let_carried_heads_go(
  db: &DatabaseConnection,
  job: i64,
  standing: &Standing,
) -> Result<(), Refused> {
  let readings = match readings(db, job, standing).await {
    Ok(readings) => readings,
    Err(why) => {
      eprintln!("job {job}: no kept head was let go: {why}");

      return Ok(());
    }
  };
  let mut kept = work_heads(db, job).await;

  for reading in readings {
    let Some(commit) = kept.get(&reading.repository) else { continue };
    let Ok(Some(head)) = reading.commit(standing.item).await else { continue };

    if agency_server::deployed::held_by(&reading.folder, commit, &head).await == Some(true) {
      kept.remove(&reading.repository);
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

// How the job's git checkouts stand, by repository: each head, then every file outside a commit with its size and
// modification time. None where a git checkout cannot be read or there is none to read, so neither counts as unmoved.
pub(super) async fn checkout_states(
  db: &DatabaseConnection,
  id: i64,
  assignment: i64,
) -> Option<BTreeMap<String, String>> {
  let mut states = BTreeMap::new();

  for (repository, checkout) in held_checkouts(db, id, assignment).await {
    if !checkout.is_dir() || !under_git(&checkout) {
      continue;
    }

    let top = git_answer(&checkout, &["rev-parse", "--show-toplevel"]).await.ok()??;
    let mut state = read_head(&checkout).await.ok()?;

    for file in open_files_each(&checkout).await.ok()? {
      let stamp = match std::fs::symlink_metadata(Path::new(&top).join(&file)) {
        Ok(found) => format!("{} {:?}", found.len(), found.modified().ok()?),
        Err(why) if why.kind() == std::io::ErrorKind::NotFound => "gone".to_owned(),
        Err(_) => return None,
      };

      state.push_str(&format!("\0{file}\0{stamp}"));
    }

    states.insert(repository, state);
  }

  (!states.is_empty()).then_some(states)
}

// How the job has the checkout one of its repositories is read in.
#[derive(Clone, Copy, PartialEq)]
enum Tenure {
  Held,
  // A loan given back: another job may work in its folder.
  GivenBack,
  // The job's own checkout, given up while its review waits on an answer: another job may work in it.
  GivenUp,
}

// Where one repository's commit of the job is read.
struct Reading {
  repository: String,
  folder: PathBuf,
  tenure: Tenure,
}

impl Reading {
  // The job's commit: the head of a checkout it holds, else the tip of its branch, which stays whoever works in
  // the folder. Its own checkout without that branch still answers its head, unless another job's branch is on it.
  async fn commit(&self, item: i64) -> Result<Option<String>, String> {
    if self.tenure != Tenure::Held {
      let branch = format!("refs/heads/{}", job_branch(item));
      let tip = git_answer(&self.folder, &["rev-parse", "--verify", "--quiet", &branch]).await?;

      if tip.is_some() || self.tenure == Tenure::GivenBack || on_another_job_s_branch(&self.folder, item) {
        return Ok(tip);
      }
    }

    read_head(&self.folder).await.map(Some)
  }
}

pub(super) fn on_another_job_s_branch(folder: &Path, item: i64) -> bool {
  folder
    .to_str()
    .and_then(standing_branch)
    .is_some_and(|branch| is_job_branch(&branch) && branch != job_branch(item))
}

// One reading per repository the job holds or gave back: the checkouts it holds, then its own where its review
// gave it up, then each loan given back of a repository it does not hold again.
async fn readings(db: &DatabaseConnection, job: i64, standing: &Standing) -> Result<Vec<Reading>, String> {
  let unread = |why: store::Fault| format!("the job's checkouts were not read: {}", why.detail);
  let own = one(
    db,
    r#"SELECT "worker_name" FROM "assignments" WHERE "id" = $1"#,
    vec![standing.assignment.into()],
  )
  .await
  .map_err(unread)?
  .and_then(|row| row.try_get::<String>("", "worker_name").ok());
  let loans = all(
    db,
    r#"SELECT "worker_name", "state" IN ('held', 'running') AND "returning_at" IS NULL AS "holds"
         FROM "assignments"
        WHERE "holder_name" = $1 AND ("state" IN ('held', 'running') OR "returning_at" IS NOT NULL)
        ORDER BY "id""#,
    vec![format!("{JOB_HOLDER}{job}").into()],
  )
  .await
  .map_err(unread)?;
  let mut checkouts: Vec<(String, Tenure)> = own
    .into_iter()
    .map(|name| (name, if standing.parked { Tenure::GivenUp } else { Tenure::Held }))
    .collect();

  for row in loans {
    let name: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
    let holds: bool = row.try_get("", "holds").map_err(|why| why.to_string())?;

    checkouts.push((name, if holds { Tenure::Held } else { Tenure::GivenBack }));
  }

  checkouts.sort_by_key(|(_, tenure)| *tenure != Tenure::Held);

  let known = workers(db)
    .await
    .map_err(|why| format!("the job's checkouts were not read: {}", why.detail))?;
  let mut readings: Vec<Reading> = Vec::new();

  for (name, tenure) in checkouts {
    let path = agency_server::worker_session::records::checkout_path(db, &name)
      .await
      .map_err(|why| format!("{name}: its folder was not read: {}", why.detail))?;
    let Some(mut folder) = path.map(PathBuf::from) else { continue };
    let mut tenure = tenure;

    if tenure != Tenure::Held
      && !folder.is_dir()
      && let Some(checkout) = known.iter().find(|checkout| checkout.name == name && checkout.node.is_none())
      && let Some(base) = base_of(&known, checkout)
    {
      folder = PathBuf::from(base);
      // The base's head is never the job's commit, so only the branch is read there.
      tenure = Tenure::GivenBack;
    }

    let repository = repository_name(db, &name, &folder).await;

    if !readings.iter().any(|reading| reading.repository == repository) {
      readings.push(Reading {
        repository,
        folder,
        tenure,
      });
    }
  }

  Ok(readings)
}

// Where the job's change still stands outside the main branch of the repository it belongs to: each repository it
// holds or gave back whose commit that main does not hold, by the name its close writes its record under. A commit
// a word named whose content main lacks and the job's commit has left is owed in its place, a held checkout
// fast-forwarded to it where it can be. A repository that cannot be read fails the whole reading, so no part of the
// change is permitted or taken for merged without the rest.
pub(super) async fn unmerged(
  db: &DatabaseConnection,
  job: i64,
  standing: &Standing,
) -> Result<Vec<closes::Close>, String> {
  let kept = read_work_heads(db, job).await?;
  let mut owed = Vec::new();

  for reading in readings(db, job, standing).await? {
    let commit = owed_commit(job, standing.item, &reading, kept.get(&reading.repository))
      .await
      .map_err(|why| format!("{}: {why}", reading.repository))?;

    if commit.is_some() {
      owed.push(closes::Close {
        repository: Some(reading.repository),
        phase: closes::OPEN.to_owned(),
        commit,
      });
    }
  }

  Ok(owed)
}

async fn owed_commit(
  job: i64,
  item: i64,
  reading: &Reading,
  left: Option<&String>,
) -> Result<Option<String>, String> {
  let Reading {
    repository,
    folder,
    tenure,
  } = reading;
  let Some(main) = main_to_merge_into(folder).await? else { return Ok(None) };
  let mut head = reading.commit(item).await?;

  if let Some(left) = left {
    let carried = match &head {
      Some(head) => agency_server::deployed::held_by(folder, left, head).await == Some(true),
      None => false,
    };

    if !carried && !told(main_holds_content(folder, left, &main).await, left)? {
      if *tenure == Tenure::Held
        && let Some(head) = &head
      {
        match brought_forward(folder, left).await {
          Ok(()) => println!("job {job}: {repository} had left {left}, and was fast-forwarded to it"),
          Err(why) => eprintln!(
            "job {job}: {repository} stands at {head} without {left}, which its main lacks and is still owed: {why}"
          ),
        }
      }

      head = Some(left.clone());
    }
  }

  let Some(head) = head else { return Ok(None) };

  Ok((!told(main_holds(folder, &head, &main).await, &head)?).then_some(head))
}

fn told(held: Option<bool>, commit: &str) -> Result<bool, String> {
  held.ok_or_else(|| format!("git did not tell whether its main holds {commit}"))
}

// The remote's main a commit of the folder would merge into; none where the folder is no git checkout, has no
// `origin`, or that remote has no main.
async fn main_to_merge_into(folder: &Path) -> Result<Option<String>, String> {
  if !folder.is_dir() || !under_git(folder) {
    return Ok(None);
  }

  if git_answer(folder, &["config", "--get", "remote.origin.url"]).await?.is_none() {
    return Ok(None);
  }

  deploy_flush::remote_main(folder).await
}

// What a git question in `checkout` answered; none where git exits 1, its answer for something that is not there.
async fn git_answer(checkout: &Path, args: &[&str]) -> Result<Option<String>, String> {
  let output = tokio::process::Command::new("git")
    .args(args)
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  match output.status.code() {
    Some(0) => Ok(Some(String::from_utf8_lossy(&output.stdout).trim().to_owned())),
    Some(1) => Ok(None),
    _ => Err(String::from_utf8_lossy(&output.stderr).trim().to_owned()),
  }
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

/// Each checkout the job holds fast-forwarded to its remote's main, as fetched now; the repositories that could
/// not be, each with why.
pub async fn brought_to_main(db: &DatabaseConnection, job: i64, assignment: i64) -> Vec<(String, String)> {
  let mut left = Vec::new();

  for (repository, checkout) in held_checkouts(db, job, assignment).await {
    let forwarded = async {
      let Some(main) = main_to_merge_into(&checkout).await? else { return Ok(()) };

      deploy_flush::fetch_main(&checkout).await;
      brought_forward(&checkout, &main).await
    };

    if let Err(why) = forwarded.await {
      left.push((repository, why));
    }
  }

  left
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
