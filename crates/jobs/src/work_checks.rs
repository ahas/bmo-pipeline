//! The checks run when a coder says the work is done (docs/job-review.md, 「The worker's word that the work is
//! done」): each enabled row of `work_checks` is a shell command run in the checkouts a job holds, passing on exit
//! code 0. This module runs them and keeps and words what they found; which checks stand, what they look for and
//! what a failure tells the coder are the rows'.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use agent_host::identity::group_running;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use policy::work_checks::WORK_CHECKS;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::job_review::{main_holds, read_head};
use crate::watches::deploy_flush::{Deployments as _, Testbed, fetch_main};
use crate::work_check_store;
use bmo_agency_client::WorkCheck;

const GROUP_LOOK_EVERY: Duration = Duration::from_millis(10);

// The variables a command is given beside its own four: the control token and every other secret of the
// pipeline's environment stay out of it.
const KEPT_ENV: [&str; 7] = ["PATH", "HOME", "USER", "LANG", "TMPDIR", "XDG_RUNTIME_DIR", "BMO_DATA_DIR"];

/// What one run of a check found in one checkout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
  pub label: String,
  pub repository: String,
  pub passed: bool,
  /// The check's words with its marks filled, where it failed.
  pub words: String,
}

/// What a job's checks found where its checkouts stood at `heads`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
  pub heads: BTreeMap<String, String>,
  pub findings: Vec<Finding>,
}

/// The settings row a job's findings stand in until its end.
pub fn kept_key(job: i64) -> String {
  format!("job_work_checks:{job}")
}

struct Target {
  repository: String,
  path: PathBuf,
  commit: String,
  main: String,
  changed: bool,
  judged: Option<String>,
}

// Whether a check is for the repository: it names it, or names none.
fn is_for(check: &WorkCheck, repository: &str) -> bool {
  check.repositories.is_empty() || check.repositories.iter().any(|named| named == repository)
}

async fn targets(
  held: &[(String, PathBuf)],
  judged: &BTreeMap<String, String>,
) -> Result<Vec<Target>, String> {
  let mut targets = Vec::new();

  for (repository, path) in held {
    // A checkout that is no git checkout is none of the checks'.
    let Ok(commit) = read_head(path).await else { continue };

    fetch_main(path).await;

    let main = Testbed
      .main_commit(path)
      .await
      .map_err(|why| format!("main of {repository} was not read: {why}"))?;
    let held_by_main = main_holds(path, &commit, &main)
      .await
      .ok_or_else(|| format!("git could not tell whether main of {repository} holds {commit}"))?;

    targets.push(Target {
      repository: repository.clone(),
      path: path.clone(),
      commit,
      main,
      changed: !held_by_main,
      judged: judged.get(repository).cloned(),
    });
  }

  Ok(targets)
}

// The end of `text`, `most` characters of it.
fn tail(text: &str, most: usize) -> String {
  let count = text.chars().count();

  text.chars().skip(count.saturating_sub(most)).collect()
}

// A process group ended with all it started: the command's own children go with it. A SIGKILL takes effect
// when the kernel next runs its target, so the group is waited for until nothing of it runs.
async fn end_group(pid: Option<u32>) {
  let Some(group) = pid.and_then(|pid| i32::try_from(pid).ok()) else { return };

  let sent = tokio::process::Command::new("kill")
    .args(["-KILL", "--", &format!("-{group}")])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .await;

  // With no signal sent there is no end to wait for.
  if sent.is_err() {
    return;
  }

  while group_running(group) {
    tokio::time::sleep(GROUP_LOOK_EVERY).await;
  }
}

// One command run in `dir`: whether it passed, and what it said, its end kept.
async fn execute(check: &WorkCheck, dir: &Path, own: &[(&str, String)]) -> (bool, String) {
  let mut command = tokio::process::Command::new("sh");

  command
    .args(["-c", &check.command])
    .current_dir(dir)
    .env_clear()
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .process_group(0)
    .kill_on_drop(true);

  for name in KEPT_ENV {
    if let Some(value) = std::env::var_os(name) {
      command.env(name, value);
    }
  }

  for (name, value) in own {
    command.env(name, value);
  }

  let child = match command.spawn() {
    Ok(child) => child,
    Err(why) => return (false, format!("the command did not start: {why}")),
  };
  let pid = child.id();
  let seconds = u64::try_from(check.timeout_seconds).unwrap_or(1).clamp(1, WORK_CHECKS.timeout_most);
  let waited = tokio::time::timeout(Duration::from_secs(seconds), child.wait_with_output()).await;

  end_group(pid).await;

  match waited {
    Err(_) => (false, format!("the command ran past {seconds} seconds and was ended")),
    Ok(Err(why)) => (false, format!("the command's end was not read: {why}")),
    Ok(Ok(output)) => {
      let said =
        format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));

      (output.status.success(), tail(said.trim(), WORK_CHECKS.output_most))
    }
  }
}

async fn ran(check: &WorkCheck, target: &Target, everywhere: &str) -> Finding {
  let own = [
    ("BMO_CHECK_REPOSITORY", target.repository.clone()),
    ("BMO_CHECK_COMMIT", target.commit.clone()),
    ("BMO_CHECK_MAIN", target.main.clone()),
    ("BMO_CHECK_REPOSITORIES", everywhere.to_owned()),
  ];
  let (passed, output) = execute(check, &target.path, &own).await;
  let path = target.path.to_string_lossy();
  let words = if passed {
    String::new()
  } else {
    fill_marks(
      &check.words,
      &[
        ("repository", &target.repository),
        ("path", &path),
        ("commit", &target.commit),
        ("output", &output),
      ],
    )
    .trim()
    .to_owned()
  };

  Finding {
    label: check.label.clone(),
    repository: target.repository.clone(),
    passed,
    words,
  }
}

/// Every enabled check run in the checkouts `held`, the results gathered whole. A check that is not `once` runs in
/// each checkout whose commit main does not hold; one that is runs once in the first such checkout, else the first
/// of those it is for. `judged` is the commit each repository stood on at the last verdict. Nothing is read of git
/// where no check is enabled; an error where main or a commit cannot be read.
pub async fn run(
  db: &DatabaseConnection,
  held: &[(String, PathBuf)],
  judged: &BTreeMap<String, String>,
) -> Result<Vec<Finding>, String> {
  let checks: Vec<WorkCheck> = work_check_store::every(db)
    .await
    .map_err(|why| format!("the work checks were not read: {}", why.detail))?
    .into_iter()
    .filter(|check| check.enabled)
    .collect();

  if checks.is_empty() {
    return Ok(Vec::new());
  }

  let targets = targets(held, judged).await?;
  let everywhere = json!(
    targets
      .iter()
      .map(|target| json!({
        "repository": target.repository,
        "path": target.path,
        "commit": target.commit,
        "main": target.main,
        "changed": target.changed,
        "judged": target.judged,
      }))
      .collect::<Vec<_>>()
  )
  .to_string();
  let mut findings = Vec::new();

  for check in &checks {
    let mut for_it = targets.iter().filter(|target| is_for(check, &target.repository));

    if check.once {
      let all: Vec<&Target> = for_it.collect();
      let one = all.iter().find(|target| target.changed).or_else(|| all.first());

      if let Some(target) = one {
        findings.push(ran(check, target, &everywhere).await);
      }

      continue;
    }

    for target in for_it.by_ref().filter(|target| target.changed) {
      findings.push(ran(check, target, &everywhere).await);
    }
  }

  Ok(findings)
}

/// The words handed back to the coder: those of every check that failed, one after the other.
pub fn refusal(findings: &[Finding]) -> Option<String> {
  let failed: Vec<&str> = findings
    .iter()
    .filter(|found| !found.passed)
    .map(|found| found.words.as_str())
    .collect();

  (!failed.is_empty()).then(|| failed.join("\n\n"))
}

/// What a verification is told of the checks: its section, a line for each finding; nothing where none ran.
pub fn section(findings: &[Finding]) -> String {
  if findings.is_empty() {
    return String::new();
  }

  let lines = findings
    .iter()
    .map(|found| {
      let outcome = if found.passed {
        JOB_REVIEW.stage_checks_passed.clone()
      } else {
        fill_marks(&JOB_REVIEW.stage_checks_failed, &[("words", &found.words)])
      };

      fill_marks(
        &JOB_REVIEW.stage_checks_one,
        &[("label", &found.label), ("repository", &found.repository), ("outcome", &outcome)],
      )
    })
    .collect::<Vec<_>>()
    .join("\n");

  fill_marks(&JOB_REVIEW.stage_checks, &[("checks", &lines)])
}
