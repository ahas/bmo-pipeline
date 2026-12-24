//! The checks run when a coder says the work is done (docs/job-review.md, 「The worker's word that the work is
//! done」): which rows run where, what a command is given and how a failure is worded.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use agency_jobs::work_checks::{self, Finding};
use agent_host::identity::ProcessIdentity;
use serde_json::{Value, json};

use crate::support::git::{at, git};
use crate::support::scratch::Scratch;

// A checkout `name` under `home` whose origin is a bare clone of it, standing one commit past its main where
// `ahead` says so.
fn checkout(home: &Path, name: &str, ahead: bool) -> (String, PathBuf) {
  let base = at(&home.join(name));
  let remote = at(&home.join(format!("{name}.git")));

  git(&["init", "-q", "-b", "main", &base]);
  git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "start"]);
  git(&["clone", "-q", "--bare", &base, &remote]);
  git(&["-C", &base, "remote", "add", "origin", &remote]);
  git(&["-C", &base, "fetch", "-q", "origin"]);

  if ahead {
    git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "work"]);
  }

  (name.to_owned(), home.join(name))
}

async fn row(
  scratch: &Scratch,
  name: &str,
  command: &str,
  words: &str,
  repositories: &[&str],
  once: bool,
  timeout: i64,
) {
  scratch
    .run(
      r#"INSERT INTO "work_checks"
           ("name", "label", "command", "words", "repositories", "once", "enabled", "timeout_seconds",
            "updated_at")
         VALUES ($1, $1, $2, $3, $4, $5, true, $6, 0)"#,
      vec![
        name.into(),
        command.into(),
        words.into(),
        serde_json::to_string(repositories).unwrap().into(),
        once.into(),
        timeout.into(),
      ],
    )
    .await;
}

async fn ran(scratch: &Scratch, held: &[(String, PathBuf)]) -> Vec<Finding> {
  work_checks::run(scratch.db(), held, &BTreeMap::new()).await.unwrap()
}

#[tokio::test]
async fn no_enabled_row_runs_nothing_and_reads_no_git() {
  let scratch = Scratch::new().await;
  let gone = vec![("nowhere".to_owned(), PathBuf::from("/nonexistent/checkout"))];

  assert!(ran(&scratch, &gone).await.is_empty());

  scratch
    .run(
      r#"INSERT INTO "work_checks" ("name", "label", "command", "words", "enabled", "timeout_seconds", "updated_at")
         VALUES ('off', 'off', 'exit 1', 'no', false, 5, 0)"#,
      vec![],
    )
    .await;

  assert!(ran(&scratch, &gone).await.is_empty());
}

#[tokio::test]
async fn a_command_passes_on_exit_zero_and_a_failure_is_worded_from_its_row() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let held = vec![checkout(home.path(), "alpha", true), (String::from("plain"), home.path().to_path_buf())];

  row(&scratch, "good", "true", "never told", &[], false, 30).await;
  row(
    &scratch,
    "bad",
    "echo broken thing; echo from stderr >&2; exit 3",
    "{repository} at {commit} in {path}: {output}",
    &[],
    false,
    30,
  )
  .await;

  let found = ran(&scratch, &held).await;
  let head = git(&["-C", &at(&home.path().join("alpha")), "rev-parse", "HEAD"]);

  assert_eq!(found.len(), 2, "{found:?}");

  let bad = found.iter().find(|found| found.label == "bad").unwrap();

  assert!(!bad.passed);
  assert!(bad.words.starts_with(&format!("alpha at {head} in ")), "{}", bad.words);
  assert!(bad.words.contains("broken thing") && bad.words.contains("from stderr"), "{}", bad.words);
  assert!(found.iter().find(|found| found.label == "good").unwrap().passed);
  assert_eq!(work_checks::refusal(&found).as_deref(), Some(bad.words.as_str()));
}

#[tokio::test]
async fn a_repository_main_holds_is_no_change_and_a_check_names_its_repositories() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let held = vec![
    checkout(home.path(), "alpha", true),
    checkout(home.path(), "beta", true),
    checkout(home.path(), "gamma", false),
  ];

  row(&scratch, "everywhere", "true", "x", &[], false, 30).await;
  row(&scratch, "beta-only", "true", "x", &["beta"], false, 30).await;

  let mut seen: Vec<(String, String)> = ran(&scratch, &held)
    .await
    .into_iter()
    .map(|found| (found.label, found.repository))
    .collect();

  seen.sort();

  assert_eq!(
    seen,
    [("beta-only", "beta"), ("everywhere", "alpha"), ("everywhere", "beta"),]
      .map(|(label, repository)| (label.to_owned(), repository.to_owned()))
  );
}

#[tokio::test]
async fn a_once_check_runs_once_a_job_and_the_others_once_for_each_changed_repository() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let held = vec![checkout(home.path(), "alpha", true), checkout(home.path(), "beta", true)];
  let log = home.path().join("log");

  row(&scratch, "single", &format!("echo single >> {}", at(&log)), "x", &[], true, 30).await;
  row(&scratch, "each", &format!("echo each >> {}", at(&log)), "x", &[], false, 30).await;

  assert_eq!(ran(&scratch, &held).await.len(), 3);

  let said = std::fs::read_to_string(&log).unwrap();

  assert_eq!(said.matches("single").count(), 1, "{said}");
  assert_eq!(said.matches("each").count(), 2, "{said}");
}

#[tokio::test]
async fn a_command_is_given_its_four_variables_and_none_of_the_pipeline_s_environment() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let held = vec![checkout(home.path(), "alpha", true), checkout(home.path(), "beta", false)];
  let environment = home.path().join("environment");
  let judged = BTreeMap::from([("alpha".to_owned(), "abc".to_owned())]);

  row(&scratch, "look", &format!("env > {}", at(&environment)), "x", &[], false, 30).await;
  work_checks::run(scratch.db(), &held, &judged).await.unwrap();

  let text = std::fs::read_to_string(&environment).unwrap();
  let variables: BTreeMap<&str, &str> = text.lines().filter_map(|line| line.split_once('=')).collect();
  let allowed = [
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
    "BMO_DATA_DIR",
    "BMO_CHECK_REPOSITORY",
    "BMO_CHECK_COMMIT",
    "BMO_CHECK_MAIN",
    "BMO_CHECK_REPOSITORIES",
    "PWD",
    "OLDPWD",
    "SHLVL",
    "_",
  ];

  for name in variables.keys() {
    assert!(allowed.contains(name), "{name} was handed to a command: {text}");
  }

  let alpha = home.path().join("alpha");
  let main = git(&["-C", &at(&alpha), "rev-parse", "origin/main"]);
  let commit = git(&["-C", &at(&alpha), "rev-parse", "HEAD"]);

  assert_eq!(variables["BMO_CHECK_REPOSITORY"], "alpha");
  assert_eq!(variables["BMO_CHECK_COMMIT"], commit);
  assert_eq!(variables["BMO_CHECK_MAIN"], main);

  let everywhere: Value = serde_json::from_str(variables["BMO_CHECK_REPOSITORIES"]).unwrap();
  let beta = git(&["-C", &at(&home.path().join("beta")), "rev-parse", "HEAD"]);

  assert_eq!(
    everywhere,
    json!([
      { "repository": "alpha", "path": at(&alpha), "commit": commit, "main": main, "changed": true, "judged": "abc" },
      {
        "repository": "beta",
        "path": at(&home.path().join("beta")),
        "commit": beta,
        "main": beta,
        "changed": false,
        "judged": null
      },
    ])
  );
}

#[tokio::test]
async fn a_command_that_runs_past_its_time_fails_and_its_children_end_with_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let held = vec![checkout(home.path(), "alpha", true)];
  let pid = home.path().join("pid");

  row(
    &scratch,
    "slow",
    &format!("sleep 60 & echo $! > {}; wait", at(&pid)),
    "late: {output}",
    &[],
    false,
    1,
  )
  .await;

  // On a busy machine the second may pass before the shell has started its child: such a run proves nothing
  // of the child, so the check runs again.
  let child = loop {
    let found = ran(&scratch, &held).await;

    assert_eq!(found.len(), 1);
    assert!(!found[0].passed);
    assert!(found[0].words.contains("ran past 1 seconds"), "{}", found[0].words);

    let written = std::fs::read_to_string(&pid).ok();

    if let Some(child) = written.and_then(|text| text.trim().parse().ok()) {
      break child;
    }
  };

  // A zombie has ended: it runs nothing.
  let alive = ProcessIdentity::of(child).is_some_and(|child| child.alive());

  assert!(!alive, "the child of a command that timed out is left running");
}

#[tokio::test]
async fn main_that_cannot_be_read_is_an_error_not_a_pass() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let base = at(&home.path().join("lone"));

  git(&["init", "-q", "-b", "main", &base]);
  git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "start"]);
  row(&scratch, "any", "true", "x", &[], false, 30).await;

  let held = vec![("lone".to_owned(), home.path().join("lone"))];

  assert!(work_checks::run(scratch.db(), &held, &BTreeMap::new()).await.is_err());
}
