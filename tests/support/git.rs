//! Git run for a test: a command under a fixed neutral author, its input closed, failing the test where git
//! fails and answering what it printed.

use std::path::Path;

/// What git printed for the arguments, trimmed; the test fails where git does.
pub fn git(args: &[&str]) -> String {
  let done = std::process::Command::new("git")
    .args(args)
    .env("GIT_AUTHOR_NAME", "tester")
    .env("GIT_AUTHOR_EMAIL", "tester@example.com")
    .env("GIT_COMMITTER_NAME", "tester")
    .env("GIT_COMMITTER_EMAIL", "tester@example.com")
    .stdin(std::process::Stdio::null())
    .output()
    .unwrap();

  assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
  String::from_utf8_lossy(&done.stdout).trim().to_owned()
}

/// A path as git's arguments take it.
pub fn at(path: &Path) -> String {
  path.to_string_lossy().into_owned()
}

/// What git printed for a command in `path`, as `git` answers it.
pub fn git_in(path: &Path, args: &[&str]) -> String {
  git(&[&["-C", &at(path)], args].concat())
}

/// A repository on main, made at `path` with no commit yet, committing under a neutral author whoever runs git in it.
pub fn init_repository(path: &Path) {
  std::fs::create_dir_all(path).unwrap();

  let here = at(path);

  git(&["-C", &here, "init", "--quiet", "--initial-branch", "main"]);

  for (key, value) in [
    ("user.name", "tester"),
    ("user.email", "tester@example.com"),
    ("commit.gpgsign", "false"),
  ] {
    git(&["-C", &here, "config", key, value]);
  }
}

/// The same, holding one commit.
pub fn repository_of_one_commit(path: &Path) {
  init_repository(path);
  std::fs::write(path.join("README.md"), "base\n").unwrap();
  git_in(path, &["add", "."]);
  git_in(path, &["commit", "--quiet", "--message", "base"]);
}

/// A checkout of `web` holding two commits, its testbed declaration naming `root` as its deploy root.
pub fn web_checkout(path: &Path, root: &Path) -> (String, String) {
  git(&["init", "-q", "-b", "main", &at(path)]);
  git(&["-C", &at(path), "commit", "-q", "--allow-empty", "-m", "the first"]);

  let first = git(&["-C", &at(path), "rev-parse", "HEAD"]);

  git(&["-C", &at(path), "commit", "-q", "--allow-empty", "-m", "the second"]);
  std::fs::write(
    path.join("testbed.toml"),
    format!("name = \"web\"\n\n[deploy]\nroot = \"{}\"\n", at(root)),
  )
  .unwrap();

  (first, git(&["-C", &at(path), "rev-parse", "HEAD"]))
}
