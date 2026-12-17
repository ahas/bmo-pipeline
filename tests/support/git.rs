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
