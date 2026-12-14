//! Each tool's folder held to what a deployment does with it: its name its folder's, its executable the crate's own
//! binary, and the step that places it allowing what it asks for and copying every file it names.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use toml::Value;

fn root() -> &'static Path {
  Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &Path) -> Value {
  toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn tools() -> Vec<(String, PathBuf)> {
  std::fs::read_dir(root().join("tools"))
    .unwrap()
    .map(|entry| entry.unwrap())
    .map(|entry| (entry.file_name().to_string_lossy().into_owned(), entry.path()))
    .collect()
}

// The words of every line of the deployment's steps.
fn step_lines() -> Vec<Vec<String>> {
  let testbed = read(&root().join("testbed.toml"));

  testbed["deploy"]["step"]
    .as_array()
    .unwrap()
    .iter()
    .flat_map(|step| step["command"].as_str().unwrap().lines())
    .filter_map(shlex::split)
    .collect()
}

#[test]
fn every_folder_under_tools_is_a_tool_named_after_it_whose_executable_is_its_crates_binary() {
  for (folder, path) in tools() {
    let manifest = read(&path.join("tool.toml"));
    let crate_manifest = read(&path.join("Cargo.toml"));
    let package = crate_manifest["package"]["name"].as_str().unwrap();
    let binary = crate_manifest["bin"][0]["name"].as_str().unwrap();
    let tool = &manifest["tool"];
    let build = tool["build"].as_str().unwrap();

    assert_eq!(tool["name"].as_str(), Some(folder.as_str()));
    assert_eq!(tool["protocol"].as_integer(), Some(i64::from(tool_call::PROTOCOL)));
    assert_eq!(tool["language"].as_str(), Some("rust"));
    assert_eq!(tool["run"].as_array().unwrap(), &[Value::from(binary)]);
    assert!(build.contains(&format!("-p {package} ")), "{folder}");
    assert!(build.contains(&format!("/release/{binary}\"")), "{folder}");
    // A call is waited on until the executable answers: no manifest names a timeout or an unbounded entry.
    assert!(tool.get("timeout").is_none(), "{folder}");

    for entry in manifest["entry"].as_array().unwrap() {
      assert!(entry.get("timeout").is_none() && entry.get("unbounded").is_none(), "{folder}");
    }
  }
}

// A placing step that leaves out a file its manifest names fails the deployment before the flip.
#[test]
fn each_tool_is_placed_with_every_file_its_manifest_names_and_allowed_what_it_asks_for() {
  let lines = step_lines();

  for (folder, path) in tools() {
    let manifest = read(&path.join("tool.toml"));
    let entries = manifest["entry"].as_array().unwrap();
    let placed = format!("tools/{folder}/.placed");
    let put = lines
      .iter()
      .find(|words| words.starts_with(&["bmo-pocket".into(), "put".into(), placed.clone()]))
      .unwrap_or_else(|| panic!("no deployment step puts {folder}"));
    let allowed: BTreeSet<&str> = put
      .windows(2)
      .filter(|pair| pair[0] == "--allow")
      .map(|pair| pair[1].as_str())
      .collect();
    let asked: BTreeSet<&str> = entries
      .iter()
      .flat_map(|entry| entry["capabilities"].as_array().unwrap())
      .map(|capability| capability.as_str().unwrap())
      .collect();
    let copied: BTreeSet<&str> = lines
      .iter()
      .filter(|words| words.first().is_some_and(|word| word == "cp"))
      .flatten()
      .filter_map(|word| word.strip_prefix(&format!("tools/{folder}/")))
      .collect();

    assert_eq!(allowed, asked, "the --allow of {folder}'s placing step");

    for entry in entries {
      for file in [&entry["input"], &entry["manual"]] {
        let file = file.as_str().unwrap();

        assert!(copied.contains(file), "{folder}'s placing step copies {file}, which its manifest names");
      }
    }
  }
}
