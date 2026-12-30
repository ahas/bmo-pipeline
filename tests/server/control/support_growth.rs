//! A support checkout held for every launch (docs/worker-slots.md, 「A checkout for every launch」): each launch of a
//! repository on this machine is held a checkout of its own, never its base, while an agent of the item's is left
//! free and the machine has room, and is refused once either runs out; the job's launch makes its own copy under
//! the data root's workbench, or an empty folder for host work; and what an ended job left is parked on its branch
//! and its copy taken away (「A support checkout after its job」).

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use agency_jobs::control::preamble::Bench;
use agency_server::places::checkouts::{clear_after_job, ensure_support_checkout};
use agency_server::places::job_trees::take_away;
use agency_server::places::loan_branch::{clear, standing_branch};
use agency_server::queue::workers::worker_row;
use policy::fill_marks;
use policy::job_prompt::JOB_PROMPT;
use serde_json::{Value, json};

use crate::support::access::{front, seeded_front};
use crate::support::git::{at, git, init_repository};
use crate::support::grounds::{ground_on, seeded_with, standalone};
use crate::support::rows::{repository, seats};
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";

async fn assign(port: u16, item_id: i64) -> (u16, Value) {
  assign_to(port, item_id, Some("helper")).await
}

// An assignment of an item of `helper` carrying `labels` beside its own.
async fn assign_labelled(port: u16, item_id: i64, mut labels: Value) -> (u16, Value) {
  labels["model"] = json!("claude-opus-5");
  labels["role"] = json!("worker");

  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}/assignments"))
    .bearer_auth(TOKEN)
    .json(&json!({
      "itemId": item_id,
      "holderName": "harness",
      "assigneeName": "helper",
      "item": { "title": "A harmless item", "brief": "Answer that nothing is to be done.", "notes": [], "labels": labels },
    }))
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// An assignment of an item to the repository named, or to the one host work goes to where none is named.
async fn assign_to(port: u16, item_id: i64, assignee: Option<&str>) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}/assignments"))
    .bearer_auth(TOKEN)
    .json(&json!({
      "itemId": item_id,
      "holderName": "harness",
      "assigneeName": assignee,
      "item": {
        "title": "A harmless item",
        "brief": "Answer that nothing is to be done.",
        "notes": [],
        "labels": { "model": "claude-opus-5", "role": "worker" },
      },
    }))
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// A repository `helper` set to `auto` at a path under `home`, and three agents of the worker role on the item's
// model.
async fn helper(scratch: &Scratch, home: &std::path::Path) {
  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  seats(
    scratch.db(),
    "worker",
    &[
      ("claude-code", "claude-opus-5"),
      ("claude-code", "claude-opus-5"),
      ("claude-code", "claude-opus-5"),
    ],
  )
  .await;
}

// An assignment of an item of `helper` made on behalf of `holder`, whose own last checkout the launch looks for.
async fn assign_as(port: u16, item_id: i64, holder: &str) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}/assignments"))
    .bearer_auth(TOKEN)
    .json(&json!({
      "itemId": item_id,
      "holderName": holder,
      "assigneeName": "helper",
      "item": {
        "title": "A harmless item",
        "brief": "Answer that nothing is to be done.",
        "notes": [],
        "labels": { "model": "claude-opus-5", "role": "worker" },
      },
    }))
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// An assignment let go, so its checkout stands free again for the next launch.
async fn release(port: u16, assignment: i64) {
  let answer = reqwest::Client::new()
    .patch(format!("http://127.0.0.1:{port}/assignments/{assignment}"))
    .bearer_auth(TOKEN)
    .json(&json!({ "state": "released" }))
    .send()
    .await
    .unwrap();

  assert_eq!(answer.status().as_u16(), 200, "assignment {assignment} is let go");
}

// The seat of a launch goes back to the checkout it last worked in of that repository while that stands free, so
// the engine still holds the prefix of its folder warm; a seat that never worked there takes the lowest free slot,
// and a seat whose last slot is at work takes the next free one
// (docs/worker-slots.md, 「A checkout for every launch」).
#[tokio::test(flavor = "multi_thread")]
async fn a_seat_goes_back_to_the_checkout_it_last_worked_in() {
  let scratch = Scratch::new().await;
  crate::support::rows::holders(scratch.db(), &["seat-a", "seat-b"]).await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");

  std::fs::create_dir_all(&data).unwrap();
  helper(&scratch, home.path()).await;

  let port = seeded_front(&scratch, home.path()).await;

  // One seat holds two checkouts in turn, the second because the first was still its own.
  let (first, one) = assign_as(port, 71, "seat-a").await;
  let (second, other) = assign_as(port, 72, "seat-a").await;

  assert_eq!(
    (first, one["workerName"].as_str(), second, other["workerName"].as_str()),
    (201, Some("helper-w2"), 201, Some("helper-w3")),
    "{one} {other}"
  );

  let (own, also) = (one["id"].as_i64().unwrap(), other["id"].as_i64().unwrap());
  release(port, own).await;
  release(port, also).await;

  // Both stand free, so the lower one is free beside the one this seat last worked in — and it goes back there.
  let (third, back) = assign_as(port, 73, "seat-a").await;

  assert_eq!((third, back["workerName"].as_str()), (201, Some("helper-w3")), "{back}");

  // A seat that never worked in this repository takes the lowest free slot, which its own last one is not.
  let (fourth, fresh) = assign_as(port, 74, "seat-b").await;

  assert_eq!((fourth, fresh["workerName"].as_str()), (201, Some("helper-w2")), "{fresh}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_launch_holds_a_support_checkout_of_its_own_and_never_the_base() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");

  std::fs::create_dir_all(&data).unwrap();
  helper(&scratch, home.path()).await;

  let port = seeded_front(&scratch, home.path()).await;
  let mut taken = vec![];

  for item in [61, 62, 63, 64] {
    let (status, held) = assign(port, item).await;

    assert_eq!(status, 201, "{held}");
    taken.push(held["workerName"].as_str().unwrap_or_default().to_owned());
  }

  assert_eq!(taken, ["helper-w2", "helper-w3", "helper-w4", "helper-w5"]);
}

// A job's own copy is taken away once its job has ended: what it left is parked on the job's branch first, then the
// worktree and its whole job tree go, the links beside it removed as links, and the next launch of the slot makes a
// fresh copy from main.
#[tokio::test(flavor = "multi_thread")]
async fn an_ended_job_s_copy_is_parked_and_taken_away() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let base = home.path().join("helper");

  std::fs::create_dir_all(&data).unwrap();
  std::fs::create_dir_all(home.path().join("sibling")).unwrap();
  std::fs::write(home.path().join("sibling").join("kept.txt"), "the sibling's own\n").unwrap();
  init_repository(&base);
  git(&["-C", &at(&base), "commit", "-q", "--allow-empty", "-m", "start"]);
  helper(&scratch, home.path()).await;

  let port = seeded_front(&scratch, home.path()).await;
  let (status, held) = assign(port, 85).await;

  assert_eq!(status, 201, "{held}");

  let name = held["workerName"].as_str().unwrap_or_default().to_owned();
  let ground = ground_on(scratch.db().clone(), home.path());

  ensure_support_checkout(&ground, &name).await.unwrap();

  let tree = data.join("workbench").join(&name).join("tree");
  let slot = tree.join("helper");

  std::fs::write(slot.join("draft.md"), "the job's work\n").unwrap();
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (901, 85, 9, 'harness', 10, $1, 100, 'job-901', 5, 'done', 0, 'work')"#,
      vec![name.clone().into()],
    )
    .await;
  release(port, held["id"].as_i64().unwrap()).await;

  clear_after_job(&ground, &name).await.unwrap();

  assert!(!tree.exists(), "the job tree is gone");
  assert_eq!(
    std::fs::read_to_string(home.path().join("sibling").join("kept.txt")).unwrap(),
    "the sibling's own\n",
    "a link's target stays"
  );
  assert_eq!(
    git(&["-C", &at(&base), "show", "work/85:draft.md"]),
    "the job's work",
    "parked on the job's branch"
  );

  ensure_support_checkout(&ground, &name).await.unwrap();

  assert!(!slot.join("draft.md").exists(), "the next copy is fresh from main");
  assert_eq!(
    git(&["-C", &at(&slot), "rev-parse", "HEAD"]),
    git(&["-C", &at(&base), "rev-parse", "main"])
  );
}

// A repository `helper` whose first support checkout is held by item 85 and made: the folders, the ground, the
// checkout's name, its job tree and its worktree, and the assignment that holds it.
struct Made {
  home: tempfile::TempDir,
  ground: agency_server::places::Ground,
  name: String,
  base: std::path::PathBuf,
  tree: std::path::PathBuf,
  slot: std::path::PathBuf,
  assignment: i64,
  port: u16,
}

async fn made(scratch: &Scratch) -> Made {
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let base = home.path().join("helper");

  std::fs::create_dir_all(&data).unwrap();
  git(&["init", "-q", "-b", "main", &at(&base)]);
  git(&["-C", &at(&base), "commit", "-q", "--allow-empty", "-m", "start"]);
  helper(scratch, home.path()).await;

  let port = seeded_front(scratch, home.path()).await;
  let (status, held) = assign(port, 85).await;

  assert_eq!(status, 201, "{held}");

  let name = held["workerName"].as_str().unwrap_or_default().to_owned();
  let ground = ground_on(scratch.db().clone(), home.path());

  ensure_support_checkout(&ground, &name).await.unwrap();

  let tree = data.join("workbench").join(&name).join("tree");
  let slot = tree.join("helper");
  let assignment = held["id"].as_i64().unwrap();

  Made {
    home,
    ground,
    name,
    base,
    tree,
    slot,
    assignment,
    port,
  }
}

// The job of the made checkout's item ended and its hold let go.
async fn end_job(scratch: &Scratch, made: &Made) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (901, 85, 9, 'harness', 10, $1, 100, 'job-901', 5, 'done', 0, 'work')"#,
      vec![made.name.clone().into()],
    )
    .await;
  release(made.port, made.assignment).await;
}

// A removal cut off partway: the worktree's `.git` gone, the rest of its folder left behind.
fn cut_off(slot: &std::path::Path) {
  std::fs::remove_file(slot.join(".git")).unwrap();
  std::fs::write(slot.join("leftover.txt"), "left behind\n").unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_half_removed_copy_is_taken_away_when_its_job_ends() {
  let scratch = Scratch::new().await;
  let made = made(&scratch).await;

  cut_off(&made.slot);
  end_job(&scratch, &made).await;
  clear_after_job(&made.ground, &made.name).await.unwrap();

  assert!(!made.tree.exists(), "the job tree is gone");
  assert!(
    !git(&["-C", &at(&made.base), "worktree", "list"]).contains(&at(&made.slot)),
    "and unregistered"
  );
}

// The base still registers the worktree the folder was, as it does right after the cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_makes_a_half_removed_copy_anew() {
  let scratch = Scratch::new().await;
  let made = made(&scratch).await;

  cut_off(&made.slot);
  ensure_support_checkout(&made.ground, &made.name).await.unwrap();

  assert!(!made.slot.join("leftover.txt").exists(), "what was left is gone");
  assert_eq!(
    git(&["-C", &at(&made.slot), "rev-parse", "HEAD"]),
    git(&["-C", &at(&made.base), "rev-parse", "main"])
  );
}

// A worktree whose registration is gone while its `.git` file stands, which git refuses to remove.
#[tokio::test(flavor = "multi_thread")]
async fn a_worktree_git_cannot_remove_is_taken_away_as_a_folder() {
  let scratch = Scratch::new().await;
  let made = made(&scratch).await;
  let checkout = worker_row(&made.ground.db, &made.name).await.unwrap().unwrap();

  std::fs::write(made.slot.join(".git"), format!("gitdir: {}\n", at(&made.home.path().join("gone"))))
    .unwrap();

  assert_eq!(take_away(&checkout, &at(&made.base)), Ok(true));
  assert!(!made.tree.exists(), "the job tree is gone");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clone_at_a_slot_s_path_is_left_as_it_stands() {
  let scratch = Scratch::new().await;
  let made = made(&scratch).await;

  git(&["-C", &at(&made.base), "worktree", "remove", "--force", &at(&made.slot)]);
  git(&["init", "-q", &at(&made.slot)]);
  std::fs::write(made.slot.join("own.txt"), "somebody's\n").unwrap();
  end_job(&scratch, &made).await;
  clear_after_job(&made.ground, &made.name).await.unwrap();
  ensure_support_checkout(&made.ground, &made.name).await.unwrap();

  assert!(made.slot.join(".git").is_dir(), "the clone stands");
  assert!(made.slot.join("own.txt").exists(), "with what is in it");
}

// An item naming no repository goes to the repository marked for host work, one added with no git directory: each
// launch is held an empty workbench of its own under the data root, so two start at once, and the job is told it stands in no
// checkout and borrows a repository it changes.
#[tokio::test(flavor = "multi_thread")]
async fn host_work_starts_in_an_empty_workbench_of_its_own() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let base = data.join("worker-homes").join("host");

  std::fs::create_dir_all(&base).unwrap();
  repository(scratch.db(), "host", &at(&base), &[("host", 1i64.into())]).await;
  seats(
    scratch.db(),
    "worker",
    &[("claude-code", "claude-opus-5"), ("claude-code", "claude-opus-5")],
  )
  .await;

  let port = seeded_front(&scratch, home.path()).await;
  let ((first, one), (second, other)) = tokio::join!(assign_to(port, 91, None), assign_to(port, 92, None));

  assert_eq!((first, second), (201, 201), "{one} {other}");

  let ground = ground_on(scratch.db().clone(), home.path());
  let name = one["workerName"].as_str().unwrap_or_default().to_owned();

  assert_ne!(name, other["workerName"].as_str().unwrap_or_default(), "two folders");

  ensure_support_checkout(&ground, &name).await.unwrap();

  let folder = data.join("workbench").join(&name).join("tree");

  assert!(folder.is_dir(), "{}", folder.display());
  assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0, "empty");

  let words = Bench::of_job(&ground, &name, 91).await.unwrap().words();
  let slot = name.trim_start_matches("host-w");

  assert!(
    words
      .contains(&fill_marks(&JOB_PROMPT.bench.support_folder, &[("slot", slot), ("repository", "host")])),
    "{words}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_with_no_room_holds_no_checkout_and_says_why() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");

  std::fs::create_dir_all(&data).unwrap();
  helper(&scratch, home.path()).await;
  // One job at work here, and the owner's count of one.
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('e1', $1)"#,
      vec![json!({ "id": "e1", "agent": "helper", "endedAt": null }).to_string().into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('machine_limit:launch_jobs', '1')"#,
      vec![],
    )
    .await;

  let port = seeded_front(&scratch, home.path()).await;
  let (status, refused) = assign(port, 71).await;

  assert_eq!((status, refused["code"].as_str()), (422, Some("machine-room-held")), "{refused}");
  assert!(
    refused["error"].as_str().unwrap_or_default().contains("jobs in progress 1 >= 1"),
    "{refused}"
  );
}

// What an ended job left in its worktree is parked on its branch: an open edit and an untracked file committed onto
// `work/<item>`, the worktree detached where main and that work meet, every untracked file gone, and what git
// ignores, the installs, kept for the next job.
#[test]
fn an_ended_job_s_work_is_parked_on_its_branch_and_its_worktree_cleared() {
  let home = tempfile::tempdir().unwrap();
  let base = home.path().join("helper");
  let slot = home.path().join("helper-w2");

  init_repository(&base);
  std::fs::write(base.join(".gitignore"), "installs/\n").unwrap();
  git(&["-C", &at(&base), "add", "."]);
  git(&["-C", &at(&base), "commit", "-q", "-m", "start"]);
  git(&["-C", &at(&base), "worktree", "add", "-q", "--detach", &at(&slot), "main"]);
  std::fs::create_dir_all(slot.join("installs")).unwrap();
  std::fs::write(slot.join("installs").join("kept"), "warm\n").unwrap();
  std::fs::write(slot.join("draft.md"), "the job's work\n").unwrap();

  clear(&at(&slot), &at(&base), 7).unwrap();

  assert_eq!(standing_branch(&at(&slot)), None, "detached");
  assert!(!slot.join("draft.md").exists(), "untracked files go");
  assert!(slot.join("installs").join("kept").exists(), "what git ignores stays");
  assert_eq!(
    git(&["-C", &at(&base), "show", "work/7:draft.md"]),
    "the job's work",
    "parked on the job's branch"
  );
}

// A count of checkouts is no field a repository holds: a change naming one is read as no field.
#[tokio::test(flavor = "multi_thread")]
async fn a_support_count_is_no_field_of_a_repository() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");

  std::fs::create_dir_all(&data).unwrap();
  helper(&scratch, home.path()).await;

  let port = seeded_front(&scratch, home.path()).await;
  let answer = reqwest::Client::new()
    .patch(format!("http://127.0.0.1:{}/repositories/helper", port))
    .bearer_auth(TOKEN)
    .json(&json!({ "supportCount": 3, "label": "Helper" }))
    .send()
    .await
    .unwrap();

  assert_eq!(answer.status().as_u16(), 200);

  let read = answer.json::<Value>().await.unwrap();

  assert_eq!(read["label"], "Helper");
  assert!(read.get("supportCount").is_none(), "{read}");
}

// The job of a held checkout launched on `agent`, the seat the item's `agent` label names, as the queue's launch
// hands it over once its seat's ask was answered `start` (docs/agent-control.md, 「A free seat asks for the top item
// of its place」).
async fn launch_on(port: u16, assignment: &Value, item_id: i64, agent: &str) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}/jobs"))
    .bearer_auth(TOKEN)
    .json(&json!({
      "assignmentId": assignment["id"],
      "itemId": item_id,
      "leaseId": item_id,
      "holderName": "harness",
      "item": {
        "title": "A harmless item",
        "goal": "Answer that nothing is to be done.",
        "labels": { "agent": agent },
      },
    }))
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// Two approved items of one repository and two idle agents of their role: both start at once, each job on its own
// agent in a copy of its own made from main, and nothing of the repository holds the second back — no pool of
// checkouts, no refusal for want of a free one (docs/worker-slots.md, 「A checkout for every launch」).
#[tokio::test(flavor = "multi_thread")]
async fn two_items_of_one_repository_start_together_on_two_idle_agents() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let base = home.path().join("helper");

  std::fs::create_dir_all(&data).unwrap();
  std::fs::create_dir_all(home.path().join("sibling")).unwrap();
  std::fs::write(home.path().join("sibling").join("shared.txt"), "read by path\n").unwrap();
  git(&["init", "-q", "-b", "main", &at(&base)]);
  git(&["-C", &at(&base), "commit", "-q", "--allow-empty", "-m", "start"]);
  helper(&scratch, home.path()).await;
  // No login stands, so each job is written and waits `starting` for one, carrying its agent, with no program
  // started for it.
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  // The process shares what it keeps of a job by its id across the tests, so these launches number from their own.
  scratch
    .run(r#"SELECT setval(pg_get_serial_sequence('jobs', 'id'), 9500)"#, vec![])
    .await;
  let port = seeded_front(&scratch, home.path()).await;
  let ((first, one), (second, other)) =
    tokio::join!(assign_as(port, 81, "harness"), assign_as(port, 82, "harness"));

  assert_eq!((first, second), (201, 201), "{one} {other}");

  let ((first, job), (second, also)) =
    tokio::join!(launch_on(port, &one, 81, "worker-01"), launch_on(port, &other, 82, "worker-02"));

  assert_eq!((first, second), (201, 201), "both start: {job} {also}");

  let mut started: Vec<(String, String)> = store::all(
    scratch.db(),
    r#"SELECT "item_agent", "worker_name" FROM "jobs" WHERE "state" IN ('starting', 'running')"#,
    vec![],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| (row.try_get("", "item_agent").unwrap(), row.try_get("", "worker_name").unwrap()))
  .collect();

  // Which of the two launches made at once takes which slot is theirs to race for; that each has one of its own is
  // what holds.
  started.sort();

  let agents: Vec<&str> = started.iter().map(|(agent, _)| agent.as_str()).collect();
  let mut copies: Vec<&str> = started.iter().map(|(_, copy)| copy.as_str()).collect();

  copies.sort();
  assert_eq!(
    (agents, copies),
    (vec!["worker-01", "worker-02"], vec!["helper-w2", "helper-w3"]),
    "each agent carries its own job, each in a copy of its own"
  );

  let ground = ground_on(scratch.db().clone(), home.path());

  for (agent, name) in &started {
    ensure_support_checkout(&ground, name).await.unwrap();

    // Each job's own copy stands under the data root's workbench at main, on its own item's branch once its
    // launch has put it there, in a tree mirroring the folder its base stands in, so the sibling it reaches by a
    // relative path is there beside it.
    let copy = data.join("workbench").join(name).join("tree").join("helper");

    assert_eq!(
      git(&["-C", &at(&copy), "rev-parse", "HEAD"]),
      git(&["-C", &at(&base), "rev-parse", "main"]),
      "{name} is made from main"
    );
    let item = if agent == "worker-01" { 81 } else { 82 };
    let branch = git(&["-C", &at(&copy), "branch", "--show-current"]);

    assert!(
      branch.is_empty() || branch == format!("work/{item}"),
      "{name} stands on its own item's branch or none yet, not {branch}"
    );
    assert_eq!(
      std::fs::read_to_string(copy.join("../sibling/shared.txt")).unwrap(),
      "read by path\n",
      "{name} reaches its sibling"
    );
  }

  assert!(!home.path().join("helper-w2").exists(), "nothing is made beside the base");
}

// An item naming no repository on a deployment where no repository is marked for host work: its launch adds the
// host repository with no directory and marks it, and the job starts in an empty workbench of its own under the
// data root. A repository of somebody's own standing under that name unmarked is never taken over.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_naming_no_repository_starts_in_an_empty_workbench_with_none_marked() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let host = &policy::workers::WORKERS.host_repository;

  std::fs::create_dir_all(&data).unwrap();
  helper(&scratch, home.path()).await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  // The process shares what it keeps of a job by its id across the tests, so these launches number from their own.
  scratch
    .run(r#"SELECT setval(pg_get_serial_sequence('jobs', 'id'), 9510)"#, vec![])
    .await;
  let port = seeded_front(&scratch, home.path()).await;
  let (status, held) = assign_to(port, 93, None).await;

  assert_eq!((status, held["repositoryName"].as_str()), (201, Some(host.as_str())), "{held}");
  assert!(
    data.join("worker-homes").join(host).is_dir(),
    "its directory is made under the data root"
  );

  let (status, job) = launch_on(port, &held, 93, "worker-01").await;

  assert_eq!(status, 201, "{job}");

  let name = held["workerName"].as_str().unwrap_or_default().to_owned();
  let ground = ground_on(scratch.db().clone(), home.path());

  ensure_support_checkout(&ground, &name).await.unwrap();

  let folder = data.join("workbench").join(&name).join("tree");

  assert!(folder.is_dir(), "{}", folder.display());
  assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0, "an empty workbench");

  // Unmarked by hand, the name stands on a repository of its own: nothing takes it over, and the refusal names the
  // change that gives such an item a place.
  scratch.run(r#"UPDATE "repositories" SET "host" = 0"#, vec![]).await;

  let (status, refused) = assign_to(port, 94, None).await;

  assert_eq!(
    (status, refused["code"].as_str(), refused["next"].as_str().is_some()),
    (422, Some("no-host-repository"), true),
    "{refused}"
  );
}

// A `bmo-testbed` on the ground's `PATH` whose `status` answers the lanes the test wrote, so a launch reads a line of
// the test's own.
struct TestLine(tempfile::TempDir);

impl TestLine {
  fn new() -> Self {
    let bin = tempfile::tempdir().unwrap();
    let program = bin.path().join("bmo-testbed");
    let status = bin.path().join("status.json");

    std::fs::write(&program, format!("#!/bin/sh\nexec /bin/cat '{}'\n", status.display())).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();

    TestLine(bin)
  }

  fn stands(&self, waiting: usize, running: usize) {
    let runs = |count: usize| vec![json!({}); count];
    let status = json!({
      "queues": { "items": [{ "holders": runs(running), "waiting": runs(waiting), "placed": [] }] },
    });

    std::fs::write(self.0.path().join("status.json"), status.to_string()).unwrap();
  }

  fn unreadable(&self) {
    std::fs::remove_file(self.0.path().join("status.json")).unwrap();
  }

  async fn front(&self, scratch: &Scratch, home: &std::path::Path) -> u16 {
    let path = self.0.path().to_string_lossy().into_owned();
    let vars = BTreeMap::from([("PATH".to_owned(), path)]);

    standalone(&home.join("data"));

    let ground = seeded_with(scratch.db(), home, &vars).await;

    front(Arc::new(ground)).await
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_test_line_holds_a_new_job_but_one_labelled_to_start_now() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let line = TestLine::new();

  std::fs::create_dir_all(home.path().join("data")).unwrap();
  helper(&scratch, home.path()).await;

  let port = line.front(&scratch, home.path()).await;
  let code = |answer: &(u16, Value)| (answer.0, answer.1["code"].as_str().unwrap_or_default().to_owned());
  let held = (422, "test-line-held".to_owned());
  let started = (201, String::new());

  line.stands(2, 2);
  assert_eq!(code(&assign(port, 61).await), held, "as many wait as go");
  assert_eq!(code(&assign_labelled(port, 62, json!({ "start-now": "true" })).await), started);

  line.stands(1, 2);
  assert_eq!(code(&assign(port, 63).await), started, "the line shortened");

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (901, 63, 9, 'harness', 10, 'helper-w2', 100, 'job-901', 5, 'running', $1, 'work')"#,
      vec![agency_server::now_ms().into()],
    )
    .await;

  let (status, answer) = assign(port, 64).await;

  assert_eq!(status, 422, "a run waits and a job has just started: {answer}");
  assert!(answer["error"].as_str().unwrap_or_default().contains("between starts"), "{answer}");

  line.stands(0, 2);
  assert_eq!(code(&assign(port, 65).await), started, "no run waits, so no gap is kept");

  line.unreadable();
  assert_eq!(code(&assign(port, 66).await), started, "a line not read holds nothing");
}
