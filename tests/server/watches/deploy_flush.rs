//! The deploy queue flushed every hour (docs/agent-control.md, 「The deploy queue is flushed every hour」), read on a
//! clock the test sets: nothing started before the flush minutes have passed since the last flush, and then every
//! repository whose close record stands `waiting-batch` put live at its main's commit; the minutes the reader brings
//! setting the pace; a commit its repository's deployment holds waiting no more; a main its last run failed at left
//! for its mend; a repository of a change whose one before it is not live yet held for the next pass; a repository
//! nothing here deploys told once for each set of its waiting commits; and a commit waiting past the stale minutes
//! told once, with why it is not going live.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use agency_jobs::watches::deploy_flush::{Deployments, Follow, LAST_KEY, flush, follow};
use agency_jobs::watches::deploy_stalls::{self, Stall, Wait};
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;
use policy::job_notices::JOB_NOTICES;
use serde_json::{Value, json};

use crate::server::watches::goal_waits::{goal, ordered_by, under};
use crate::support::git::{at, git, web_checkout};
use crate::support::peers::{item, stand};
use crate::support::rows::supervisor;
use crate::support::scratch::Scratch;

const T0: i64 = 1_700_000_000_000;
const MINUTE: i64 = 60_000;

/// Deployments as a test sets them: main's commit for each checkout, and every deployment started, with its checkout,
/// its commit and its reason.
#[derive(Default)]
pub(crate) struct StandIn {
  pub(crate) mains: BTreeMap<PathBuf, String>,
  started: Mutex<Vec<(PathBuf, String, String)>>,
  /// Checkouts whose deploy call the testbed refuses, as its verb ends 2 with its refusal on standard error.
  refusing: Vec<PathBuf>,
}

impl StandIn {
  pub(crate) fn started(&self) -> Vec<(PathBuf, String, String)> {
    std::mem::take(&mut *self.started.lock().unwrap())
  }
}

impl Deployments for StandIn {
  async fn main_commit(&self, checkout: &Path) -> Result<String, String> {
    self.mains.get(checkout).cloned().ok_or_else(|| "no remote".to_owned())
  }

  async fn start(&self, checkout: &Path, commit: &str, why: &str) -> Result<String, String> {
    self
      .started
      .lock()
      .unwrap()
      .push((checkout.to_path_buf(), commit.to_owned(), why.to_owned()));

    if self.refusing.iter().any(|refusing| refusing == checkout) {
      return Err(format!(
        "bmo-testbed deploy ended exit status: 2: refused: {commit} failed in its gate in bmo-deploy-1, and the main branch still stands on it"
      ));
    }

    Ok("bmo-deploy-1".to_owned())
  }
}

/// An item whose close in `repository` left `commit` waiting for that repository's deployment.
fn waiting(id: i64, repository: &str, commit: &str) -> Value {
  item(
    id,
    "leased",
    json!({
      "scope": "-700",
      "closeRecord": [{ "repository": repository, "phase": "waiting-batch", "commit": commit }],
    }),
  )
}

fn interval() -> i64 {
  minutes() * MINUTE
}

// The flush minutes a test hands the flush: the policy's, which is what the chain says with no chain stood;
// the reading of the chain's word is the pass's, and a test hands the flush the number it read.
fn minutes() -> i64 {
  JOB_NOTICES.deploy_flush_minutes
}

#[tokio::test]
async fn every_repository_with_a_waiting_commit_is_put_live_once_the_flush_minutes_have_passed_and_not_before()
 {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let web = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), web.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (web.path().to_path_buf(), "web-main".to_owned()),
      (drive.path().to_path_buf(), "drive-main".to_owned()),
    ]
    .into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(82, waiting(82, "web", "bbbb2222"));
    held.items.insert(81, waiting(81, "web", "aaaa1111"));
    held.items.insert(83, waiting(83, "drive", "cccc3333"));
    held.items.insert(84, {
      let mut done = waiting(84, "web", "dddd4444");

      done["state"] = json!("done");
      done
    });
    // Work still open in web holds back no commit under no goal.
    held.items.insert(85, item(85, "open", json!({ "assigneeName": "web" })));
  }

  flush(db, &vars, &checkouts, home, T0, minutes(), &deployments).await.unwrap();
  assert!(deployments.started().is_empty(), "the first read only starts the clock");
  assert_eq!(settings::get(db, LAST_KEY).await.unwrap(), Some(T0.to_string()));

  flush(db, &vars, &checkouts, home, T0 + interval() - 1, minutes(), &deployments)
    .await
    .unwrap();
  assert!(deployments.started().is_empty(), "a moment short of the mark starts nothing");

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();

  let flushed = deployments.started();

  assert_eq!(
    flushed,
    [
      (
        drive.path().to_path_buf(),
        "drive-main".to_owned(),
        "Hourly flush of the deploy queue, carrying Job#83".to_owned()
      ),
      (
        web.path().to_path_buf(),
        "web-main".to_owned(),
        "Hourly flush of the deploy queue, carrying Job#81, Job#82".to_owned()
      ),
    ],
    "every repository with a commit waiting, at its main, the done item's commit left out"
  );

  flush(db, &vars, &checkouts, home, T0 + interval() + MINUTE, minutes(), &deployments)
    .await
    .unwrap();
  assert!(deployments.started().is_empty(), "the clock starts again from the flush");

  // The minutes in force are the reader's of the moment: a tick told fifteen since the last flush starts where
  // a tick told the policy's fifteen would not (docs/api.md, 「settings」).
  flush(db, &vars, &checkouts, home, T0 + interval() + 15 * MINUTE, 15, &deployments)
    .await
    .unwrap();
  assert_eq!(deployments.started().len(), 2, "the minutes the reader brings set the pace");
}

// "A refusal ... is written to agency's log and nothing else ... the next flush asks again, the other repositories
// of the same flush started all the same"
#[tokio::test]
async fn a_deploy_the_testbed_refuses_is_asked_again_at_the_next_flush_and_holds_no_other_repository_back()
{
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let web = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), web.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (web.path().to_path_buf(), "web-main".to_owned()),
      (drive.path().to_path_buf(), "drive-main".to_owned()),
    ]
    .into(),
    refusing: vec![web.path().to_path_buf()],
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let asked = |flushed: Vec<(PathBuf, String, String)>| -> Vec<PathBuf> {
    flushed.into_iter().map(|(checkout, _, _)| checkout).collect()
  };

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(81, waiting(81, "web", "aaaa1111"));
    held.items.insert(83, waiting(83, "drive", "cccc3333"));
  }

  flush(db, &vars, &checkouts, home, T0, minutes(), &deployments).await.unwrap();
  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();

  assert_eq!(
    asked(deployments.started()),
    [drive.path().to_path_buf(), web.path().to_path_buf()],
    "the refused repository holds the other back from nothing"
  );
  assert_eq!(settings::get(db, LAST_KEY).await.unwrap(), Some((T0 + interval()).to_string()));

  flush(db, &vars, &checkouts, home, T0 + interval() + MINUTE, minutes(), &deployments)
    .await
    .unwrap();
  assert!(deployments.started().is_empty(), "a refusal is not asked again before the next flush");

  flush(db, &vars, &checkouts, home, T0 + 2 * interval(), minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(
    asked(deployments.started()),
    [drive.path().to_path_buf(), web.path().to_path_buf()],
    "the next flush asks again"
  );
}

#[tokio::test]
async fn a_live_commit_waits_no_more_and_a_main_its_last_run_failed_at_waits_for_its_mend() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let mut deployments = StandIn {
    mains: [(place.path().to_path_buf(), second.clone())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let mut hour = 0;
  let mut flushed = async |deployments: &StandIn| {
    hour += 1;
    flush(db, &vars, &checkouts, home, T0 + hour * interval(), minutes(), deployments)
      .await
      .unwrap();

    deployments.started()
  };

  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();
  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(81, waiting(81, "web", &first));
  assert!(flushed(&deployments).await.is_empty(), "a commit the live one holds waits no more");
  assert!(peers.lock().unwrap().items[&81]["labels"]["change-merged"].is_string());

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(82, waiting(82, "web", &second));
  std::fs::write(
    root.path().join("deploy-progress.json"),
    json!({ "unit": "bmo-deploy-3", "commit": second, "refused": false, "ending": { "outcome": "failed" } })
      .to_string(),
  )
  .unwrap();
  assert!(flushed(&deployments).await.is_empty(), "main is what its last run failed at");

  deployments.mains.insert(place.path().to_path_buf(), "a-mend".to_owned());
  assert_eq!(
    flushed(&deployments).await,
    [(
      place.path().to_path_buf(),
      "a-mend".to_owned(),
      "Hourly flush of the deploy queue, carrying Job#82".to_owned()
    )],
    "a main moved past the failure is flushed"
  );
}

/// An item that ended in `state` whose close in `repository` left `commit` waiting for that repository's deployment.
fn ended(id: i64, state: &str, repository: &str, commit: &str) -> Value {
  item(
    id,
    state,
    json!({
      "scope": "-700",
      "closeRecord": [{ "repository": repository, "phase": "waiting-batch", "commit": commit }],
    }),
  )
}

#[tokio::test]
async fn an_ended_item_whose_commit_went_live_is_taken_back_and_no_deployment_is_started() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn {
    mains: [(place.path().to_path_buf(), second.clone())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(71, ended(71, "done", "web", &first));
    held.items.insert(72, ended(72, "dropped", "web", &first));
    held.items.insert(73, ended(73, "merged", "web", &second));
  }

  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();

  for id in [71, 72, 73] {
    let stood = peers.lock().unwrap().items[&id]["closeRecord"].clone();

    assert_eq!(stood, json!([]), "item {id} still waits: {stood}");
  }

  assert!(deployments.started().is_empty(), "an ended item starts no deployment");
}

#[tokio::test]
async fn an_ended_item_is_read_again_only_once_a_deployment_moved() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn::default();
  let home = Path::new("/nonexistent");
  let state = Follow::default();

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();

  // The deployment stands where it did: an ended item whose commit is live is not asked about.
  peers.lock().unwrap().items.insert(75, ended(75, "done", "web", &first));
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();

  let stood = peers.lock().unwrap().items[&75]["closeRecord"].clone();

  assert_ne!(stood, json!([]), "an unmoved deployment reads no ended item: {stood}");

  // The deployment moved: the next pass takes the record back.
  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();

  let stood = peers.lock().unwrap().items[&75]["closeRecord"].clone();

  assert_eq!(stood, json!([]), "a moved deployment takes the ended item's record back: {stood}");
}

// "the handled commit is recorded only when every take-back succeeded": a take-back the job service refuses leaves
// the deployment unhandled, so the next pass reads the ended item again and does what the failed pass could not.
#[tokio::test]
async fn an_ended_item_whose_take_back_failed_is_taken_back_by_the_next_pass() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn::default();
  let home = Path::new("/nonexistent");
  let state = Follow::default();

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(76, ended(76, "done", "web", &first));

  // The deployment moved, but the peer answers the take-back with a refusal: the record stays, and the moved
  // commit is not kept as handled.
  peers.lock().unwrap().failing.insert("/items/76/closes".to_owned());
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();

  let stood = peers.lock().unwrap().items[&76]["closeRecord"].clone();

  assert_eq!(
    stood,
    json!([{ "repository": "web", "phase": "waiting-batch", "commit": first }]),
    "a take-back that failed leaves the ended item's record: {stood}"
  );

  // The same deployment, the same state: the next pass reads the ended item again and takes its record back.
  peers.lock().unwrap().failing.remove("/items/76/closes");
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();

  let stood = peers.lock().unwrap().items[&76]["closeRecord"].clone();

  assert_eq!(stood, json!([]), "the pass after a failed take-back does it again: {stood}");
  assert!(deployments.started().is_empty(), "an ended item starts no deployment");
}

#[tokio::test]
async fn an_ended_item_whose_commit_is_not_live_keeps_its_record_and_starts_no_deployment() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn {
    mains: [(place.path().to_path_buf(), second.clone())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(74, ended(74, "done", "web", &second));
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();

  let stood = peers.lock().unwrap().items[&74]["closeRecord"].clone();

  assert_eq!(
    stood,
    json!([{ "repository": "web", "phase": "waiting-batch", "commit": second }]),
    "{stood}"
  );
  assert!(deployments.started().is_empty(), "an ended item's commit alone starts no deployment");
  assert!(
    peers.lock().unwrap().instructed().is_empty(),
    "an ended item's commit is told to no one"
  );
}

/// The instructions told under `kind` so far, oldest first.
fn told_of(peers: &crate::support::peers::Peers, kind: &str) -> Vec<Value> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .into_iter()
    .filter(|told| told["kind"] == kind)
    .collect()
}

fn order(told: &Value) -> &str {
  told["said"]["order"].as_str().unwrap()
}

// "A flush that finds commits waiting for a repository no deployment of this machine puts live tells the orderer of
// each waiting item at once ... told once for each set of waiting commits of the repository"
#[tokio::test]
async fn a_repository_nothing_here_deploys_is_told_once_for_each_set_of_its_waiting_commits() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let site = tempfile::tempdir().unwrap();
  let checkouts: BTreeMap<String, PathBuf> = [("site".to_owned(), site.path().to_path_buf())].into();
  // The site's checkout declares no deploy root, and the testbed refuses its deployment.
  let deployments = StandIn {
    mains: [(site.path().to_path_buf(), "site-main".to_owned())].into(),
    refusing: vec![site.path().to_path_buf()],
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(81, waiting(81, "site", "aaaa1111"));
    held.items.insert(82, waiting(82, "lost", "bbbb2222"));
  }

  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();
  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();

  let site_told = told_of(&peers, "deploy-undeployable:site");
  let lost_told = told_of(&peers, "deploy-undeployable:lost");

  assert_eq!(site_told.len(), 1, "{site_told:#?}");
  assert_eq!(site_told[0]["room"], json!(-700));
  assert_eq!(site_told[0]["events"], json!(["deploy-undeployable:#81"]));
  assert!(order(&site_told[0]).contains("names no [deploy] root"), "{}", order(&site_told[0]));
  assert!(order(&site_told[0]).contains("Job#81 at aaaa1111"), "{}", order(&site_told[0]));
  assert_eq!(lost_told.len(), 1, "{lost_told:#?}");
  assert!(
    order(&lost_told[0]).contains(&JOB_NOTICES.deploy_why_no_checkout),
    "{}",
    order(&lost_told[0])
  );

  flush(db, &vars, &checkouts, home, T0 + 2 * interval(), minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(
    told_of(&peers, "deploy-undeployable:site").len(),
    1,
    "the same commits are told no more"
  );

  peers.lock().unwrap().items.insert(83, waiting(83, "site", "cccc3333"));
  flush(db, &vars, &checkouts, home, T0 + 3 * interval(), minutes(), &deployments)
    .await
    .unwrap();

  let site_told = told_of(&peers, "deploy-undeployable:site");

  assert_eq!(site_told.len(), 2, "another commit waiting tells again: {site_told:#?}");
  assert_eq!(site_told[1]["events"], json!(["deploy-undeployable:#81", "deploy-undeployable:#83"]));
  assert_eq!(told_of(&peers, "deploy-undeployable:lost").len(), 1);
}

// "A flush that finds it still waiting `deploy_stale_minutes` ... after that moment tells the orderer of its item
// once for that item and commit ... naming ... why it is not going live as that flush read it"
#[tokio::test]
async fn a_commit_still_waiting_past_the_stale_minutes_is_told_once_with_why_it_is_not_going_live() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [("web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn {
    mains: [(place.path().to_path_buf(), second.clone())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let stale = JOB_NOTICES.deploy_stale_minutes * MINUTE;

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(81, waiting(81, "web", &second));
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  // The first flush reads it waiting at T0 + interval; it is told once the stale minutes have passed since.
  let mut at = T0;

  while at < T0 + interval() + stale - interval() {
    at += interval();
    flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();
  }

  assert!(
    told_of(&peers, "deploy-stale:web").is_empty(),
    "a moment short of the bound tells nothing"
  );

  at += interval();
  flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();

  let told = told_of(&peers, "deploy-stale:web");
  let hours = (JOB_NOTICES.deploy_stale_minutes / 60).to_string();

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["events"], json!(["deploy-stale:#81"]));
  assert!(order(&told[0]).contains(&format!("waited {hours}h")), "{}", order(&told[0]));
  assert!(order(&told[0]).contains(&JOB_NOTICES.deploy_why_asked), "{}", order(&told[0]));
  assert!(order(&told[0]).contains(&format!("Job#81 at {}", &second[..12])), "{}", order(&told[0]));
  assert!(
    told_of(&peers, "deploy-undeployable:web").is_empty(),
    "a repository that deploys is no such one"
  );

  at += interval();
  flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();
  assert_eq!(told_of(&peers, "deploy-stale:web").len(), 1, "told once for the item and commit");

  // Another item whose commit has waited as long behind a failed run is told with that run's reason.
  peers.lock().unwrap().items.insert(82, waiting(82, "web", &second));
  std::fs::write(
    root.path().join("deploy-progress.json"),
    json!({ "unit": "bmo-deploy-3", "commit": second, "refused": false,
      "ending": { "outcome": "failed", "why": "the suite failed" } })
    .to_string(),
  )
  .unwrap();

  for _ in 0..=JOB_NOTICES.deploy_stale_minutes / JOB_NOTICES.deploy_flush_minutes {
    at += interval();
    flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();
  }

  let told = told_of(&peers, "deploy-stale:web");
  let of = |item: &str| -> Vec<&Value> {
    told
      .iter()
      .filter(|told| told["events"] == json!([format!("deploy-stale:#{item}")]))
      .collect()
  };
  let second = of("82");

  assert_eq!(second.len(), 1, "{told:#?}");
  assert!(order(second[0]).contains("bmo-deploy-3, ended failed"), "{}", order(second[0]));
  assert!(order(second[0]).contains("the suite failed"), "{}", order(second[0]));

  // The item told before has waited another bound: told again, and raised to the owner's private room.
  let first = of("81");
  let rooms: Vec<&Value> = first.iter().map(|told| &told["room"]).collect();

  assert_eq!(rooms, [&json!(-700), &json!(-700), &Value::Null], "{first:#?}");
}

/// An item whose change spans repositories, each entry `waiting-batch`.
fn waiting_in_record(id: i64, repositories: &[(&str, &str)]) -> Value {
  item(
    id,
    "leased",
    json!({
      "scope": "-700",
      "closeRecord": repositories
        .iter()
        .map(|(repository, commit)| json!({ "repository": repository, "phase": "waiting-batch", "commit": commit }))
        .collect::<Vec<_>>(),
    }),
  )
}

/// A checkout of `name` with two commits and a deploy root of its own.
fn named_checkout(path: &Path, root: &Path, name: &str) -> (String, String) {
  git(&["init", "-q", "-b", "main", &at(path)]);
  git(&["-C", &at(path), "commit", "-q", "--allow-empty", "-m", "the first"]);

  let first = git(&["-C", &at(path), "rev-parse", "HEAD"]);

  git(&["-C", &at(path), "commit", "-q", "--allow-empty", "-m", "the second"]);
  std::fs::write(
    path.join("testbed.toml"),
    format!("name = \"{name}\"\n\n[deploy]\nroot = \"{}\"\n", at(root)),
  )
  .unwrap();

  (first, git(&["-C", &at(path), "rev-parse", "HEAD"]))
}

#[tokio::test]
async fn the_next_repository_of_a_change_is_asked_as_the_one_before_it_went_live() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let first_place = tempfile::tempdir().unwrap();
  let first_root = tempfile::tempdir().unwrap();
  let next_place = tempfile::tempdir().unwrap();
  let next_root = tempfile::tempdir().unwrap();
  let (first_base, first_head) = named_checkout(first_place.path(), first_root.path(), "agency");
  let (_, next_head) = named_checkout(next_place.path(), next_root.path(), "web");
  let checkouts: BTreeMap<String, PathBuf> = [
    ("agency".to_owned(), first_place.path().to_path_buf()),
    ("web".to_owned(), next_place.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (first_place.path().to_path_buf(), first_head.clone()),
      (next_place.path().to_path_buf(), next_head.clone()),
    ]
    .into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();
  // The change's own order puts `agency` first and `web` behind it, whatever order the record lists them in.
  let change = waiting_in_record(90, &[("web", &first_base), ("agency", &first_base)]);

  peers.lock().unwrap().items.insert(90, ordered_by(change, "agency>web"));

  // The flush begins the change: the first repository is asked for, and the one behind it is held.
  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(
    deployments.started(),
    [(
      first_place.path().to_path_buf(),
      first_head.clone(),
      "Hourly flush of the deploy queue, carrying Job#90".to_owned()
    )],
    "the change goes live in its order"
  );

  // Its deployment ended live: the short read takes that entry back and asks for the next repository at once,
  // with no flush minute elapsed.
  std::fs::write(first_root.path().join("deployed.json"), json!({ "commit": first_head }).to_string())
    .unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();

  assert_eq!(
    deployments.started(),
    [(
      next_place.path().to_path_buf(),
      next_head.clone(),
      "Hourly flush of the deploy queue, carrying Job#90".to_owned()
    )],
    "the next repository follows the one that went live, without waiting for the flush"
  );
  let stood = peers.lock().unwrap().items[&90].clone();

  assert_eq!(
    stood["closeRecord"],
    json!([{ "repository": "web", "phase": "waiting-batch", "commit": first_base }]),
    "{stood}"
  );
  assert_eq!(stood["labels"]["live-repositories"], json!("agency"));

  // Nothing is left lived: the same read asks for nothing again.
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();
  assert!(deployments.started().is_empty(), "an item whose record is empty carries no change on");
}

#[tokio::test]
async fn a_deployment_that_failed_holds_the_repositories_after_it_until_a_mend() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let failed_place = tempfile::tempdir().unwrap();
  let failed_root = tempfile::tempdir().unwrap();
  let next_place = tempfile::tempdir().unwrap();
  let next_root = tempfile::tempdir().unwrap();
  let (_, failed_head) = named_checkout(failed_place.path(), failed_root.path(), "agency");
  let (_, next_head) = named_checkout(next_place.path(), next_root.path(), "web");
  let checkouts: BTreeMap<String, PathBuf> = [
    ("agency".to_owned(), failed_place.path().to_path_buf()),
    ("web".to_owned(), next_place.path().to_path_buf()),
  ]
  .into();
  let mut deployments = StandIn {
    mains: [
      (failed_place.path().to_path_buf(), failed_head.clone()),
      (next_place.path().to_path_buf(), next_head.clone()),
    ]
    .into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let mut hour = 0;
  let mut flushed = async |deployments: &StandIn| {
    hour += 1;
    flush(db, &vars, &checkouts, home, T0 + hour * interval(), minutes(), deployments)
      .await
      .unwrap();

    deployments.started()
  };

  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  // The first repository's last run ended failed on the very commit its main stands on.
  std::fs::write(
    failed_root.path().join("deploy-progress.json"),
    json!({
      "unit": "bmo-deploy-7",
      "commit": failed_head,
      "refused": false,
      "ending": { "outcome": "failed" },
    })
    .to_string(),
  )
  .unwrap();
  let change = waiting_in_record(91, &[("agency", &failed_head), ("web", &next_head)]);

  peers.lock().unwrap().items.insert(91, ordered_by(change, "agency>web"));

  assert!(
    flushed(&deployments).await.is_empty(),
    "a main its last run failed at is not deployed again"
  );

  // Every pass that finds it held at its own failure finds the repository behind it held too, and the failure is
  // told once across them.
  for _ in 0..=JOB_NOTICES.deploy_stale_minutes / JOB_NOTICES.deploy_flush_minutes {
    assert!(
      flushed(&deployments).await.is_empty(),
      "nothing is offered past an entry that is not live"
    );
  }

  let told = told_of(&peers, "deploy-stale:agency");

  assert_eq!(told.len(), 1, "{told:#?}");
  assert!(order(&told[0]).contains("Job#91"), "{}", order(&told[0]));
  assert!(order(&told[0]).contains("bmo-deploy-7"), "{}", order(&told[0]));
  assert!(told_of(&peers, "deploy-stale:web").is_empty(), "the one behind is not told as waiting");
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();
  assert!(deployments.started().is_empty(), "nothing stands lived, so no repository is carried on");

  // A mend moves main past the failure, and the close of the mend writes the new commit into the record: the
  // change goes on in its order, one repository at a time.
  deployments.mains.insert(failed_place.path().to_path_buf(), "a-mend".to_owned());
  let change = waiting_in_record(91, &[("agency", "a-mend"), ("web", &next_head)]);

  peers.lock().unwrap().items.insert(91, ordered_by(change, "agency>web"));
  assert_eq!(
    flushed(&deployments).await,
    [(
      failed_place.path().to_path_buf(),
      "a-mend".to_owned(),
      "Hourly flush of the deploy queue, carrying Job#91".to_owned()
    )],
    "the failed repository goes first, and the one behind it still waits"
  );

  std::fs::write(failed_root.path().join("deployed.json"), json!({ "commit": "a-mend" }).to_string())
    .unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();

  assert_eq!(
    deployments.started(),
    [(
      next_place.path().to_path_buf(),
      next_head.clone(),
      "Hourly flush of the deploy queue, carrying Job#91".to_owned()
    )],
    "the repository behind it is reached once the failed one is live"
  );
}

// A close record written under the name before the repository took its `bmo-` one is flushed in the checkout
// held under the declared name: the waiting commit is offered there, the entry whose commit stands live is
// taken back under the name the record itself kept, and a commit waiting too long is told under the declared
// name.
#[tokio::test]
async fn a_record_written_under_the_old_name_is_flushed_and_told_under_the_declared_one() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let (first, second) = named_checkout(place.path(), root.path(), "bmo-web");
  let checkouts: BTreeMap<String, PathBuf> = [("bmo-web".to_owned(), place.path().to_path_buf())].into();
  let deployments = StandIn {
    mains: [(place.path().to_path_buf(), second.clone())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(81, waiting(81, "web", &first));
    held.items.insert(82, waiting(82, "web", "aaaa1111"));
  }

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();

  assert_eq!(
    deployments.started(),
    [(
      place.path().to_path_buf(),
      second.clone(),
      "Hourly flush of the deploy queue, carrying Job#82".to_owned()
    )],
    "the checkout is reached under the declared name, and the live entry holds nothing back"
  );

  let stood = peers.lock().unwrap().items[&81]["closeRecord"].clone();

  assert_eq!(stood, json!([]), "the entry written under the old name is taken back: {stood}");

  // The commit that is not live keeps waiting: told once its bound has passed, and told under the declared
  // name the checkout gives.
  let mut at = T0 + interval();

  while at < T0 + interval() + JOB_NOTICES.deploy_stale_minutes * MINUTE {
    at += interval();
    flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();
  }

  let told = told_of(&peers, "deploy-stale:bmo-web");

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["events"], json!(["deploy-stale:#82"]));
  assert!(order(&told[0]).contains("bmo-web"), "{}", order(&told[0]));
  assert!(told_of(&peers, "deploy-stale:web").is_empty(), "the old name tells nothing");
}

#[tokio::test]
async fn a_stale_commit_s_raised_line_leaves_out_an_item_whose_room_is_bound_to_its_scope() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let service = JobService::of(&vars).expect("the job service");
  let mut bound = waiting(84, "web", "c0ffee");

  bound["scope"] = json!("project:p");
  bound["roomId"] = json!(-940);

  let waits: BTreeMap<String, Vec<Wait>> = [(
    "web".to_owned(),
    [waiting(81, "web", "c0ffee"), bound]
      .into_iter()
      .map(|item| Wait {
        item,
        commit: "c0ffee".to_owned(),
      })
      .collect(),
  )]
  .into();
  let stalls: BTreeMap<String, Stall> = [(
    "web".to_owned(),
    Stall {
      why: "nothing has put it live".to_owned(),
      undeployable: false,
    },
  )]
  .into();
  let stale = JOB_NOTICES.deploy_stale_minutes * MINUTE;

  for at in [T0, T0 + stale, T0 + 2 * stale] {
    deploy_stalls::told(db, &vars, &service, &waits, &stalls, at).await.unwrap();
  }

  let told = told_of(&peers, "deploy-stale:web");
  let of = |room: Value| told.iter().filter(|told| told["room"] == room).collect::<Vec<_>>();
  let raised = of(Value::Null);

  assert_eq!(of(json!(-940)).len(), 2, "{told:#?}");
  assert_eq!(raised.len(), 1, "{told:#?}");
  assert_eq!(raised[0]["events"], json!(["deploy-stale:#81"]));
}

#[tokio::test]
async fn a_raised_line_goes_to_each_ordering_supervisor_s_account_with_its_own_items() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let service = JobService::of(&vars).expect("the job service");
  let mut waits = vec![];

  for (id, name, account) in [(86, "sv-a", 4i64), (87, "sv-b", 8)] {
    supervisor(db, name, &[("owner_account", account.into())]).await;
    peers.lock().unwrap().private_rooms.insert(account, -100 * account);

    let mut item = waiting(id, "web", "c0ffee");

    item["labels"] = json!({ "ordered-by": name });
    waits.push(Wait {
      item,
      commit: "c0ffee".to_owned(),
    });
  }

  let waits: BTreeMap<String, Vec<Wait>> = [("web".to_owned(), waits)].into();
  let stalls: BTreeMap<String, Stall> = [(
    "web".to_owned(),
    Stall {
      why: "nothing has put it live".to_owned(),
      undeployable: false,
    },
  )]
  .into();
  let stale = JOB_NOTICES.deploy_stale_minutes * MINUTE;

  for at in [T0, T0 + stale, T0 + 2 * stale] {
    deploy_stalls::told(db, &vars, &service, &waits, &stalls, at).await.unwrap();
  }

  let told = told_of(&peers, "deploy-stale:web");

  for (room, name, item) in [(-400, "sv-a", 86), (-800, "sv-b", 87)] {
    let raised: Vec<(&Value, &Value)> = told
      .iter()
      .filter(|told| told["room"] == room)
      .map(|told| (&told["agentName"], &told["events"]))
      .collect();

    assert_eq!(raised, [(&json!(name), &json!([format!("deploy-stale:#{item}")]))]);
  }
}

/// The checkouts of `web` and `drive`, each with a main of its own.
fn two_repositories() -> (tempfile::TempDir, tempfile::TempDir, BTreeMap<String, PathBuf>, StandIn) {
  let web = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let checkouts = [
    ("web".to_owned(), web.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (web.path().to_path_buf(), "web-main".to_owned()),
      (drive.path().to_path_buf(), "drive-main".to_owned()),
    ]
    .into(),
    ..StandIn::default()
  };

  (web, drive, checkouts, deployments)
}

#[tokio::test]
async fn a_goals_commits_are_deployed_once_its_last_item_merges_and_are_not_timed_while_they_wait() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let (web, _drive, checkouts, deployments) = two_repositories();
  let home = Path::new("/nonexistent");
  let days = 3 * 24 * 60 * MINUTE;

  goal(&peers, "g1", json!({ "account": 1 }));

  for id in 81..=84 {
    let merged = under(id, "leased", "g1", "web", &[("web", &format!("commit-{id}"))]);

    peers.lock().unwrap().items.insert(id, merged);
  }

  peers.lock().unwrap().items.insert(85, under(85, "open", "g1", "web", &[]));
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  for at in [T0 + interval(), T0 + days] {
    flush(db, &vars, &checkouts, home, at, minutes(), &deployments).await.unwrap();
    assert!(deployments.started().is_empty(), "the goal still has an item at work in web");
  }

  let last = under(85, "leased", "g1", "web", &[("web", "commit-85")]);

  peers.lock().unwrap().items.insert(85, last);
  flush(db, &vars, &checkouts, home, T0 + 2 * days, minutes(), &deployments)
    .await
    .unwrap();

  assert_eq!(
    deployments.started(),
    [(
      web.path().to_path_buf(),
      "web-main".to_owned(),
      "Hourly flush of the deploy queue, carrying Job#81, Job#82, Job#83, Job#84, Job#85".to_owned()
    )]
  );
  assert!(
    peers.lock().unwrap().instructed().is_empty(),
    "the wait for the goal is told as no stall"
  );
}

#[tokio::test]
async fn a_goal_that_cannot_be_read_starts_nothing_and_is_read_again() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let (_web, _drive, checkouts, deployments) = two_repositories();
  let home = Path::new("/nonexistent");

  goal(&peers, "g1", json!({ "account": 1 }));
  peers
    .lock()
    .unwrap()
    .items
    .insert(81, under(81, "leased", "g1", "web", &[("web", "aaaa1111")]));
  peers.lock().unwrap().failing.insert("/goals/g1".to_owned());
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap_err();
  assert!(deployments.started().is_empty());
  assert_eq!(settings::get(db, LAST_KEY).await.unwrap(), Some(T0.to_string()));

  peers.lock().unwrap().failing.clear();
  flush(db, &vars, &checkouts, home, T0 + interval() + MINUTE, minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(deployments.started().len(), 1);
}

#[tokio::test]
async fn a_change_is_followed_into_its_next_repository_only_where_its_goal_lets_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let (first, _) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), place.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [(drive.path().to_path_buf(), "drive-main".to_owned())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let change = under(81, "leased", "g1", "web", &[("web", &first), ("drive", "bbbb2222")]);
  let change = ordered_by(change, "web>drive");

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  goal(&peers, "g1", json!({ "account": 1 }));
  peers.lock().unwrap().items.insert(81, change.clone());
  peers.lock().unwrap().items.insert(82, under(82, "open", "g1", "drive", &[]));
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();
  assert!(deployments.started().is_empty(), "drive still has the goal's other item to merge");

  // A judgement that fails leaves the live entry, so the pass that reads it carries the change on.
  peers.lock().unwrap().items.insert(81, change);
  peers.lock().unwrap().items.remove(&82);
  peers.lock().unwrap().failing.insert("/goals/g1".to_owned());

  let state = Follow::default();

  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap_err();
  assert!(deployments.started().is_empty());

  peers.lock().unwrap().failing.clear();
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();
  assert_eq!(deployments.started().len(), 1, "drive follows web");
}

#[tokio::test]
async fn a_repository_carrying_the_later_half_of_a_change_is_started_once_the_earlier_one_is_live() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), place.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (place.path().to_path_buf(), second.clone()),
      (drive.path().to_path_buf(), "drive-main".to_owned()),
    ]
    .into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let started = |deployments: &StandIn| -> Vec<PathBuf> {
    deployments.started().into_iter().map(|(checkout, _, _)| checkout).collect()
  };

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();
  let change = under(81, "leased", "none", "web", &[("web", &second), ("drive", "bbbb2222")]);

  peers.lock().unwrap().items.insert(81, ordered_by(change, "web>drive"));
  peers.lock().unwrap().items.insert(83, waiting(83, "drive", "cccc3333"));

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(started(&deployments), [place.path().to_path_buf()]);

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();
  assert_eq!(started(&deployments), [drive.path().to_path_buf()]);
}

#[tokio::test]
async fn repositories_with_no_order_are_started_together_and_following_starts_neither_again() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let (first, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), place.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [
      (place.path().to_path_buf(), second.clone()),
      (drive.path().to_path_buf(), "drive-main".to_owned()),
    ]
    .into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": first }).to_string()).unwrap();
  settings::set(db, LAST_KEY, &T0.to_string()).await.unwrap();
  peers
    .lock()
    .unwrap()
    .items
    .insert(92, waiting_in_record(92, &[("web", &second), ("drive", "bbbb2222")]));

  flush(db, &vars, &checkouts, home, T0 + interval(), minutes(), &deployments)
    .await
    .unwrap();
  assert_eq!(deployments.started().len(), 2);

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  follow(db, &vars, &checkouts, home, &deployments, &Follow::default()).await.unwrap();
  assert!(deployments.started().is_empty());
}

#[tokio::test]
async fn a_commit_is_live_only_once_its_run_ended_live_and_its_entry_goes_only_once_the_item_says_so() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let root = tempfile::tempdir().unwrap();
  let drive = tempfile::tempdir().unwrap();
  let (_, second) = web_checkout(place.path(), root.path());
  let checkouts: BTreeMap<String, PathBuf> = [
    ("web".to_owned(), place.path().to_path_buf()),
    ("drive".to_owned(), drive.path().to_path_buf()),
  ]
  .into();
  let deployments = StandIn {
    mains: [(drive.path().to_path_buf(), "drive-main".to_owned())].into(),
    ..StandIn::default()
  };
  let home = Path::new("/nonexistent");
  let state = Follow::default();
  let run = |ending: Value| {
    let record = json!({ "unit": "bmo-deploy-4", "commit": second, "refused": false, "ending": ending });

    std::fs::write(root.path().join("deploy-progress.json"), record.to_string()).unwrap();
  };
  let record = || peers.lock().unwrap().items[&93]["closeRecord"].as_array().unwrap().len();
  let change = waiting_in_record(93, &[("web", &second), ("drive", "bbbb2222")]);

  std::fs::write(root.path().join("deployed.json"), json!({ "commit": second }).to_string()).unwrap();
  peers.lock().unwrap().items.insert(93, ordered_by(change, "web>drive"));
  run(Value::Null);
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();
  assert_eq!(record(), 2, "the run has written what runs and not yet ended");
  assert!(deployments.started().is_empty());

  run(json!({ "outcome": "live" }));
  // The label's write is answered as failed, so the entry stays.
  peers.lock().unwrap().lost.insert("PATCH /items".to_owned());
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();
  assert_eq!(record(), 2);

  peers.lock().unwrap().lost.clear();
  deployments.started();
  follow(db, &vars, &checkouts, home, &deployments, &state).await.unwrap();
  assert_eq!(record(), 1);
  assert_eq!(peers.lock().unwrap().items[&93]["labels"]["live-repositories"], json!("web"));
}
