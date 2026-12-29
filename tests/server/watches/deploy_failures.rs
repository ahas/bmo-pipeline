//! Deployments told at their end (docs/agent-control.md, 「A deployment's end is told」): a progress record read as its run's judgement; a failed run told once, to the orderer of each waiting
//! item whose commit it holds, one instruction an orderer, and to the owner's private room where it carries none; a
//! first pass telling nothing of what had already ended; a run whose record a later run wrote over judged by its
//! unit's journal once its unit has ended; a run that went live told to the rooms of the items it carries, those
//! the follow-on already took back among them, woken for an item all of whose commits are live and riding with
//! the next round else; and no run's start told.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Mutex;

use agency_jobs::overruns;
use agency_jobs::stage_time::Line;
use agency_jobs::watches::deploy_failures::{
  Failure, Judgement, Root, STATE_KEY, State, Units, event_line, from_event, judged, watched,
};
use agency_server::peers::brain::NoBrain;
use agency_server::queue::settings;
use policy::job_notices::JOB_NOTICES;
use serde_json::{Value, json};

use crate::server::after_work::Held;
use crate::support::git::git_in;
use crate::support::peers::{Peers, item, stand};
use crate::support::scratch::Scratch;

/// Units as a test sets them: those still running, and the `deploy-failed` payload each one's journal holds.
#[derive(Default)]
struct StandIn {
  running: Mutex<BTreeSet<String>>,
  failed: BTreeMap<String, Value>,
}

impl Units for StandIn {
  async fn active(&self, unit: &str) -> Option<bool> {
    Some(self.running.lock().unwrap().contains(unit))
  }

  async fn failed_event(&self, unit: &str) -> Option<Value> {
    self.failed.get(unit).cloned()
  }
}

/// A checkout holding two commits, the first a close handed over and the second the batch's head.
fn checkout(path: &Path) -> (String, String) {
  git_in(path, &["init", "-q", "-b", "main"]);
  git_in(path, &["commit", "-q", "--allow-empty", "-m", "the mend"]);

  let handed = git_in(path, &["rev-parse", "HEAD"]);

  git_in(path, &["commit", "-q", "--allow-empty", "-m", "the batch's head"]);

  (handed, git_in(path, &["rev-parse", "HEAD"]))
}

fn record(unit: &str, commit: &str, ending: Value) -> Value {
  json!({
    "unit": unit, "pid": 1, "commit": commit, "repository": "web", "startedAt": 1,
    "plan": ["check", "backup"], "stages": [{ "stage": "check", "at": 2 }], "ahead": [], "running": null,
    "rolledBack": false, "refused": false, "ending": ending,
  })
}

fn write(root: &Path, record: &Value) {
  std::fs::write(root.join("deploy-progress.json"), record.to_string()).unwrap();
}

fn waiting(id: i64, room: &str, commit: &str) -> Value {
  item(
    id,
    "leased",
    json!({
      "scope": room,
      "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": commit }],
    }),
  )
}

fn order(instruction: &Value) -> &str {
  instruction["said"]["order"].as_str().unwrap()
}

#[test]
fn a_progress_record_is_judged_by_its_outcome_and_a_journal_line_by_its_event() {
  let failed = judged(
    &record("u", "abc", json!({ "outcome": "stopped", "why": "the gate failed" })),
    "web",
    true,
  );

  assert_eq!(
    failed,
    Judgement::Failed(Failure {
      repository: "web".to_owned(),
      commit: "abc".to_owned(),
      unit: "u".to_owned(),
      outcome: "stopped".to_owned(),
      stage: Some("check".to_owned()),
      reason: Some("the gate failed".to_owned()),
    })
  );
  assert_eq!(judged(&record("u", "abc", json!({ "outcome": "live" })), "web", true), Judgement::Live);

  let mut refused = record("u", "abc", json!({ "outcome": "stopped" }));

  refused["refused"] = json!(true);
  assert_eq!(judged(&refused, "web", true), Judgement::Refused, "a refusal broke nothing");
  assert_eq!(judged(&record("u", "abc", Value::Null), "web", false), Judgement::Running);

  let Judgement::Failed(cut) = judged(&record("u", "abc", Value::Null), "web", true) else {
    panic!("a unit ended with no outcome written is cut off");
  };

  assert_eq!(cut.outcome, JOB_NOTICES.deploy_cut_off);

  let Judgement::Failed(renamed) =
    judged(&record("u", "abc", json!({ "outcome": "failed" })), "bmo-web", true)
  else {
    panic!("a run that ended failed is judged failed");
  };

  assert_eq!(
    renamed.repository, "bmo-web",
    "the failure names the repository as the root gives it, not as its record wrote"
  );

  let line = r#"event: deploy-failed {"repository":"web","commit":"abc","detail":{"commit":"abc","stage":"restart","reason":"no answer","rolled_back":true,"journal":"j"}}"#;
  let (name, payload) = event_line(line).unwrap();
  let told = from_event(&payload, "u", "fallback");

  assert_eq!(name, "deploy-failed");
  assert_eq!((told.outcome.as_str(), told.stage.as_deref()), ("rolled-back", Some("restart")));
  assert_eq!(told.repository, "fallback", "and a journal-told failure names it the same way");
  assert_eq!(event_line("deploying abc: a subject"), None);
}

#[tokio::test]
async fn a_failed_deployment_is_told_once_to_each_room_of_the_items_it_carries() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let units = StandIn::default();

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(71, waiting(71, "-700", &handed));
    held.items.insert(72, waiting(72, "-800", &head));
    // A commit of another repository, which this checkout does not hold.
    held.items.insert(73, waiting(73, "-700", "0123456789abcdef0123456789abcdef01234567"));
    // Work closed in two repositories: its pair of this repository is read, whatever the summing pair names.
    held.items.insert(
      74,
      item(
        74,
        "leased",
        json!({ "scope": "-700", "closeRecord": [
          { "repository": "drive", "phase": "waiting-batch", "commit": "0123456789abcdef0123456789abcdef01234567" },
          { "repository": "web", "phase": "waiting-batch", "commit": handed },
        ] }),
      ),
    );
    // Another repository's pair, whatever commit it names, is no commit of this repository's.
    held.items.insert(
      75,
      item(
        75,
        "leased",
        json!({ "scope": "-700", "closeRecord": [{ "repository": "drive", "phase": "waiting-batch", "commit": handed }] }),
      ),
    );
  }

  // The first pass tells nothing of a run that had already ended.
  write(
    place.path(),
    &record("bmo-deploy-1", &head, json!({ "outcome": "failed", "why": "old" })),
  );
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  assert!(peers.lock().unwrap().instructed().is_empty());

  units.running.lock().unwrap().insert("bmo-deploy-2".to_owned());
  write(place.path(), &record("bmo-deploy-2", &head, Value::Null));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  assert!(peers.lock().unwrap().instructed().is_empty(), "a run first seen running tells nothing");

  units.running.lock().unwrap().clear();
  write(
    place.path(),
    &record("bmo-deploy-2", &head, json!({ "outcome": "stopped", "why": "the gate failed" })),
  );
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let told = told_as(&peers, "deploy-failed:");
  let rooms: Vec<Value> = told.iter().map(|told| told["room"].clone()).collect();

  assert_eq!(rooms, [json!(-800), json!(-700)], "one instruction a room, once: {told:#?}");
  assert_eq!(told[1]["kind"], "deploy-failed:bmo-deploy-2");
  assert_eq!(told[1]["events"], json!(["deploy-failed:#71", "deploy-failed:#74"]));

  let said = order(&told[1]);

  assert_eq!(
    said,
    format!("web {} failed at check: the gate failed; carries Job#71, Job#74", &head[..12])
  );
  assert!(!said.contains("#73"), "an item of another repository: {said}");
  assert!(!said.contains("#75"), "an item waiting on another repository alone: {said}");
}

// Two accounts' items that name no room are told apart: each supervisor gets a notice of its own items alone.
#[tokio::test]
async fn items_of_two_supervisors_with_no_room_are_told_apart() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let units = StandIn::default();

  for (id, supervisor) in [(76, "sv-a"), (77, "sv-b")] {
    let extra = json!({
      "labels": { "ordered-by": supervisor },
      "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": handed }],
    });

    peers.lock().unwrap().items.insert(id, item(id, "leased", extra));
  }

  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  write(
    place.path(),
    &record("bmo-deploy-1", &head, json!({ "outcome": "failed", "why": "broke" })),
  );
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let told: Vec<(Value, Value)> = told_as(&peers, "deploy-failed:")
    .iter()
    .map(|told| (told["agentName"].clone(), told["events"].clone()))
    .collect();

  assert_eq!(
    told,
    [
      (json!("sv-a"), json!(["deploy-failed:#76"])),
      (json!("sv-b"), json!(["deploy-failed:#77"])),
    ]
  );
}

// A run whose progress record still names the repository by its old name is told under the name the root's
// declaration gives, and carries the items whose close entries stand under that old name.
#[tokio::test]
async fn a_root_under_its_declared_name_carries_the_items_whose_closes_stand_under_the_old_one() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "bmo-web".to_owned(),
  }];
  let units = StandIn::default();

  peers.lock().unwrap().items.insert(
    71,
    item(
      71,
      "leased",
      json!({
        "scope": "-700",
        "closeRecord": [{ "repository": "web", "phase": "waiting-batch", "commit": handed }],
      }),
    ),
  );

  settings::set(db, STATE_KEY, "{}").await.unwrap();
  write(
    place.path(),
    &record("bmo-deploy-4", &head, json!({ "outcome": "failed", "why": "the gate failed" })),
  );
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let told = told_as(&peers, "deploy-failed:");

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(
    told[0]["events"],
    json!(["deploy-failed:#71"]),
    "the entry written under the old name is carried by the declared root"
  );
  assert_eq!(
    order(&told[0]),
    format!("bmo-web {} failed at check: the gate failed; carries Job#71", &head[..12]),
    "the failure is told under the declared name, not the one the record wrote"
  );
}

// The instructions told so far whose kind opens on `kind`.
fn told_as(peers: &Peers, kind: &str) -> Vec<Value> {
  let told = peers.lock().unwrap().instructed();

  told
    .into_iter()
    .filter(|told| told["kind"].as_str().is_some_and(|said| said.starts_with(kind)))
    .collect()
}

#[tokio::test]
async fn a_run_whose_record_was_written_over_is_told_from_its_journal_in_the_owners_room() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let failed = json!({ "repository": "web", "commit": "feedface",
    "detail": { "commit": "feedface", "stage": "check", "reason": "the gate failed", "rolled_back": false } });
  let units = StandIn {
    failed: [("bmo-deploy-5".to_owned(), failed)].into(),
    ..StandIn::default()
  };

  units
    .running
    .lock()
    .unwrap()
    .extend(["bmo-deploy-5".to_owned(), "bmo-deploy-6".to_owned()]);
  settings::set(db, STATE_KEY, "{}").await.unwrap();
  write(place.path(), &record("bmo-deploy-5", "feedface", Value::Null));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  // A second run of the repository writes over the record while the first still runs, which then fails.
  write(place.path(), &record("bmo-deploy-6", "feedface", Value::Null));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  units.running.lock().unwrap().remove("bmo-deploy-5");
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  assert!(told_as(&peers, "deploy-started").is_empty(), "no start is told");

  let told = told_as(&peers, "deploy-failed");

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(told[0]["room"], Value::Null, "carrying no item, it goes to the owner's private room");
  assert_eq!(told[0]["events"], json!(["deploy-failed"]));
  assert!(order(&told[0]).contains(&JOB_NOTICES.deploy_failed_no_items), "{}", order(&told[0]));

  let kept: State = serde_json::from_str(&settings::get(db, STATE_KEY).await.unwrap().unwrap()).unwrap();

  assert_eq!(kept.running.keys().collect::<Vec<_>>(), ["bmo-deploy-6"], "the second still runs");
}

#[tokio::test]
async fn a_run_that_went_live_is_told_to_the_rooms_of_the_items_it_carries() {
  use agency_jobs::watches::deploy_flush::why;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let units = StandIn::default();
  let deployed = |message: &str| {
    std::fs::write(
      place.path().join("deployed.json"),
      json!({ "commit": head, "message": message }).to_string(),
    )
    .unwrap();
  };

  settings::set(db, STATE_KEY, "{}").await.unwrap();
  peers.lock().unwrap().items.insert(71, waiting(71, "-700", &handed));
  peers.lock().unwrap().items.insert(72, waiting(72, "-800", &head));

  deployed("Batch deploy of web main: #71, #72");
  write(place.path(), &record("bmo-deploy-7", &head, json!({ "outcome": "live" })));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let own = told_as(&peers, "deploy-live:");

  assert_eq!(own.len(), 2, "a supervisor's own deployment is told live too: {own:#?}");

  deployed(&why(&[71, 72]));
  write(place.path(), &record("bmo-deploy-8", &head, json!({ "outcome": "live" })));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let told: Vec<Value> = told_as(&peers, "deploy-live:bmo-deploy-8");
  let rooms: Vec<Value> = told.iter().map(|told| told["room"].clone()).collect();

  assert_eq!(rooms, [json!(-800), json!(-700)], "one instruction a room: {told:#?}");
  assert_eq!(told[1]["events"], json!(["deploy-live:#71"]));
  assert_eq!(order(&told[1]), format!("web {} live: Job#71", &head[..12]));

  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
  assert_eq!(told_as(&peers, "deploy-live:").len(), 4, "a run is judged once");
}

#[tokio::test]
async fn a_run_gone_live_carries_what_each_item_s_own_orderer_keeps_about_it_and_a_start_tells_nothing() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let brain = Held::holding(&[(71, 11, "Tell the owner"), (72, 12, "Turn the flag on")]);
  let units = StandIn::default();

  for (id, commit, supervisor) in [(71, &handed, "keeper"), (72, &head, "warden")] {
    let mut carried = waiting(id, "-700", commit);

    carried["labels"] = json!({ "ordered-by": supervisor });
    peers.lock().unwrap().items.insert(id, carried);
  }

  settings::set(db, STATE_KEY, "{}").await.unwrap();
  units.running.lock().unwrap().insert("bmo-deploy-3".to_owned());
  write(place.path(), &record("bmo-deploy-3", &head, Value::Null));
  watched(db, &vars, &brain, &roots, &units).await.unwrap();

  assert!(peers.lock().unwrap().instructed().is_empty(), "a start tells nothing");
  assert!(brain.read().is_empty(), "a start reads nothing");

  // The flush's follow-on took both entries back from the items' records as the commit went live, before the
  // watch read the run's end.
  for id in [71, 72] {
    peers.lock().unwrap().items.get_mut(&id).unwrap()["closeRecord"] = json!([]);
  }

  units.running.lock().unwrap().clear();
  write(place.path(), &record("bmo-deploy-3", &head, json!({ "outcome": "live" })));
  watched(db, &vars, &brain, &roots, &units).await.unwrap();

  let live = told_as(&peers, "deploy-live:");
  assert_eq!(live.len(), 2, "each ordering supervisor is told of its own: {live:#?}");

  for (told, item, memory) in [
    (&live[0], 71, "memory 11: Tell the owner"),
    (&live[1], 72, "memory 12: Turn the flag on"),
  ] {
    let said = order(told);

    assert!(
      said.contains(&format!("live: Job#{item};")),
      "the item is named though its entry was taken back: {said}"
    );
    assert!(said.contains(memory), "{said}");
  }

  assert_eq!(brain.read(), [("keeper".to_owned(), 71), ("warden".to_owned(), 72)]);
}

#[tokio::test]
async fn a_run_gone_live_rides_where_every_item_it_carries_still_waits_in_another_repository() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (_, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let units = StandIn::default();
  let both = |scope: &str| {
    item(
      81,
      "leased",
      json!({
        "scope": scope,
        "closeRecord": [
          { "repository": "web", "phase": "waiting-batch", "commit": head },
          { "repository": "drive", "phase": "waiting-batch", "commit": "feed" },
        ],
      }),
    )
  };

  peers.lock().unwrap().items.insert(81, both("-700"));
  peers.lock().unwrap().items.insert(82, waiting(82, "-800", &head));
  settings::set(db, STATE_KEY, "{}").await.unwrap();
  units.running.lock().unwrap().insert("bmo-deploy-4".to_owned());
  write(place.path(), &record("bmo-deploy-4", &head, Value::Null));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  // Its web entry is taken back as the commit goes live, the drive one still waits.
  peers.lock().unwrap().items.get_mut(&81).unwrap()["closeRecord"] =
    json!([{ "repository": "drive", "phase": "waiting-batch", "commit": "feed" }]);
  peers.lock().unwrap().items.get_mut(&82).unwrap()["closeRecord"] = json!([]);
  units.running.lock().unwrap().clear();
  write(place.path(), &record("bmo-deploy-4", &head, json!({ "outcome": "live" })));
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  let live = told_as(&peers, "deploy-live:");
  let of =
    |room: i64| live.iter().find(|told| told["room"] == json!(room)).expect("the room is told").clone();

  assert_eq!(of(-700)["ridesForGood"], true, "a part live rides with the next round: {live:#?}");
  assert!(of(-800).get("ridesForGood").is_none(), "an item wholly live wakes: {live:#?}");
}

// "A run whose record names the live commit as `containedIn` laid nothing down ... told under the same event ... but
// never as having gone live"
#[tokio::test]
async fn a_run_that_laid_nothing_down_is_told_so_with_the_commit_live_and_the_way_back() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let mut unchanged =
    record("bmo-deploy-9", &handed, json!({ "outcome": "live", "why": "nothing was laid down" }));

  unchanged["containedIn"] = json!(head);
  settings::set(db, STATE_KEY, "{}").await.unwrap();
  peers.lock().unwrap().items.insert(71, waiting(71, "-700", &handed));
  write(place.path(), &unchanged);
  watched(db, &vars, &NoBrain, &roots, &StandIn::default()).await.unwrap();

  let told = told_as(&peers, "deploy-live:bmo-deploy-9");
  let said = order(&told[0]);

  assert_eq!(told.len(), 1, "{told:#?}");
  assert_eq!(
    told[0]["events"],
    json!(["deploy-live:#71"]),
    "the items it carries close as for a live one"
  );
  assert_eq!(
    said,
    format!("web {} laid nothing down, {} live already holds it: Job#71", &handed[..12], &head[..12])
  );
  assert!(told[0]["summary"].as_str().unwrap().contains("unchanged"), "{}", told[0]["summary"]);
}

#[tokio::test]
async fn a_running_deployment_past_its_time_is_warned_of_to_each_orderer_and_its_failure_still_told() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let place = tempfile::tempdir().unwrap();
  let (handed, head) = checkout(place.path());
  let roots = [Root {
    path: place.path().to_path_buf(),
    checkout: place.path().to_path_buf(),
    repository: "web".to_owned(),
  }];
  let units = StandIn::default();
  let now = agency_server::now_ms();
  let mut running = record("bmo-deploy-9", &head, Value::Null);

  // Begun 40 minutes ago, its check under way for 20 of them.
  running["stages"] = json!([
    { "stage": "backup", "at": now - 40 * 60_000 },
    { "stage": "check", "at": now - 20 * 60_000 },
  ]);
  running["running"] = json!({ "name": "suite", "at": now - 20 * 60_000 });
  units.running.lock().unwrap().insert("bmo-deploy-9".to_owned());
  peers.lock().unwrap().items.insert(71, waiting(71, "-700", &handed));
  peers.lock().unwrap().items.insert(72, waiting(72, "-800", &head));
  settings::set(db, STATE_KEY, "{}").await.unwrap();
  settings::set(db, "overrun_watch", "true").await.unwrap();
  write(place.path(), &running);

  for _ in 0..2 {
    watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();
    overruns::pass(db, &vars, &Unread, now).await.unwrap();
  }

  let told = told_as(&peers, "job-overrun:");

  assert_eq!(told.len(), 2, "one warning a room: {told:#?}");
  assert_eq!(
    told.iter().map(|told| told["room"].as_i64().unwrap()).collect::<BTreeSet<_>>(),
    [-700, -800].into()
  );

  let said = order(&told[0]);

  assert!(said.starts_with("WARNING overrun 1: deployment bmo-deploy-9 of web"), "{said}");
  assert!(said.contains("test 20m of 15m, deploy 40m of 30m"), "{said}");
  assert!(said.contains("Running now: suite (ran 20m, waited 0m)"), "{said}");

  running["ending"] = json!({ "outcome": "failed", "why": "the gate failed" });
  write(place.path(), &running);
  units.running.lock().unwrap().clear();
  watched(db, &vars, &NoBrain, &roots, &units).await.unwrap();

  assert_eq!(told_as(&peers, "deploy-failed:").len(), 2, "the failure is told as before");
}

/// A testbed that answers nothing.
struct Unread;

impl Line for Unread {
  async fn status(&self, _: &Path) -> Option<Value> {
    None
  }
}
