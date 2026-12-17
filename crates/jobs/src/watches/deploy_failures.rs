//! Every deployment's start, and its end, live or not, told to the orderers of the items it carries (docs/agent-control.md, 「A deployment's start and its end are told」 and 「The
//! deploy queue is flushed every hour」). Every repository's progress record is read every few seconds; a run seen
//! running is remembered by its unit, and every run is judged once: from its record, or, where a later run of the
//! same repository wrote over that record, from its unit's journal.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::after_work;
use crate::job_notices;
use crate::job_notices::Moved;
use crate::watches::closes;
use agency_server::deployed::declared_name;
use agency_server::deployed::deploy_root;
use agency_server::deployed::held_by;
use agency_server::deployed::read_json;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::peers::brain::Brain;
use agency_server::queue::orderer::{JobService, Orderer, ordered_by_of};
use agency_server::queue::settings;

/// The settings row what the watch has read stands in.
pub const STATE_KEY: &str = "deploy_watch";

/// The progress record under a deploy root (the testbed's docs/deploy.md, 「The places」).
const PROGRESS: &str = "deploy-progress.json";
/// The outcome of a run that put its commit live.
const LIVE: &str = "live";
/// The testbed's event a run that did not go live sends, rolled back or not.
pub const FAILED_EVENT: &str = "deploy-failed";

/// One deploy root watched: where it stands, the checkout of its repository git is asked in, and the repository's
/// name where its record names none, as the testbed declaration in that checkout gives it, else as its row does.
#[derive(Clone, Debug)]
pub struct Root {
  pub path: PathBuf,
  pub checkout: PathBuf,
  pub repository: String,
}

/// What the watch keeps between passes: the unit last judged for each deploy root, and each unit seen running and
/// not yet judged, with its deploy root.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
  #[serde(default)]
  pub judged: BTreeMap<String, String>,
  #[serde(default)]
  pub running: BTreeMap<String, String>,
}

/// A deployment that ended without going live, as its notice tells it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
  pub repository: String,
  pub commit: String,
  pub unit: String,
  pub outcome: String,
  pub stage: Option<String>,
  pub reason: Option<String>,
}

/// What a progress record says of its run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Judgement {
  /// It runs still, or whether its unit ended cannot be told.
  Running,
  /// It went live.
  Live,
  /// It was refused, so it broke nothing.
  Refused,
  /// It ended without going live.
  Failed(Failure),
}

/// How a run's unit is read beside its record: whether it still runs and the payload of the `deploy-failed` event
/// its journal holds.
pub trait Units: Sync {
  /// Whether the unit still runs; none where it cannot be told.
  fn active(&self, unit: &str) -> impl Future<Output = Option<bool>> + Send;
  /// The payload of the `deploy-failed` event line its journal holds; none where it holds none.
  fn failed_event(&self, unit: &str) -> impl Future<Output = Option<Value>> + Send;
}

/// The units as this machine's user manager and journal answer them.
pub struct Journal;

async fn printed(program: &str, args: &[&str]) -> Option<(bool, String)> {
  let output = tokio::process::Command::new(program)
    .args(args)
    .stdin(std::process::Stdio::null())
    .stderr(std::process::Stdio::null())
    .output()
    .await
    .ok()?;

  Some((output.status.success(), String::from_utf8_lossy(&output.stdout).into_owned()))
}

impl Units for Journal {
  async fn active(&self, unit: &str) -> Option<bool> {
    let (_, said) = printed("systemctl", &["--user", "is-active", unit]).await?;

    match said.trim() {
      "active" | "activating" | "deactivating" | "reloading" | "refreshing" => Some(true),
      "inactive" | "failed" => Some(false),
      _ => None,
    }
  }

  async fn failed_event(&self, unit: &str) -> Option<Value> {
    let grep = format!("^event: {FAILED_EVENT} ");
    let (_, said) =
      printed("journalctl", &["--user", &own_lines(unit), "-o", "cat", "--no-pager", "--grep", &grep])
        .await?;

    said
      .lines()
      .rev()
      .find_map(|line| event_line(line).filter(|(name, _)| name == FAILED_EVENT))
      .map(|(_, payload)| payload)
  }
}

/// The journal's match for the lines the unit's own processes wrote, leaving out the user manager's lines about
/// the unit.
fn own_lines(unit: &str) -> String {
  let unit = unit.strip_suffix(".service").unwrap_or(unit);

  format!("_SYSTEMD_USER_UNIT={unit}.service")
}

/// The event a line of the testbed's standard error carries where no hook took it: `event: <name> <payload>`, the
/// payload one JSON object (the testbed's docs/boundary.md, 「Events」).
pub fn event_line(line: &str) -> Option<(String, Value)> {
  let (name, payload) = line.trim().strip_prefix("event: ")?.split_once(' ')?;

  Some((name.to_owned(), serde_json::from_str(payload).ok()?))
}

fn text(value: &Value) -> Option<String> {
  value.as_str().map(str::trim).filter(|text| !text.is_empty()).map(str::to_owned)
}

/// What a progress record says of its run, `gone` whether its unit has ended where no outcome is written yet: a run
/// refused broke nothing, whatever its outcome; one that ended `live` went live; one that ended `failed`,
/// `rolled-back` or `stopped` failed, in the last stage it entered; and one whose unit ended with no outcome
/// written was cut off. A failure names the repository as `repository` gives it — the root's declared name —
/// whatever name the record itself wrote.
pub fn judged(record: &Value, repository: &str, gone: bool) -> Judgement {
  let ending = &record["ending"];
  let failure = |outcome: String, reason: Option<String>| Failure {
    repository: repository.to_owned(),
    commit: text(&record["commit"]).unwrap_or_default(),
    unit: text(&record["unit"]).unwrap_or_default(),
    outcome,
    stage: record["stages"]
      .as_array()
      .and_then(|stages| stages.last())
      .and_then(|last| text(&last["stage"])),
    reason,
  };

  if !ending.is_object() {
    return match gone {
      true => Judgement::Failed(failure(JOB_NOTICES.deploy_cut_off.clone(), None)),
      false => Judgement::Running,
    };
  }

  let outcome = text(&ending["outcome"]).unwrap_or_default();

  if record["refused"] == true {
    return Judgement::Refused;
  }

  if outcome == LIVE {
    return Judgement::Live;
  }

  Judgement::Failed(failure(outcome, text(&ending["why"])))
}

/// The failure a `deploy-failed` event's payload tells, for a run whose record was written over. It names the
/// repository as `repository` gives it — the root's declared name — whatever name the payload wrote.
pub fn from_event(payload: &Value, unit: &str, repository: &str) -> Failure {
  let detail = &payload["detail"];

  Failure {
    repository: repository.to_owned(),
    commit: text(&detail["commit"]).or_else(|| text(&payload["commit"])).unwrap_or_default(),
    unit: unit.to_owned(),
    outcome: if detail["rolled_back"] == true { "rolled-back" } else { "failed" }.to_owned(),
    stage: text(&detail["stage"]),
    reason: text(&detail["reason"]),
  }
}

/// The items under a close waiting for `repository`'s batch deployment whose commit waiting in it `commit` is or
/// holds, as git answers in `checkout`.
async fn carried(
  service: &JobService,
  repository: &str,
  checkout: &Path,
  commit: &str,
) -> Result<Vec<Value>, String> {
  let mut carried = vec![];

  for item in closes::waiting_items(service).await? {
    let closes = closes::of(&item);
    let Some(handed) = closes::waiting_in(&closes, repository).filter(|_| item["state"] != "done") else {
      continue;
    };

    if held_by(checkout, handed, commit).await == Some(true) {
      carried.push(item);
    }
  }

  Ok(carried)
}

/// The items a run of `repository` at `commit` carries, by the room of each one's orderer; none where the job
/// service is not named or does not answer.
async fn carried_by_room(
  service: Option<&JobService>,
  repository: &str,
  checkout: &Path,
  commit: &str,
  unit: &str,
) -> BTreeMap<Option<i64>, Vec<Value>> {
  let mut rooms: BTreeMap<Option<i64>, Vec<Value>> = BTreeMap::new();
  let Some(service) = service else { return rooms };
  let items = carried(service, repository, checkout, commit).await.unwrap_or_else(|why| {
    eprintln!("deploy watch: the items {unit} carries were not read: {why}");

    vec![]
  });

  for item in items {
    let room = service.orderer_of(&item).await.map(|orderer| orderer.room).unwrap_or_default();

    rooms.entry(room).or_default().push(item);
  }

  rooms
}

/// `notice` keyed by its room as well where `several` rooms are told.
pub(crate) fn keyed_by_room(notice: Notice, several: bool, room: Option<i64>) -> Notice {
  if !several {
    return notice;
  }

  let key = format!("{}@{}", notice.key, room.map_or_else(|| "owner".to_owned(), |room| room.to_string()));

  notice.keyed(key)
}

/// One instruction a room owed, each built by `body` for its room's items, keyed by its room where there are
/// several. Where a `brain` is given, each carries what every item's own orderer keeps about it.
async fn owe_by_room(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  rooms: BTreeMap<Option<i64>, Vec<Value>>,
  brain: Option<&dyn Brain>,
  body: impl Fn(&[Value], &Orderer) -> Value,
) -> Result<(), String> {
  let several = rooms.len() > 1;

  for (room, items) in rooms {
    // One room told of a run that carries several orderers' items names no supervisor to speak it.
    let orderer = Orderer {
      room,
      requester: None,
      ordered_by: None,
    };
    let mut body = body(&items, &orderer);

    if let Some(brain) = brain {
      for item in &items {
        let supervisor = ordered_by_of(item);
        let id: Vec<i64> = item["id"].as_i64().into_iter().collect();

        body = after_work::attached(brain, supervisor.as_deref(), &id, body).await.0;
      }
    }

    let notice = keyed_by_room(Notice::instruction(body, Keep::Once), several, room);

    outbox::owe(db, vars, notice).await?;
  }

  Ok(())
}

/// A failed run owed to the orderers of the items it carries, one instruction a room, the owner's private room
/// where it carries none or the job service does not answer.
async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  root: &Root,
  failure: &Failure,
) -> Result<(), String> {
  let service = JobService::of(vars);
  let mut rooms =
    carried_by_room(service.as_ref(), &failure.repository, &root.checkout, &failure.commit, &failure.unit)
      .await;

  if rooms.is_empty() {
    rooms.insert(None, vec![]);
  }

  owe_by_room(db, vars, rooms, None, |items, orderer| {
    job_notices::deploy_failed(failure, items, orderer)
  })
  .await?;

  println!(
    "deploy watch: {} of {} ended {} without going live, owed",
    failure.unit, failure.repository, failure.outcome
  );

  Ok(())
}

/// A run's start or its end live owed to the orderers of the items it carries, one instruction a room, the owner's
/// private room where it carries none or the job service does not answer; `live` says which. The repository is told
/// as the root's declaration names it, whatever name the record wrote. A run ended live whose
/// record names the live commit as `containedIn` is told as having laid nothing down. A run whose record names no
/// commit tells nothing.
async fn tell_moved(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  root: &Root,
  record: &Value,
  unit: &str,
  live: bool,
) -> Result<(), String> {
  let commit = text(&record["commit"]).unwrap_or_default();

  if commit.is_empty() {
    return Ok(());
  }

  let repository = root.repository.clone();
  let service = JobService::of(vars);
  let mut rooms = carried_by_room(service.as_ref(), &repository, &root.checkout, &commit, unit).await;

  if rooms.is_empty() {
    rooms.insert(None, vec![]);
  }

  let contained_in = text(&record["containedIn"]);
  let moved = match (live, contained_in.as_deref()) {
    (true, Some(live)) => Moved::Unchanged(live),
    (true, None) => Moved::Live,
    (false, _) => Moved::Started,
  };

  let after_work = (!matches!(moved, Moved::Started)).then_some(brain);

  owe_by_room(db, vars, rooms, after_work, |items, orderer| {
    job_notices::deploy_moved(&repository, &commit, unit, moved, items, orderer)
  })
  .await?;
  println!(
    "deploy watch: {unit} of {repository} {}, owed",
    match moved {
      Moved::Live => "went live",
      Moved::Unchanged(_) => "laid nothing down",
      Moved::Started => "started",
    }
  );

  Ok(())
}

/// One pass over `roots`, each run judged once, every failed one told and every one of the flush's that went live
/// told. The first pass, with no state kept, tells nothing of what has already ended. A notice the store would not
/// take leaves its run unjudged for the next pass.
pub async fn watched(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  roots: &[Root],
  units: &impl Units,
) -> Result<(), String> {
  let kept = settings::get(db, STATE_KEY).await.map_err(|why| why.detail)?;
  let telling = kept.is_some();
  let mut state: State = kept.and_then(|kept| serde_json::from_str(&kept).ok()).unwrap_or_default();

  for root in roots {
    let key = root.path.to_string_lossy().into_owned();
    let Some(record) = read_json(&root.path.join(PROGRESS)) else { continue };
    let Some(unit) = text(&record["unit"]) else { continue };

    if state.judged.get(&key) == Some(&unit) {
      state.running.remove(&unit);
      continue;
    }

    let gone = record["ending"].is_object() || units.active(&unit).await == Some(false);
    let judgement = judged(&record, &root.repository, gone);

    if judgement == Judgement::Running {
      // A run first seen running is told as started once; one the first pass finds is only remembered.
      if telling
        && !state.running.contains_key(&unit)
        && let Err(why) = tell_moved(db, vars, brain, root, &record, &unit, false).await
      {
        eprintln!("deploy watch: the start of {unit} was not owed, so it is read again: {why}");
        continue;
      }

      state.running.insert(unit, key);
      continue;
    }

    let told = match (telling, judgement) {
      (true, Judgement::Failed(failure)) => tell(db, vars, root, &failure).await,
      (true, Judgement::Live) => tell_moved(db, vars, brain, root, &record, &unit, true).await,
      _ => Ok(()),
    };

    if let Err(why) = told {
      eprintln!("deploy watch: {unit} was not owed, so it is read again: {why}");
      continue;
    }

    state.running.remove(&unit);
    state.judged.insert(key, unit);
  }

  // A run remembered while it ran whose record now names another: judged by its journal once its unit has ended.
  for (unit, key) in state.running.clone() {
    if units.active(&unit).await != Some(false) {
      continue;
    }

    let root = roots.iter().find(|root| root.path.to_string_lossy() == key.as_str());

    if let (Some(root), Some(payload)) = (root, units.failed_event(&unit).await) {
      let failure = from_event(&payload, &unit, &root.repository);

      if let Err(why) = tell(db, vars, root, &failure).await {
        eprintln!("deploy watch: {unit} was not owed, so it is read again: {why}");
        continue;
      }
    }

    state.running.remove(&unit);
  }

  let written = serde_json::to_string(&state).map_err(|why| why.to_string())?;

  settings::set(db, STATE_KEY, &written).await.map_err(|why| why.detail)
}

/// The deploy roots of the repositories agency holds on this machine, each once, as the testbed declaration in the
/// repository's checkout names it.
async fn roots(db: &DatabaseConnection, home: &Path) -> Result<Vec<Root>, String> {
  let mut roots: BTreeMap<PathBuf, Root> = BTreeMap::new();

  for repository in agency_server::repositories::every(db).await.map_err(|why| why.detail)? {
    if repository.node.is_some() {
      continue;
    }

    let checkout = PathBuf::from(&repository.path);

    if let Some(path) = deploy_root(&checkout, home) {
      let name = declared_name(&checkout).unwrap_or(repository.name);

      roots.entry(path.clone()).or_insert(Root {
        path,
        checkout,
        repository: name,
      });
    }
  }

  Ok(roots.into_values().collect())
}

/// One pass of the deployment watch over this machine's deploy roots; a test's ground reads nothing.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  home: &Path,
) {
  if agency_server::peers::named::test_ground(vars) {
    return;
  }

  let roots = match roots(db, home).await {
    Ok(roots) => roots,
    Err(why) => return eprintln!("deploy watch: the repositories were not read: {why}"),
  };

  if let Err(why) = watched(db, vars, brain, &roots, &Journal).await {
    eprintln!("deploy watch: the pass did not end: {why}");
  }
}
