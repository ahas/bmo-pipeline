//! Every deployment's end, live or not, told to the orderers of the items it carries (docs/agent-control.md, 「A
//! deployment's end is told」 and 「The deploy queue is flushed every hour」). Every repository's progress record is
//! read every few seconds; a run seen running is remembered by its unit with the items it carried then, and every
//! run is judged once: from its record, or, where a later run of the same repository wrote over that record, from
//! its unit's journal.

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
  /// The numbers of the items each unit seen running carried then: the flush's follow-on takes the entry of a
  /// commit that stands live back from an item's record before the run's end is read, and the item is then found
  /// by its number.
  #[serde(default)]
  pub carried: BTreeMap<String, Vec<i64>>,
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

/// Whom one notice of several items is for: the room, and the supervisor that ordered them.
pub(crate) type Heard = (Option<i64>, Option<String>);

/// `items` grouped by the room and the ordering supervisor of each one's orderer, the job service's item read from
/// each by `of`; one whose orderer is not read keeps the supervisor it names and no room.
pub(crate) async fn by_orderer<T>(
  service: &JobService,
  items: Vec<T>,
  of: impl Fn(&T) -> &Value,
) -> BTreeMap<Heard, Vec<T>> {
  let mut heard: BTreeMap<Heard, Vec<T>> = BTreeMap::new();

  for item in items {
    let to = match service.orderer_of(of(&item)).await {
      Ok(orderer) => (orderer.room, orderer.ordered_by),
      Err(why) => {
        eprintln!("deploy watch: an item's orderer was not read: {why}");

        (None, ordered_by_of(of(&item)))
      }
    };

    heard.entry(to).or_default().push(item);
  }

  heard
}

/// The items a run of `repository` at `commit` carries, by each one's orderer; none where the job service is not
/// named or does not answer.
async fn carried_by_orderer(
  service: Option<&JobService>,
  repository: &str,
  checkout: &Path,
  commit: &str,
  unit: &str,
) -> BTreeMap<Heard, Vec<Value>> {
  let Some(service) = service else { return BTreeMap::new() };
  let items = carried(service, repository, checkout, commit).await.unwrap_or_else(|why| {
    eprintln!("deploy watch: the items {unit} carries were not read: {why}");

    vec![]
  });

  by_orderer(service, items, |item| item).await
}

/// The items a run that went live carried: those whose entry for the commit still waits, and those remembered
/// from the run's start that are not among them, whose entries the flush's follow-on took back as the commit went
/// live. An item that is done is left out, as it is of a run's start.
async fn carried_live(
  service: &JobService,
  repository: &str,
  checkout: &Path,
  commit: &str,
  remembered: &[i64],
) -> Result<Vec<Value>, String> {
  let mut items = carried(service, repository, checkout, commit).await?;

  for id in remembered {
    if items.iter().any(|item| item["id"].as_i64() == Some(*id)) {
      continue;
    }

    if let Some(item) = service.item(*id).await?.filter(|item| item["state"] != "done") {
      items.push(item);
    }
  }

  Ok(items)
}

/// Whether the item's record still leaves a commit of another repository than `repository` waiting for its
/// deployment; an entry naming no repository is of the one repository of a change that named none.
fn waits_elsewhere(item: &Value, repository: &str) -> bool {
  closes::of(item).iter().any(|close| {
    close.waiting().is_some()
      && close.repository.as_deref().is_some_and(|held| !closes::same_name(held, repository))
  })
}

/// `notice` keyed by whom it is for as well where `several` are told.
pub(crate) fn keyed_by_orderer(notice: Notice, several: bool, (room, supervisor): &Heard) -> Notice {
  if !several {
    return notice;
  }

  let room = room.map_or_else(|| "owner".to_owned(), |room| room.to_string());
  let named = supervisor.as_deref().map(|name| format!("@{name}")).unwrap_or_default();
  let key = format!("{}@{room}{named}", notice.key);

  notice.keyed(key)
}

/// One instruction owed to each orderer, each built by `body` for its items, keyed by whom it is for where there
/// are several. Where a `brain` is given, each carries what every item's own orderer keeps about it.
async fn owe_by_orderer(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  heard: BTreeMap<Heard, Vec<Value>>,
  brain: Option<&dyn Brain>,
  rides: impl Fn(&[Value]) -> bool,
  body: impl Fn(&[Value], &Orderer) -> Value,
) -> Result<(), String> {
  let several = heard.len() > 1;

  for (to, items) in heard {
    let orderer = Orderer {
      room: to.0,
      requester: None,
      ordered_by: to.1.clone(),
      scope_room: false,
    };
    let mut body = body(&items, &orderer);

    if let Some(brain) = brain {
      for item in &items {
        let supervisor = ordered_by_of(item);
        let id: Vec<i64> = item["id"].as_i64().into_iter().collect();

        body = after_work::attached(brain, supervisor.as_deref(), &id, body).await.0;
      }
    }

    let notice = Notice::instruction(body, Keep::Once);
    let notice = if rides(&items) { notice.riding() } else { notice };
    let notice = keyed_by_orderer(notice, several, &to);

    outbox::owe(db, vars, notice).await?;
  }

  Ok(())
}

/// A failed run owed to the orderers of the items it carries, one instruction an orderer, the owner's private room
/// where it carries none or the job service does not answer.
async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  root: &Root,
  failure: &Failure,
) -> Result<(), String> {
  let service = JobService::of(vars);
  let mut heard = carried_by_orderer(
    service.as_ref(),
    &failure.repository,
    &root.checkout,
    &failure.commit,
    &failure.unit,
  )
  .await;

  if heard.is_empty() {
    heard.insert((None, None), vec![]);
  }

  owe_by_orderer(
    db,
    vars,
    heard,
    None,
    |_| false,
    |items, orderer| job_notices::deploy_failed(failure, items, orderer),
  )
  .await?;

  println!(
    "deploy watch: {} of {} ended {} without going live, owed",
    failure.unit, failure.repository, failure.outcome
  );

  Ok(())
}

/// A run's end live owed to the orderers of the items it carries, one instruction an orderer, the owner's private room
/// where it carries none or the job service does not answer. The repository is told as the root's declaration
/// names it, whatever name the record wrote. A run ended live whose record names the live commit as
/// `containedIn` is told as having laid nothing down. A run whose record names no commit tells nothing. An orderer
/// is woken where one of its items has no commit left waiting in another repository, or where the items could not
/// be read; else the line rides with the next round.
async fn tell_live(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  root: &Root,
  record: &Value,
  unit: &str,
  remembered: &[i64],
) -> Result<(), String> {
  let commit = text(&record["commit"]).unwrap_or_default();

  if commit.is_empty() {
    return Ok(());
  }

  let repository = root.repository.clone();
  let service = JobService::of(vars);
  let mut read = true;
  let mut heard = match service.as_ref() {
    None => BTreeMap::new(),
    Some(service) => match carried_live(service, &repository, &root.checkout, &commit, remembered).await {
      Ok(items) => by_orderer(service, items, |item| item).await,
      Err(why) => {
        eprintln!("deploy watch: the items {unit} carried were not read: {why}");
        read = false;

        BTreeMap::new()
      }
    },
  };

  if heard.is_empty() {
    heard.insert((None, None), vec![]);
  }

  let contained_in = text(&record["containedIn"]);
  let moved = match contained_in.as_deref() {
    Some(live) => Moved::Unchanged(live),
    None => Moved::Live,
  };
  let rides = |items: &[Value]| read && items.iter().all(|item| waits_elsewhere(item, &repository));

  owe_by_orderer(db, vars, heard, Some(brain), rides, |items, orderer| {
    job_notices::deploy_moved(&repository, &commit, unit, moved, items, orderer)
  })
  .await?;
  println!(
    "deploy watch: {unit} of {repository} {}, owed",
    match moved {
      Moved::Live => "went live",
      Moved::Unchanged(_) => "laid nothing down",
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
      state.carried.remove(&unit);
      continue;
    }

    let gone = record["ending"].is_object() || units.active(&unit).await == Some(false);
    let judgement = judged(&record, &root.repository, gone);

    if judgement == Judgement::Running {
      // A run first seen running is remembered with the items it carries, which the flush's follow-on may take
      // back before its end is read.
      if !state.carried.contains_key(&unit)
        && let Some(service) = JobService::of(vars)
        && let Some(commit) = text(&record["commit"])
      {
        match carried(&service, &root.repository, &root.checkout, &commit).await {
          Ok(items) => {
            state
              .carried
              .insert(unit.clone(), items.iter().filter_map(|item| item["id"].as_i64()).collect());
          }
          Err(why) => eprintln!("deploy watch: the items {unit} carries were not read: {why}"),
        }
      }

      state.running.insert(unit, key);
      continue;
    }

    let told = match (telling, judgement) {
      (true, Judgement::Failed(failure)) => tell(db, vars, root, &failure).await,
      (true, Judgement::Live) => {
        let remembered = state.carried.get(&unit).cloned().unwrap_or_default();

        tell_live(db, vars, brain, root, &record, &unit, &remembered).await
      }
      _ => Ok(()),
    };

    if let Err(why) = told {
      eprintln!("deploy watch: {unit} was not owed, so it is read again: {why}");
      continue;
    }

    state.running.remove(&unit);
    state.carried.remove(&unit);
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
    state.carried.remove(&unit);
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
