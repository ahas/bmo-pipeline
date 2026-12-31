//! Where items stand on their whole road, answered as one code each (docs/api.md, 「item states」): the one
//! reading a screen takes an item's word from, so the list, an item's page and a job's page cannot say different
//! things about it. Every part of the reading is one agency makes elsewhere for its own work — the item as the job
//! service holds it, with its record of closes and the hold on it; the job of it under way, with where its review
//! stands and what that review waits on; and the deployment record of a repository whose run carries a
//! waiting commit — gathered here and judged in one place.
//!
//! The judgement is ordered: where an item's own change stands comes before what a job of it is doing, because a
//! close's commit is merged while the review that follows it is still going (`docs/job-review.md`, 「The close's
//! send」). Nothing here is a sentence of a person's language: the code is kebab-case and the facts are commits,
//! repositories, stages and moments; the words a person reads are the consumer's.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use futures_util::future::join_all;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::agency::{self, RunWaits};
use crate::job_end;
use crate::job_waits;
use crate::merge_waits;
use crate::queue::stage_waits::{self, StageWait};
use crate::queue::take;
use crate::queue::take::Named;
use crate::same_files::SharedFile;
use crate::watches::closes;
use crate::watches::closes::Close;
use crate::watches::deploy_failures::{Judgement, judged};
use crate::watches::goal_waits;
use agency_server::deployed::deploy_root;
use agency_server::deployed::held_by;
use agency_server::deployed::local_checkouts;
use agency_server::deployed::read_json;
use agency_server::places::Ground;
use agency_server::queue::merge_order;
use agency_server::queue::orderer::JobService;
use bmo_agency_client::GoalWait;

/// The item was not read: the job service did not answer for it, so nothing of it is known.
pub const UNREAD: &str = "unread";
/// Ended as dropped: finished, but never done.
pub const DROPPED: &str = "dropped";
/// Carried by the item it names, which holds its work.
pub const MERGED: &str = "merged";
/// Ended as done in the job service while its job still goes, its report on its way out.
pub const REPORTING: &str = "reporting";
/// Ended as done, no job of it going.
pub const DONE: &str = "done";
/// Held, and the job of it has yet to end.
pub const STOPPING: &str = "stopping";
/// Set aside, nothing of it going.
pub const HELD: &str = "held";
/// A draft, waiting on whoever approves it.
pub const AWAITING_APPROVAL: &str = "awaiting-approval";
/// Its close is under way: the examination passed and permitted the commit, or the close stands in its checks.
pub const CLOSING: &str = "closing";
/// Its commit stands on its repository's main and waits for that repository's batch deployment.
pub const AWAITING_DEPLOY: &str = "awaiting-deploy";
/// A deployment run carrying that commit is under way.
pub const DEPLOYING: &str = "deploying";
/// Its job has launched nothing yet and waits for its agent's seat.
pub const WAITING_SEAT: &str = "waiting-seat";
/// Its job waits for a road whose provider answers.
pub const WAITING_MODEL: &str = "waiting-model";
/// Its job is being launched.
pub const STARTING: &str = "starting";
/// Its report stands under its orderer's examination.
pub const REVIEWING: &str = "reviewing";
/// Its job's send goes on.
pub const WORKING: &str = "working";
/// In the queue with no job of it under way.
pub const WAITING: &str = "waiting";

/// The progress record under a deploy root, naming the run it stands for (the testbed's docs/deploy.md,
/// 「The places」).
const PROGRESS: &str = "deploy-progress.json";

/// How many items one call of the job service answers: the most its `limit` allows, so a group asked of it comes
/// back whole.
const PAGE: usize = 500;

/// The job of an item under way, as agency's own row holds it.
#[derive(Clone, Debug)]
pub struct Job {
  pub id: i64,
  /// `starting`, `running` or `reviewing`.
  pub state: String,
  /// How many stages the plan the job runs holds; 0 where it runs no plan of stages.
  pub stages: i64,
  /// The stage it stands in, counted from 1; none while its final report is taken or it runs no plan.
  pub stage: Option<i64>,
  /// What a review under way waits on: `close` or `live`; none at any other moment of the review.
  pub waits: Option<String>,
  /// Whether the job is held back before a send goes out, for its agent's seat, a road, its card, its supply,
  /// the checkout it is lent or its item's work order.
  pub held: bool,
  /// What that hold names, where the row names a kind: the wait's kind, the one thing it names, and from when.
  pub kind: Option<job_waits::Held>,
  /// The oldest of the job's stage waits, read where it is held for a seat.
  pub stage_wait: Option<StageWait>,
  /// What the job's merge is held for, where its item's `merge-after` label holds it.
  pub merge_said: Option<String>,
  /// The run its send goes out under, and the agent whose place runs its background work.
  pub run: Option<String>,
  pub agent: Option<String>,
  /// The queue whose seats the job's stages take.
  pub place: Option<String>,
  /// Whether the job gave its checkout up while the owner's question waits, and that question.
  pub parked: bool,
  pub question: Option<i64>,
  /// The check the job's report stands before its orderer for, the send its review has asked for that is going
  /// out, the supervisor that ordered the item, and the moment the present review wait began.
  pub check: Option<String>,
  pub step: Option<String>,
  pub orderer: Option<String>,
  pub review_since: Option<i64>,
}

impl Job {
  /// The same job as the reading of what a job waits on wants it.
  fn waiting(&self, run_waits: &RunWaits) -> job_waits::Job {
    job_waits::Job {
      run_wait: self.run.as_deref().and_then(|run| run_waits.run(run)).cloned(),
      state: self.state.clone(),
      agent: self.agent.clone(),
      place: self.place.clone(),
      held: self.kind.clone(),
      stage: self.stage_wait.clone(),
      merge_said: self.merge_said.clone(),
      parked: self.parked,
      question: self.question,
      check: self.check.clone(),
      owes: self.waits.clone(),
      step: self.step.clone(),
      orderer: self.orderer.clone(),
      review_since: self.review_since,
    }
  }

  /// Where the wait on its hold leaves its place: a seat, the checkout it works in or the machine's room for one is
  /// `waiting-seat`, its engine or the supply it runs on is `waiting-model`, and a work order its own launch is still
  /// reading is its start. Once its send is out a work order is a wait no place names, so the place stays its job's own work and
  /// `jobWaiting` says what it stands on. A hold naming no kind, and a kind that tells no place of its own, leave
  /// the reading of the job's own state to say it.
  fn held_place(&self) -> Option<&'static str> {
    let named = self.kind.as_ref()?.kind.as_str();

    match named {
      agency_server::job_hold::SEAT | agency_server::job_hold::CHECKOUT | agency_server::job_hold::ROOM => {
        Some(WAITING_SEAT)
      }
      agency_server::job_hold::ROAD | agency_server::job_hold::SUPPLY | agency_server::job_hold::CARD => {
        Some(WAITING_MODEL)
      }
      _ => None,
    }
  }
}

/// What one read of a page holds in common: the checkouts its deployments are looked up in, where an item a wait
/// names is read (every one the page names came in one call, or none did), and the moment the read was made.
struct Page<'a> {
  marks: &'a crate::job_checks::Marks,
  checkouts: &'a BTreeMap<String, PathBuf>,
  named: Named<'a>,
  run_waits: &'a RunWaits,
  /// The wait of the stage a seat-waiting job of an item stands in, where it carries a reason: the oldest of
  /// them where the job's branches wait on their own.
  stage_waits: &'a BTreeMap<i64, StageWait>,
  launches: &'a BTreeMap<i64, Vec<SharedFile>>,
  /// Why the queue's last pass found an item held from starting, which nothing kept on it says.
  held_codes: &'a BTreeMap<i64, &'static str>,
  at: i64,
}

/// What one read holds of one item before it is judged.
#[derive(Clone, Debug)]
pub struct Standing {
  /// The item as the job service answered it; none where it did not answer, which is `unread`.
  pub item: Option<Value>,
  /// The job of the item under way, the newest where more than one stands.
  pub job: Option<Job>,
  /// Whether agency's own store answered the jobs at all. Where it did not, no job of any item is known, and a
  /// place that depends on one says `unread` rather than the `waiting` an absent job would answer.
  pub jobs_read: bool,
  /// The goal holding one of the item's waiting commits back, where one does.
  pub goal_wait: Option<GoalWait>,
  /// The repository whose deployment run carries one of the item's waiting commits, where one is under way.
  pub deploying: Option<String>,
  /// Whether a run that carried one of the item's waiting commits ended without going live.
  pub deploy_failed: bool,
  /// What the item waits on, read of its waiting labels and of the things they name: null where it
  /// waits on nothing.
  pub wait: Value,
  /// The reason an item in the queue with no job of it under way waits: the words its `wait-reason` label keeps
  /// as they stand, else the reason derived of its last ended job. Null where neither holds one.
  pub wait_reason: Option<String>,
  /// What the job of it under way waits on, where it waits on anything: its kind and its facts.
  pub waiting: Option<job_waits::Waiting>,
  /// Since when the job of it under way has made no progress, and the check it keeps failing over checkouts that
  /// did not change, where either mark stands.
  pub stalled: Option<i64>,
  pub looping: Option<crate::job_checks::Looping>,
}

/// A standing holding nothing of an item, the jobs read as the store answers them. A read that could not reach the
/// store at all says so on every standing it judges.
impl Default for Standing {
  fn default() -> Self {
    Self {
      item: None,
      job: None,
      jobs_read: true,
      goal_wait: None,
      deploying: None,
      deploy_failed: false,
      wait: Value::Null,
      wait_reason: None,
      waiting: None,
      stalled: None,
      looping: None,
    }
  }
}

/// One row of the answer: the item and its code, with every fact beside it standing null until the judgement
/// needs one, so a consumer reads the same keys of every row.
fn row(item: i64, state: &str) -> Value {
  json!({
    "item": item,
    "state": state,
    "job": Value::Null,
    "stage": Value::Null,
    "stages": Value::Null,
    "liveStage": Value::Null,
    "reviewWaits": Value::Null,
    "repository": Value::Null,
    "commit": Value::Null,
    "waitingCommits": [],
    "goalWait": Value::Null,
    "wait": Value::Null,
    "waitReason": Value::Null,
    "jobWaiting": Value::Null,
    "jobStalled": Value::Null,
    "jobLooping": Value::Null,
    "heldBy": Value::Null,
    "at": Value::Null,
  })
}

/// What the item waits on, as whoever ordered it wrote it: the thing a `wait` answer named and the reason the
/// orderer or the supervisor left under `waiting-why`, both the orderer's own words carried as the item holds
/// them and never agency's sentence, beside that named thing read part by part — the form each part is written
/// in, the value of that form, its own words, and whether it has come by the moment this read was made. An item
/// waiting on nothing answers none. The consumer reads all of it here rather than of the item's labels, and
/// words it as it likes (docs/api.md, 「item states」).
async fn wait_of(db: &DatabaseConnection, page: &Page<'_>, item: i64, member: &Value) -> Value {
  let files = page
    .stage_waits
    .get(&item)
    .and_then(|stage| stage.files.as_ref())
    .or_else(|| page.launches.get(&item));

  if let Some(files) = files.filter(|files| !files.is_empty()) {
    return files_wait(files);
  }

  if let Some(stage) = page.stage_waits.get(&item) {
    let named = stage.waiting_for.as_deref();
    let parts = named.map(take::parts_of).unwrap_or_default();
    let since = stage.waited_at.unwrap_or_default();
    let comes =
      take::parts_come(db, &page.named, item, &parts, since, page.at, stage.asked.as_deref()).await;

    return json!({ "named": named, "reason": stage.why, "parts": carried_parts(&parts, comes) });
  }

  let said = |label: &str| member["labels"][label].as_str().filter(|word| !word.trim().is_empty());
  let (named, reason) =
    (said(take::WAITING_FOR_LABEL), said(crate::watches::queue_idle::WAITING_WHY_LABEL));

  if named.is_none() && reason.is_none() {
    return merge_wait_of(&page.named, item, member);
  }

  // The wait was given when the item last changed, which is the moment a named item's own jobs are read from.
  let parts = named.map(take::parts_of).unwrap_or_default();
  let given = number(member, "changedAt").unwrap_or_default();
  let comes = take::parts_come(db, &page.named, item, &parts, given, page.at, None).await;

  json!({ "named": named, "reason": reason, "parts": carried_parts(&parts, comes) })
}

/// The wait for the items that change the same files to be merged.
fn files_wait(files: &[SharedFile]) -> Value {
  let parts: Vec<Value> = files
    .iter()
    .map(|file| file.item)
    .collect::<BTreeSet<_>>()
    .into_iter()
    .map(|id| json!({ "kind": "item-merge", "item": id, "raw": format!("#{id}"), "come": false }))
    .collect();
  let named = parts.iter().filter_map(|part| part["raw"].as_str()).collect::<Vec<_>>().join(",");

  // The parts name the items; a reason here is read as the orderer's own note, which this wait has none of.
  json!({ "named": named, "reason": Value::Null, "parts": parts })
}

/// What the item's `merge-after` label waits for, where its merge is still to come; none where the label has come
/// about.
fn merge_wait_of(named: &Named<'_>, item: i64, member: &Value) -> Value {
  let Some(label) = member["labels"][merge_order::LABEL].as_str() else {
    return Value::Null;
  };

  if merge_waits::merge_over(member) {
    return Value::Null;
  }

  let parts: Vec<Value> = merge_order::parts(label)
    .into_iter()
    .map(|part| match part {
      merge_order::Part::Item(id) => {
        let come = merged(named, item, id);

        json!({ "kind": "item-merge", "item": id, "raw": format!("#{id}"), "come": come })
      }
      merge_order::Part::Release => json!({ "kind": "merge-release", "raw": "release", "come": false }),
      merge_order::Part::Unreadable(words) => {
        json!({ "kind": "unknown", "raw": words, "come": Value::Null })
      }
    })
    .collect();

  if parts.iter().all(|part| part["come"] == true) {
    return Value::Null;
  }

  json!({ "named": label, "reason": Value::Null, "parts": parts })
}

/// Whether the change of the item `id`, followed to the one it was merged into, has merged, as the page's read of
/// the items named tells; none where that read failed. An item naming itself has not.
fn merged(named: &Named<'_>, of: i64, mut id: i64) -> Option<bool> {
  let Named::Gathered(Some(items)) = named else { return None };
  let mut seen = BTreeSet::new();

  while let Some(into) = items.get(&id).and_then(|item| number(item, "mergedInto")) {
    if !seen.insert(id) {
      break;
    }

    id = into;
  }

  Some(id != of && merge_waits::state_of(id, items.get(&id)) == merge_waits::State::Come)
}

/// Each part as the answer carries it, with whether it has come.
fn carried_parts(parts: &[take::Part], comes: Vec<Option<bool>>) -> Vec<Value> {
  parts
    .iter()
    .zip(comes)
    .map(|(part, came)| {
      let mut row = part.carried();

      row["come"] = came.into();

      row
    })
    .collect()
}

/// Each job held for a seat given the oldest of its stage waits, whatever it says, as the reading of what a job
/// waits on wants it.
async fn give_stages(db: &DatabaseConnection, jobs: &mut BTreeMap<i64, Job>) {
  let seated = |job: &Job| job.kind.as_ref().is_some_and(|held| held.kind == agency_server::job_hold::SEAT);

  if !jobs.values().any(seated) {
    return;
  }

  let mut stages = job_waits::stages_of_jobs(db).await;

  for job in jobs.values_mut() {
    job.stage_wait = stages.remove(&job.id);
  }
}

/// The wait of the stage each job of the page stands in, by its item, for the jobs holding for a seat: the ones
/// whose record carries a reason, the oldest of an item's where its branches wait apart. The records are read
/// only where such a job stands.
async fn stage_waits_of(db: &DatabaseConnection, jobs: &BTreeMap<i64, Job>) -> BTreeMap<i64, StageWait> {
  let seated: BTreeMap<i64, i64> = jobs
    .iter()
    .filter(|(_, job)| job.kind.as_ref().is_some_and(|held| held.kind == agency_server::job_hold::SEAT))
    .map(|(item, job)| (job.id, *item))
    .collect();
  let mut found = BTreeMap::new();

  if seated.is_empty() {
    return found;
  }

  let every = match stage_waits::every(db).await {
    Ok(every) => every,
    Err(why) => {
      eprintln!("item states: the stage waits were not read: {why}");

      return found;
    }
  };

  // Oldest first, so the first of an item's records is the one kept.
  for wait in every {
    if (wait.why.is_some() || wait.files.is_some())
      && let Some(item) = seated.get(&wait.job)
    {
      found.entry(*item).or_insert(wait);
    }
  }

  found
}

/// Where an item stands, in one code and the facts of that code. `carried` holds every item the read has of the
/// merge chains, the ones asked for among them, which is what tells a merged item whose carrier still works from
/// one whose work is finished.
pub fn answer(item: i64, standing: &Standing, carried: &BTreeMap<i64, Value>) -> Value {
  let Some(member) = standing.item.as_ref() else { return row(item, UNREAD) };
  let moved = number(member, "changedAt").or_else(|| number(member, "endedAt"));
  let (mut answer, at) = judge(item, member, standing, carried);

  answer["at"] = at.or(moved).into();
  answer["wait"] = standing.wait.clone();
  // The waiting reason stands beside the queue's `waiting` alone: it says why an item with no job of it under
  // way is there, which no other place asks.
  if answer["state"].as_str() == Some(WAITING) {
    answer["waitReason"] = standing.wait_reason.clone().map_or(Value::Null, Value::String);
  }
  // A run already carrying a commit of the item says more than what would have held it.
  if standing.deploying.is_none() {
    answer["goalWait"] = json!(standing.goal_wait);
  }
  answer["jobWaiting"] = standing.waiting.as_ref().map(job_waits::Waiting::carried).unwrap_or(Value::Null);
  answer["jobStalled"] = standing.stalled.map_or(Value::Null, |since| json!({ "since": since }));
  answer["jobLooping"] = standing.looping.as_ref().map_or(Value::Null, crate::job_checks::Looping::carried);
  answer
}

/// The item's place, and the moment that place was reached where the reading holds one; `answer` falls back to the
/// moment the item last moved.
fn judge(
  item: i64,
  member: &Value,
  standing: &Standing,
  carried: &BTreeMap<i64, Value>,
) -> (Value, Option<i64>) {
  let state = member["state"].as_str().unwrap_or_default();
  let ended = number(member, "endedAt");

  if state == "dropped" {
    return (row(item, DROPPED), ended);
  }

  // An item carried by another holds its work there: it is finished only once that carrier has ended. A carrier
  // the read does not hold, or a chain that comes back on itself, holds nothing back.
  if is_merged(member) {
    let code = match carrier_ended(member, carried) {
      true => DONE,
      false => MERGED,
    };

    return (row(item, code), ended);
  }

  if state == "done" {
    // Whether a job of it still goes decides `done` from `reporting`, so an ended item keeps no word where the
    // store answered none of the jobs.
    if !standing.jobs_read {
      return (row(item, UNREAD), ended);
    }

    let finished = row(item, DONE);

    return match &standing.job {
      Some(job) => {
        let mut reporting = row(item, REPORTING);

        reporting["job"] = job.id.into();

        (reporting, ended)
      }
      None => (finished, ended),
    };
  }

  // A failed run the commit still waits behind, no later run carrying it.
  let failed = standing.deploying.is_none() && standing.deploy_failed;

  // A hold made only until the item's own change goes live says no place of its own: that hold ends with the
  // deployment, and where the change stands is the true word (docs/api.md, 「item states」). A deployment that
  // failed ends no hold.
  if state == "held" && (failed || !held_until_live(member, &closes::of(member))) {
    // A hold made while a job of the item still goes is `stopping`, and one made with nothing going is `held`.
    if !standing.jobs_read {
      return (row(item, UNREAD), None);
    }

    let mut held = match &standing.job {
      Some(job) => {
        let mut stopping = row(item, STOPPING);

        stopping["job"] = job.id.into();

        stopping
      }
      None => row(item, HELD),
    };

    held["heldBy"] = member["hold"]["callerName"].clone();

    return (held, member["hold"]["at"].as_i64());
  }

  if state == "draft" {
    return (row(item, AWAITING_APPROVAL), None);
  }

  let record = closes::of(member);

  // Where the change stands comes before what a job of it is doing: a close the examination opened or that
  // stands in its checks, then a commit on main waiting for its repository's deployment, then a run carrying it.
  if let Some(close) = record.iter().find(|close| close.open() || close.testing()) {
    let mut closing = row(item, CLOSING);

    fill_close(&mut closing, member, close, &record);

    if let Some(job) = &standing.job {
      closing["job"] = job.id.into();
    }

    return (closing, None);
  }

  if let Some(close) = record.iter().find(|close| close.waiting().is_some())
    && !failed
  {
    let code = match &standing.deploying {
      Some(_) => DEPLOYING,
      None => AWAITING_DEPLOY,
    };
    let mut waits = row(item, code);

    fill_close(&mut waits, member, close, &record);

    return (waits, None);
  }

  // Every place the item tells on its own has answered by here: what is left is the job's own work, which is not
  // known where the store answered none of them.
  if !standing.jobs_read {
    return (row(item, UNREAD), None);
  }

  let mut answer = job_of(item, standing);

  // A commit whose run failed is still not live.
  answer["waitingCommits"] = json!(waiting_of(member, &record));

  (answer, None)
}

/// The job of the item under way, and the queue's waiting where none is: a job held back before a send goes out
/// waits for the seat or the checkout it works in, or for the engine or the supply its send runs on, and where the
/// hold names no kind it waits for its agent's seat while it is still being launched and for a road once it
/// runs. An item with no job under way waits, its lease notwithstanding: a launch leases its item before
/// agency writes its job.
fn job_of(item: i64, standing: &Standing) -> Value {
  let Some(job) = &standing.job else {
    return row(item, WAITING);
  };
  let mut member = if let Some(place) = job.held_place() {
    row(item, place)
  } else if job.held {
    match job.state.as_str() {
      "starting" => row(item, WAITING_SEAT),
      _ => row(item, WAITING_MODEL),
    }
  } else if job.state == "starting" {
    row(item, STARTING)
  } else if job.state == "reviewing" {
    row(item, REVIEWING)
  } else {
    row(item, WORKING)
  };

  member["job"] = job.id.into();
  member["stage"] = job.stage.into();
  member["stages"] = (job.stages > 0).then_some(job.stages).into();
  member["reviewWaits"] = job.waits.clone().into();

  member
}

/// The close's place in the answer: the repository its entry waits for and the commit it stands on, with every
/// commit of the change that is not live yet, in the record's order.
fn fill_close(member: &mut Value, item: &Value, close: &Close, record: &[Close]) {
  member["repository"] = repository_of(close, item).into();
  member["commit"] = close.commit.clone().into();
  member["waitingCommits"] = json!(waiting_of(item, record));
}

/// Every commit of the change that is not live yet, each with the repository it waits for, in the record's order.
fn waiting_of(item: &Value, record: &[Close]) -> Vec<Value> {
  record
    .iter()
    .filter(|close| close.waiting().is_some())
    .map(|close| json!({ "repository": repository_of(close, item), "commit": close.waiting().unwrap_or_default() }))
    .collect()
}

/// The repository a close's entry waits for: the one the entry names, else the one the item is assigned to, which
/// is how a change in one repository that named none is deployed.
pub(crate) fn repository_of(close: &Close, item: &Value) -> Option<String> {
  close.repository.clone().or_else(|| item["assigneeName"].as_str().map(str::to_owned))
}

/// Whether the item is held only until its own change goes live: the hold names that deploy, and every commit of
/// the change still waits for it.
fn held_until_live(item: &Value, record: &[Close]) -> bool {
  let named = item["labels"]["hold-after-deploy"].as_str().is_some_and(|said| !said.trim().is_empty());

  named && !record.is_empty() && record.iter().all(Close::awaits)
}

/// Whether the item is carried by another: the job service ends an item as it merges it, so either saying is the
/// other.
fn is_merged(item: &Value) -> bool {
  item["state"].as_str() == Some("merged") || item["mergedInto"].is_number()
}

/// Whether the item carrying `item` has ended, its chain followed through the items the read holds.
fn carrier_ended(item: &Value, carried: &BTreeMap<i64, Value>) -> bool {
  let mut seen = BTreeSet::new();
  let mut at = item.clone();

  while is_merged(&at) {
    let Some(carrier) = number(&at, "mergedInto").filter(|carrier| seen.insert(*carrier)) else {
      return true;
    };
    let Some(next) = carried.get(&carrier) else { return true };

    at = next.clone();
  }

  matches!(at["state"].as_str(), Some("done") | Some("dropped"))
}

fn number(member: &Value, key: &str) -> Option<i64> {
  member[key].as_i64()
}

/// Whether a deployment run of `repository` carries `commit`: its progress record holds no ending, and the commit
/// the run was made at is that commit or holds it (`docs/agent-control.md`, 「A deployment's end is
/// told」). A repository with no checkout here, a record that cannot be read and git that cannot tell all say no:
/// the commit then waits for its deployment, which is what it does until a run is read carrying it.
pub async fn carried(
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  repository: &str,
  commit: &str,
) -> bool {
  last_run_holds(checkouts, home, repository, commit, |run| matches!(run, Judgement::Running)).await
}

/// Whether the last deployment run of `repository` ended without going live and carried `commit`, read as
/// `carried` reads it. A run refused, one with no ending yet and whatever cannot be read all say no.
pub async fn failed(
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  repository: &str,
  commit: &str,
) -> bool {
  last_run_holds(checkouts, home, repository, commit, |run| matches!(run, Judgement::Failed(_))).await
}

/// Whether a run that carried one of `item`'s waiting commits ended without going live.
pub async fn deploy_failed(checkouts: &BTreeMap<String, PathBuf>, home: &Path, item: &Value) -> bool {
  for close in closes::of(item) {
    let Some(commit) = close.waiting() else { continue };
    let Some(repository) = repository_of(&close, item) else { continue };
    let repository = closes::canonical_repository(checkouts, &repository);

    if failed(checkouts, home, &repository, commit).await {
      return true;
    }
  }

  false
}

/// Whether the run `repository`'s progress record tells of is judged as `judgement` asks and was made at `commit`
/// or a commit holding it.
async fn last_run_holds(
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  repository: &str,
  commit: &str,
  judgement: fn(&Judgement) -> bool,
) -> bool {
  let Some(checkout) = checkouts.get(repository) else { return false };
  let Some(record) = deploy_root(checkout, home).and_then(|root| read_json(&root.join(PROGRESS))) else {
    return false;
  };

  if !judgement(&judged(&record, repository, false)) {
    return false;
  }

  match record["commit"].as_str().filter(|run| !run.is_empty()) {
    Some(run) if run == commit => true,
    Some(run) => held_by(checkout, commit, run).await == Some(true),
    None => false,
  }
}

/// Where each of `items` stands, read as one answer (docs/api.md, 「item states」): the items from the job service,
/// the jobs of them standing in agency's own store, the deployment record of every repository with one of
/// their commits waiting, and every item their waits name read in one call for the whole page. An item the
/// job service does not answer for stands as `unread`, and so does every item whose place a job of it would
/// decide where the store did not answer the jobs at all.
pub async fn read(ground: &Ground, items: &[i64]) -> Value {
  let read_at = agency_server::now_ms();
  let service = JobService::of(ground.vars());
  let (held, under_way, last_ends) = tokio::join!(
    listed(service.as_ref(), items),
    under_ways(&ground.db, items),
    last_ends(&ground.db, items)
  );
  let carried = carried_items(service.as_ref(), &held).await;
  let checkouts = local_checkouts(&ground.db).await;
  // A record written under the name before a repository took its `bmo-` one is judged under the name its
  // checkout gives, so the rows name and the deployment lookups reach one repository under one name.
  let held: BTreeMap<i64, Value> = held
    .into_iter()
    .map(|(id, item)| (id, closes::canonical_item(&item, &checkouts)))
    .collect();
  let jobs_read = under_way.is_some();
  let mut jobs = under_way.unwrap_or_default();

  give_stages(&ground.db, &mut jobs).await;

  let stage_waits = stage_waits_of(&ground.db, &jobs).await;
  let named = named_items(service.as_ref(), &held, &stage_waits).await;
  let launches = crate::same_files::launches(&ground.db).await.unwrap_or_else(|why| {
    eprintln!("item states: the launches waiting for files were not read: {why}");

    BTreeMap::new()
  });
  let held_codes = held_codes(&ground.db).await;
  let goal_waits = goal_waits_of(ground, service.as_ref(), &checkouts, &held).await;
  let marks = crate::job_checks::Marks::read(&ground.db).await;
  let run_waits = agency::waits_told().await;
  let page = Page {
    marks: &marks,
    checkouts: &checkouts,
    named: Named::Gathered(named.as_ref()),
    run_waits: &run_waits,
    stage_waits: &stage_waits,
    launches: &launches,
    held_codes: &held_codes,
    at: read_at,
  };

  // What each row still needs of its own goes on at once, so a page is answered in one round of these reads
  // rather than one per item.
  let standings = join_all(
    items
      .iter()
      .map(|id| standing(ground, &page, *id, held.get(id), jobs.get(id), jobs_read, last_ends.as_ref())),
  )
  .await;
  let rows: Vec<Value> = items
    .iter()
    .zip(standings)
    .map(|(id, mut standing)| {
      standing.goal_wait = goal_waits.get(id).cloned();

      answer(*id, &standing, &carried)
    })
    .collect();

  json!({ "readAt": read_at, "items": rows })
}

async fn held_codes(db: &DatabaseConnection) -> BTreeMap<i64, &'static str> {
  let standing = match agency_server::queue::reasons::standing(db).await {
    Ok(standing) => standing,
    Err(why) => {
      eprintln!("item states: the queue's standing was not read: {}", why.detail);

      return BTreeMap::new();
    }
  };

  standing["reasons"]
    .as_array()
    .into_iter()
    .flatten()
    .filter_map(|row| {
      let code = [take::CODE_LINE, take::CODE_ROOM, take::CODE_SAME_FILES]
        .into_iter()
        .find(|code| row["code"] == *code)?;

      Some((row["subject"].as_str()?.strip_prefix("item:")?.parse().ok()?, code))
    })
    .collect()
}

/// The first repository of each of `held` its goal holds back, by the item. Judged only where one of them has a
/// waiting commit under a goal; a judgement that cannot be read holds none.
async fn goal_waits_of(
  ground: &Ground,
  service: Option<&JobService>,
  checkouts: &BTreeMap<String, PathBuf>,
  held: &BTreeMap<i64, Value>,
) -> BTreeMap<i64, GoalWait> {
  let mut found = BTreeMap::new();
  let under = held.values().any(|item| {
    goal_waits::goal_named(item).is_some() && closes::of(item).iter().any(|close| close.waiting().is_some())
  });
  let Some(service) = service.filter(|_| under) else { return found };

  match goal_waits::read(&ground.db, service, checkouts, &ground.roots.home).await {
    Ok(judged) => {
      for held in judged.held {
        found.entry(held.item).or_insert(held.wait);
      }
    }
    Err(why) => eprintln!("item states: what waits for a goal was not read: {why}"),
  }

  found
}

/// The items the page's waits name, each read once, gathered in as few calls as the 500 items one call answers
/// allows. None where the deployment names no job service, or where one of those calls failed: a wait then leaves
/// every thing it named unknown rather than gone, which is not the same reading as none of them being there.
/// The items a `merge-after` label names are read with them, and then the ones those were merged into. Nothing is
/// asked at all where no item of the page names another, which is how a queue whose items wait on nothing is read.
async fn named_items(
  service: Option<&JobService>,
  held: &BTreeMap<i64, Value>,
  stage_waits: &BTreeMap<i64, StageWait>,
) -> Option<BTreeMap<i64, Value>> {
  let merges: BTreeSet<i64> = held
    .values()
    .filter(|item| !merge_waits::merge_over(item))
    .filter_map(|item| item["labels"][merge_order::LABEL].as_str())
    .flat_map(merge_order::parts)
    .filter_map(|part| match part {
      merge_order::Part::Item(id) => Some(id),
      _ => None,
    })
    .collect();
  let named: Vec<i64> = held
    .values()
    .filter_map(waiting_for)
    .chain(stage_waits.values().filter_map(|wait| wait.waiting_for.as_deref()))
    .flat_map(|label| take::parts_of(label).into_iter().filter_map(|part| part.named_item()))
    .chain(merges.iter().copied())
    .collect::<BTreeSet<_>>()
    .into_iter()
    .collect();

  if named.is_empty() {
    return Some(BTreeMap::new());
  }

  let service = service?;
  let mut gathered = BTreeMap::new();

  for group in named.chunks(PAGE) {
    match read_items(Some(service), group).await {
      Ok(items) => gathered.extend(items),
      Err(why) => {
        eprintln!("item states: the items the waits named were not read: {why}");

        return None;
      }
    }
  }

  let mut ahead: Vec<i64> = merges.into_iter().collect();

  loop {
    let next: Vec<i64> = ahead
      .iter()
      .filter_map(|id| gathered.get(id).and_then(|item| number(item, "mergedInto")))
      .filter(|id| !gathered.contains_key(id))
      .collect();

    if next.is_empty() {
      break;
    }

    match read_items(Some(service), &next).await {
      Ok(items) => gathered.extend(items),
      Err(why) => {
        eprintln!("item states: the items the merge waits follow were not read: {why}");

        return None;
      }
    }

    ahead = next;
  }

  Some(gathered)
}

/// What `member`'s `waiting-for` label holds, where it holds anything at all.
fn waiting_for(member: &Value) -> Option<&str> {
  member["labels"][take::WAITING_FOR_LABEL]
    .as_str()
    .filter(|said| !said.trim().is_empty())
}

/// What is read of one item beside what the job service and agency's own store have already answered: the
/// deployment carrying one of its commits, what the item waits on, and the reason it waits. The deployment read
/// looks at the commits of the item's record that wait, and answers nothing where none does. The wait is read of
/// the item's waiting labels alone, so an item waiting on nothing costs no read at all. The waiting reason is the
/// item's own `wait-reason` label's words as they stand, else the reason derived of its last ended job, which
/// the read already holds.
async fn standing(
  ground: &Ground,
  page: &Page<'_>,
  item: i64,
  member: Option<&Value>,
  job: Option<&Job>,
  jobs_read: bool,
  ended: Option<&BTreeMap<i64, String>>,
) -> Standing {
  let deploying = match member {
    Some(member) => {
      let record = closes::of(member);

      deploying(page.checkouts, &ground.roots.home, member, &record).await
    }
    None => None,
  };
  let deploy_failed = match member {
    Some(member) => deploy_failed(page.checkouts, &ground.roots.home, member).await,
    None => false,
  };
  let wait = match member {
    Some(member) => wait_of(&ground.db, page, item, member).await,
    None => Value::Null,
  };
  let wait_reason = page
    .held_codes
    .get(&item)
    .map(|&code| code.to_owned())
    .or_else(|| {
      member
        .and_then(|member| member["labels"][job_end::WAIT_REASON_LABEL].as_str())
        .map(str::trim)
        .filter(|said| !said.is_empty())
        .map(str::to_owned)
    })
    .or_else(|| ended.and_then(|ends| ends.get(&item)).map(|state| job_end::reason_of(state).to_owned()));
  let waiting = job.and_then(|job| job_waits::read(&job.waiting(page.run_waits)));
  let stalled = job.and_then(|_| page.marks.stalled.get(&item).copied());
  let looping = job.and_then(|_| page.marks.looping.get(&item).cloned());

  Standing {
    item: member.cloned(),
    job: job.cloned(),
    jobs_read,
    goal_wait: None,
    deploying,
    deploy_failed,
    wait,
    wait_reason,
    waiting,
    stalled,
    looping,
  }
}

/// The items the job service answers for `items`, by their number; none where the deployment names no job service,
/// and a read that failed leaves every item unread.
async fn listed(service: Option<&JobService>, items: &[i64]) -> BTreeMap<i64, Value> {
  match read_items(service, items).await {
    Ok(held) => held,
    Err(why) => {
      eprintln!("item states: the items were not read: {why}");

      BTreeMap::new()
    }
  }
}

/// Every item the read needs besides those asked for: the carriers of the merged ones. They are read once more,
/// together, and an item that cannot be reached holds nothing back, which is what a screen makes of a chain it
/// cannot follow.
async fn carried_items(service: Option<&JobService>, held: &BTreeMap<i64, Value>) -> BTreeMap<i64, Value> {
  let mut carried = held.clone();
  let mut ahead: Vec<i64> = held.values().filter(|member| is_merged(member)).filter_map(carrier).collect();

  while !ahead.is_empty() {
    let next: Vec<i64> = ahead.into_iter().filter(|carrier| !carried.contains_key(carrier)).collect();

    if next.is_empty() {
      break;
    }

    match read_items(service, &next).await {
      Ok(more) => {
        ahead = more.values().filter(|member| is_merged(member)).filter_map(carrier).collect();
        carried.extend(more);
      }
      Err(why) => {
        eprintln!("item states: the items carrying these were not read: {why}");
        break;
      }
    }
  }

  carried
}

/// The item `member` is carried by, where it is carried at all.
fn carrier(member: &Value) -> Option<i64> {
  is_merged(member).then(|| number(member, "mergedInto")).flatten()
}

/// The items named, read at the job service in one call. `items` holds no more than `PAGE` of them, so the answer
/// leaves nothing asked for unread.
async fn read_items(service: Option<&JobService>, items: &[i64]) -> Result<BTreeMap<i64, Value>, String> {
  let Some(service) = service else { return Ok(BTreeMap::new()) };
  let asked = items.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
  let limit = PAGE.to_string();

  Ok(
    service
      .read("/items", &[("ids", &asked), ("limit", &limit)])
      .await?
      .as_object()
      .and_then(|answer| answer["items"].as_array().cloned())
      .unwrap_or_default()
      .into_iter()
      .filter_map(|member| Some((member["id"].as_i64()?, member)))
      .collect(),
  )
}

/// The job under way of each of `items`, the newest where more than one stands, from agency's own store; none at
/// all where the store did not answer, which is not the same reading as none of them standing.
async fn under_ways(db: &DatabaseConnection, items: &[i64]) -> Option<BTreeMap<i64, Job>> {
  if items.is_empty() {
    return Some(BTreeMap::new());
  }

  let asked = items.iter().map(i64::to_string).collect::<Vec<_>>().join(",");

  match crate::job_rows::live_of_items(db, &format!("[{asked}]")).await {
    Ok(rows) => Some(
      rows
        .iter()
        .filter_map(|row| {
          let stages: Vec<String> = row
            .try_get::<Option<String>>("", "review_stages")
            .ok()
            .flatten()
            .and_then(|stages| serde_json::from_str(&stages).ok())
            .unwrap_or_default();

          Some((
            row.try_get::<i64>("", "item_id").ok()?,
            Job {
              id: row.try_get::<i64>("", "id").ok()?,
              state: row.try_get::<String>("", "state").ok()?,
              stages: stages.len() as i64,
              stage: row.try_get::<Option<i64>>("", "review_stage").ok().flatten(),
              waits: row.try_get::<Option<String>>("", "review_waits").ok().flatten(),
              held: row.try_get::<Option<String>>("", "held_for").ok().flatten().is_some(),
              kind: row.try_get::<Option<String>>("", "held_kind").ok().flatten().map(|kind| {
                job_waits::Held {
                  kind,
                  of: row.try_get("", "held_of").ok().flatten(),
                  since: row.try_get("", "wait_since").ok().flatten(),
                  why: row.try_get("", "held_for").ok().flatten(),
                }
              }),
              stage_wait: None,
              merge_said: row.try_get("", "merge_said").ok().flatten(),
              run: row.try_get("", "run_name").ok().flatten(),
              agent: row.try_get("", "item_agent").ok().flatten(),
              place: row.try_get("", "place").ok().flatten(),
              parked: row.try_get("", "review_parked").ok().unwrap_or(false),
              question: row.try_get("", "review_question").ok().flatten(),
              check: row.try_get("", "review_check").ok().flatten(),
              step: row.try_get("", "review_step").ok().flatten(),
              orderer: row.try_get("", "orderer").ok().flatten(),
              review_since: row.try_get("", "review_since").ok().flatten(),
            },
          ))
        })
        .collect(),
    ),
    Err(why) => {
      eprintln!("item states: the jobs were not read: {}", why.detail);

      None
    }
  }
}

/// The state of each of `items`' last job that has ended, from agency's own store; none at all where the store
/// did not answer, which is not the same reading as none of them standing. The waiting reason of an item whose
/// end never kept a label on it is derived of this, the same reason its end would have kept
/// (docs/api.md, 「item states」).
async fn last_ends(db: &DatabaseConnection, items: &[i64]) -> Option<BTreeMap<i64, String>> {
  if items.is_empty() {
    return Some(BTreeMap::new());
  }

  let asked = items.iter().map(i64::to_string).collect::<Vec<_>>().join(",");

  match crate::job_rows::last_ended_of_items(db, &format!("[{asked}]")).await {
    Ok(rows) => Some(
      rows
        .iter()
        .filter_map(|row| {
          Some((row.try_get::<i64>("", "item_id").ok()?, row.try_get::<String>("", "state").ok()?))
        })
        .collect(),
    ),
    Err(why) => {
      eprintln!("item states: the ended jobs were not read: {}", why.detail);

      None
    }
  }
}

/// The repository whose deployment carries one of the item's waiting commits, where one is under way.
async fn deploying(
  checkouts: &BTreeMap<String, PathBuf>,
  home: &Path,
  item: &Value,
  record: &[Close],
) -> Option<String> {
  for close in record.iter().filter(|close| close.waiting().is_some()) {
    let Some(repository) = repository_of(close, item) else { continue };
    let Some(commit) = close.waiting() else { continue };

    if carried(checkouts, home, &repository, commit).await {
      return Some(repository);
    }
  }

  None
}
