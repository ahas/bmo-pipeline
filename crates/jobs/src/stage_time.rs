//! The time a job works on each stage, counted while it runs and told to its item's orderer where it grows long
//! (docs/agent-control.md, 「A stage that runs long is told while it runs」). Every reading adds the time since the
//! one before to one part of the stage's account, which the job's settings row keeps, and apart from the parts once
//! for each of the job's steps waiting in the testbed's line.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bmo_agency_client::RunWait;
use futures_util::future::join_all;
use policy::fill_marks;
use policy::job_checks::JOB_CHECKS;
use policy::overruns::{OVERRUNS, Source};
use policy::stage_time::STAGE_TIME;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice};
use agency_server::overrun_settings;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;

use crate::agency;
use crate::agency::RunWaits;
use crate::job_checks::holds_word;
use crate::overruns;
use crate::overruns::{Command, Seen, Subject};
use crate::pipeline_graph::Progress;

/// The event and the kind's first word of the notice.
pub const STAGE_LONG_EVENT: &str = "job-stage-long";

/// What a job's settings row of stage accounts is named by, before the job's number.
pub const ACCOUNTS_KEY: &str = "job_stage_time:";

const LIVE: &str = r#"j."state" IN ('starting', 'running', 'reviewing')"#;

/// The testbed's binary, whose `status` verb tells its lines.
pub(crate) const TESTBED: &str = "bmo-testbed";

/// What a send of a job is doing at one reading, the one that wins among a stage's several sends first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Doing {
  Model,
  Merge,
  Check,
  Other,
  Uncounted,
}

/// The part of a stage's worked time a reading adds to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
  Model,
  Checks,
  Queue,
  Other,
}

/// One command of a stage, from the moment it began to the moment it was last read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ran {
  pub command: String,
  pub since: i64,
  pub seen: i64,
  pub running: bool,
  /// Of the time taken, what it stood waiting in the testbed's line.
  #[serde(default)]
  pub waited: i64,
}

impl Ran {
  fn took(&self) -> i64 {
    self.seen - self.since
  }
}

/// What one stage of a job has worked.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
  model_ms: i64,
  checks_ms: i64,
  queue_ms: i64,
  other_ms: i64,
  #[serde(default)]
  step_waits_ms: i64,
  read_at: i64,
  told_minutes: u64,
  runs: Vec<Ran>,
}

impl Account {
  /// One reading at `now` of a stage whose open run began at `started`: the time since the reading before, at most
  /// the policy's cap, added to `part`, or to nothing, and once for each of the `waiting` steps to their waits; and
  /// the commands standing in it, each by its command line and the moment it began.
  pub fn count(
    &mut self,
    now: i64,
    started: i64,
    part: Option<Part>,
    waiting: i64,
    standing: &BTreeSet<(String, i64)>,
  ) {
    let cap = i64::try_from(STAGE_TIME.read_cap_seconds).unwrap_or(i64::MAX).saturating_mul(1_000);
    let passed = (now - self.read_at.max(started)).clamp(0, cap);

    self.read_at = now;
    self.step_waits_ms += passed * waiting;

    if let Some(part) = part {
      *match part {
        Part::Model => &mut self.model_ms,
        Part::Checks => &mut self.checks_ms,
        Part::Queue => &mut self.queue_ms,
        Part::Other => &mut self.other_ms,
      } += passed;
    }

    self.runs.iter_mut().for_each(|ran| ran.running = false);

    for (command, since) in standing {
      let waited = if part == Some(Part::Queue) { passed } else { 0 };

      match self.runs.iter_mut().find(|ran| ran.since == *since && ran.command == *command) {
        Some(ran) => (ran.seen, ran.running, ran.waited) = (now, true, ran.waited + waited),
        None => self.runs.push(Ran {
          command: command.clone(),
          since: *since,
          seen: now,
          running: true,
          waited,
        }),
      }
    }

    // A run with no real start, kept or handed over, would count its length from the epoch.
    self.runs.retain(|ran| ran.since > 0);

    // Every running command is kept, and of the ended ones the longest.
    self.runs.sort_by_key(|ran| (!ran.running, Reverse(ran.took())));

    let running = self.runs.iter().filter(|ran| ran.running).count();

    self.runs.truncate(running + STAGE_TIME.longest_runs);
  }

  /// The largest of the policy's thresholds the worked time has passed and that was not told.
  pub fn due(&self) -> Option<u64> {
    let worked = self.minutes().iter().sum::<u64>();
    let passed = if worked >= STAGE_TIME.second_minutes {
      let further = (worked - STAGE_TIME.second_minutes) / STAGE_TIME.every_minutes;

      STAGE_TIME.second_minutes + further * STAGE_TIME.every_minutes
    } else if worked >= STAGE_TIME.first_minutes {
      STAGE_TIME.first_minutes
    } else {
      return None;
    };

    (passed > self.told_minutes).then_some(passed)
  }

  /// The time worked on the stage so far.
  fn worked_ms(&self) -> i64 {
    self.model_ms + self.checks_ms + self.queue_ms + self.other_ms
  }

  // The commands running in the stage, each with the minutes it has run and waited.
  fn running(&self) -> Vec<Command> {
    self
      .runs
      .iter()
      .filter(|ran| ran.running)
      .map(|ran| Command {
        command: ran.command.clone(),
        ran: (ran.took() - ran.waited).max(0) / 60_000,
        waited: ran.waited / 60_000,
      })
      .collect()
  }

  // Where the stage's time went, in the overrun warning's words.
  fn spent(&self) -> String {
    let [model, checks, queue, other] = self.minutes();

    fill_marks(
      &OVERRUNS.words.spent,
      &[
        ("model", &model.to_string()),
        ("checks", &checks.to_string()),
        ("queue", &queue.to_string()),
        ("other", &other.to_string()),
      ],
    )
  }

  pub fn told(&mut self, threshold: u64) {
    self.told_minutes = threshold;
  }

  /// The minutes of the model, the checks, the line and the other commands, which sum to the worked minutes.
  pub fn minutes(&self) -> [u64; 4] {
    let (mut sum, mut before) = (0, 0);

    [self.model_ms, self.checks_ms, self.queue_ms, self.other_ms].map(|part| {
      sum += part;

      let whole = u64::try_from(sum / 60_000).unwrap_or_default();
      let own = whole - before;

      before = whole;
      own
    })
  }

  /// The notice's one line for this account of the stage `stage`.
  pub fn notice(&self, job: i64, item: i64, stage: &str) -> String {
    let [model, checks, queue, other] = self.minutes();
    let said = |running: bool, most: usize| {
      let runs: Vec<String> = self
        .runs
        .iter()
        .filter(|ran| ran.running == running)
        .take(most)
        .map(|ran| {
          let command = one_line(&ran.command).chars().take(STAGE_TIME.command_chars).collect::<String>();

          fill_marks(
            &STAGE_TIME.run,
            &[("command", &command), ("minutes", &(ran.took() / 60_000).to_string())],
          )
        })
        .collect();

      match runs.is_empty() {
        true => STAGE_TIME.no_run.clone(),
        false => runs.join(&STAGE_TIME.between),
      }
    };

    fill_marks(
      &STAGE_TIME.notice,
      &[
        ("job", &job.to_string()),
        ("item", &item.to_string()),
        ("stage", stage),
        ("minutes", &(model + checks + queue + other).to_string()),
        ("model", &model.to_string()),
        ("checks", &checks.to_string()),
        ("queue", &queue.to_string()),
        ("other", &other.to_string()),
        ("step_waits", &(self.step_waits_ms / 60_000).to_string()),
        ("longest", &said(false, STAGE_TIME.longest_runs)),
        ("running", &said(true, usize::MAX)),
      ],
    )
  }
}

fn one_line(command: &str) -> String {
  command.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_wait(command: &str) -> bool {
  holds_word(command, &STAGE_TIME.wait_words)
}

fn is_merge(command: &str) -> bool {
  holds_word(command, &STAGE_TIME.merge_words)
}

fn is_check(command: &str) -> bool {
  holds_word(command, &JOB_CHECKS.check_words) || holds_word(command, &STAGE_TIME.more_check_words)
}

/// What the send reading `wait` is doing; a send nothing is read of is on the model.
pub fn doing(wait: Option<&RunWait>) -> Doing {
  let Some(wait) = wait.filter(|wait| wait.in_command || wait.parked) else {
    return Doing::Model;
  };
  let background: Vec<&str> = wait.background.iter().map(|shell| shell.command.as_str()).collect();
  let mut standing: Vec<&str> = match (&wait.command_run, wait.in_command) {
    (Some(send), true) => send.commands.iter().map(|one| one.command.as_str()).collect(),
    _ => Vec::new(),
  };

  if !wait.in_command {
    standing.clone_from(&background);
  }

  // A wait stands for the background commands it waits for, and for itself where there is none.
  let awaited: Vec<&str> = background.iter().copied().filter(|command| !is_wait(command)).collect();

  if !awaited.is_empty() && standing.iter().any(|command| is_wait(command)) {
    standing.retain(|command| !is_wait(command));
    standing.extend(awaited);
  }

  if standing.iter().any(|command| is_merge(command)) {
    Doing::Merge
  } else if standing.iter().any(|command| is_check(command)) {
    Doing::Check
  } else if standing.iter().any(|command| holds_word(command, &STAGE_TIME.uncounted_words)) {
    Doing::Uncounted
  } else if !wait.in_command && background.is_empty() {
    Doing::Model
  } else {
    Doing::Other
  }
}

// The commands a send holds open or has left in the background, without the ones that only wait.
fn commands_of(wait: &RunWait) -> impl Iterator<Item = (String, i64)> + '_ {
  let open = wait
    .command_run
    .iter()
    .flat_map(|send| &send.commands)
    .map(|one| (&one.command, one.at));
  let left = wait.background.iter().map(|shell| (&shell.command, shell.at));

  open
    .chain(left)
    .filter(|(command, _)| !is_wait(command) && !holds_word(command, &STAGE_TIME.uncounted_words))
    .map(|(command, at)| (command.clone(), at))
}

/// How the testbed's lines are read, as a test stands in for it.
pub trait Line: Sync {
  /// The testbed's status as `checkout` reads it; none where it gave no answer in time.
  fn status(&self, checkout: &Path) -> impl Future<Output = Option<Value>> + Send;

  /// The test runs of `checkout`, or of a deployment's `unit`, those still running and those begun since `since`,
  /// newest first; none where the testbed does not tell them.
  fn runs(
    &self,
    checkout: Option<&Path>,
    unit: Option<&str>,
    since: i64,
  ) -> impl Future<Output = Option<Vec<Value>>> + Send {
    let _ = (checkout, unit, since);

    std::future::ready(None)
  }
}

/// The lines and runs as the testbed's `status` and `runs` verbs tell them on this machine.
pub struct Testbed;

impl Line for Testbed {
  async fn status(&self, checkout: &Path) -> Option<Value> {
    let mut asked = tokio::process::Command::new(TESTBED);

    asked.args(["status", "--json"]).current_dir(checkout);
    answered(asked).await
  }

  async fn runs(&self, checkout: Option<&Path>, unit: Option<&str>, since: i64) -> Option<Vec<Value>> {
    let mut asked = tokio::process::Command::new(TESTBED);

    asked.args(["runs", "--json", "--since", &since.to_string()]);

    if let Some(checkout) = checkout {
      asked.arg("--checkout").arg(checkout);
    }

    if let Some(unit) = unit {
      asked.args(["--unit", unit]);
    }

    answered(asked).await?["items"].as_array().cloned()
  }
}

// The JSON a testbed verb answers in time.
pub(crate) async fn answered(mut asked: tokio::process::Command) -> Option<Value> {
  let output = asked.stdin(std::process::Stdio::null()).kill_on_drop(true).output();
  let output = tokio::time::timeout(Duration::from_secs(STAGE_TIME.testbed_seconds), output)
    .await
    .ok()?
    .ok()?;

  output.status.success().then(|| serde_json::from_slice(&output.stdout).ok()).flatten()
}

fn listed(value: &Value) -> Vec<Value> {
  value.as_array().cloned().unwrap_or_default()
}

// Whether `entry` of a line stands in one of `checkouts`, or in a folder under one.
fn stands_in(entry: &Value, checkouts: &[PathBuf]) -> bool {
  entry["checkout"]
    .as_str()
    .is_some_and(|at| checkouts.iter().any(|checkout| Path::new(at).starts_with(checkout)))
}

/// The entries of the lanes of `status` that wait and those that run: each standing here, and each placed
/// elsewhere whose process stands in no line here, by whether it runs there yet.
pub(crate) fn in_lanes(status: &Value) -> (Vec<Value>, Vec<Value>) {
  let lanes = listed(&status["queues"]["items"]);
  let entries = |list: &str| lanes.iter().flat_map(|lane| listed(&lane[list])).collect::<Vec<_>>();
  let (mut running, mut waiting) = (entries("holders"), entries("waiting"));
  let here: BTreeSet<i64> =
    running.iter().chain(&waiting).filter_map(|entry| entry["pid"].as_i64()).collect();
  let (there_waiting, there_running): (Vec<Value>, Vec<Value>) = entries("placed")
    .into_iter()
    .filter(|entry| entry["pid"].as_i64().is_none_or(|pid| !here.contains(&pid)))
    .partition(|entry| entry["heldAt"].is_null());

  waiting.extend(there_waiting);
  running.extend(there_running);

  (waiting, running)
}

/// How many steps of `checkouts` wait in the lanes of `status`.
pub fn steps_waiting(status: &Value, checkouts: &[PathBuf]) -> usize {
  in_lanes(status).0.iter().filter(|entry| stands_in(entry, checkouts)).count()
}

/// Whether what `checkouts` have in the testbed's lines only waits: an entry of theirs, or of a folder under one,
/// stands waiting and none holds a turn.
pub fn waits_in_line(statuses: &[Value], checkouts: &[PathBuf]) -> bool {
  let entries = statuses.iter().flat_map(|status| {
    let lanes = listed(&status["queues"]["items"]);
    let queued = lanes
      .into_iter()
      .flat_map(move |lane| ["holders", "waiting", "placed"].map(|list| listed(&lane[list])).concat());

    queued.chain(listed(&status["closeLine"]["waiting"]))
  });
  let mut waiting = false;

  for entry in entries {
    if !stands_in(&entry, checkouts) {
      continue;
    }

    if !entry["heldAt"].is_null() {
      return false;
    }

    waiting = true;
  }

  waiting
}

// Where a stage whose sends are `doing` stands: a check or a merge in the line or under way, by the testbed's
// `statuses` of `checkouts`, the job's own first. A check reads that one alone, the lanes being the machine's; a
// merge reads every one, each having its own close line.
fn part_of(doing: Doing, statuses: &[Option<Value>], checkouts: &[PathBuf]) -> Option<Part> {
  let read = match doing {
    Doing::Model => return Some(Part::Model),
    Doing::Other => return Some(Part::Other),
    Doing::Uncounted => return None,
    Doing::Check => statuses.get(..1).unwrap_or_default(),
    Doing::Merge => statuses,
  };
  let answered: Option<Vec<Value>> = read.iter().cloned().collect();

  match answered.is_some_and(|statuses| waits_in_line(&statuses, checkouts)) {
    true => Some(Part::Queue),
    false => Some(Part::Checks),
  }
}

// A stage's open sends at one reading.
struct Open {
  started: i64,
  doing: Doing,
  // Whether a check or a merge stands in it, in the background beside the model too.
  steps: bool,
  standing: BTreeSet<(String, i64)>,
  runs: BTreeSet<String>,
}

struct Job {
  item: i64,
  assignment: i64,
  held: bool,
  stages: BTreeMap<String, Open>,
}

// Each live job of an item with its open runs, the stages they work and what each is doing. A run no name is
// known for, or of no stage, is left out.
async fn open_jobs(db: &DatabaseConnection, waits: &RunWaits) -> Result<BTreeMap<i64, Job>, String> {
  let rows = store::all(
    db,
    &format!(
      r#"SELECT j."id", j."item_id", j."assignment_id", j."run_id", j."run_name", j."review_step", j."review_nodes",
                j."held_kind", r."id" AS "ledger", r."stage", r."started_at"
           FROM "jobs" AS j JOIN "runs" AS r ON r."work_unit" = 'job-' || j."id" AND r."finished_at" IS NULL
          WHERE {LIVE} AND j."item_id" > 0"#
    ),
    vec![],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut jobs = BTreeMap::new();

  for row in rows {
    let read = |why: sea_orm::DbErr| format!("an open run could not be read: {why}");
    let ledger: i64 = row.try_get("", "ledger").map_err(read)?;
    let nodes: Option<String> = row.try_get("", "review_nodes").map_err(read)?;
    let name = if row.try_get::<Option<i64>>("", "run_id").map_err(read)? == Some(ledger) {
      row.try_get::<Option<String>>("", "run_name").map_err(read)?
    } else {
      nodes
        .and_then(|nodes| serde_json::from_str::<Progress>(&nodes).ok())
        .and_then(|progress| progress.nodes.into_values().find(|node| node.ledger == Some(ledger)))
        .and_then(|node| node.run)
    };
    let Some(name) = name else { continue };
    let Some(stage) = row.try_get::<Option<i64>>("", "stage").map_err(read)? else {
      continue;
    };
    let key = match row.try_get::<Option<String>>("", "review_step").map_err(read)? {
      Some(step) if step != "work" => format!("{stage}:{step}"),
      _ => stage.to_string(),
    };
    let started: i64 = row.try_get("", "started_at").map_err(read)?;
    let wait = waits.run(&name);
    let job = jobs.entry(row.try_get("", "id").map_err(read)?).or_insert(Job {
      item: row.try_get("", "item_id").map_err(read)?,
      assignment: row.try_get("", "assignment_id").map_err(read)?,
      held: row.try_get::<Option<String>>("", "held_kind").map_err(read)?.is_some(),
      stages: BTreeMap::new(),
    });
    let open = job.stages.entry(key).or_insert_with(|| Open {
      started,
      doing: Doing::Uncounted,
      steps: false,
      standing: BTreeSet::new(),
      runs: BTreeSet::new(),
    });

    open.runs.insert(name.clone());
    open.started = open.started.min(started);
    let send = doing(wait);
    let commands: Vec<(String, i64)> = wait.into_iter().flat_map(commands_of).collect();

    open.doing = open.doing.min(send);
    open.steps |= matches!(send, Doing::Check | Doing::Merge)
      || commands.iter().any(|(command, _)| is_merge(command) || is_check(command));
    open.standing.extend(commands);
  }

  Ok(jobs)
}

// The accounts of every job no longer live summed into its time record and forgotten, and the time records past
// their days gone.
async fn forget_ended(db: &DatabaseConnection) -> Result<(), String> {
  expire_times(db).await?;

  let kept = settings::numbered(db, ACCOUNTS_KEY).await.map_err(|why| why.detail)?;

  if kept.is_empty() {
    return Ok(());
  }

  let live: BTreeSet<i64> =
    store::all(db, &format!(r#"SELECT j."id" FROM "jobs" AS j WHERE {LIVE}"#), vec![])
      .await
      .map_err(|why| why.detail)?
      .iter()
      .filter_map(|row| row.try_get("", "id").ok())
      .collect();

  for job in kept.into_iter().filter(|job| !live.contains(job)) {
    keep_time(db, job).await?;
    settings::forget(db, &format!("{ACCOUNTS_KEY}{job}")).await.map_err(|why| why.detail)?;
  }

  Ok(())
}

/// What an ended job's time record is named by, before the job's number.
pub const TIMES_KEY: &str = "job_time:";

/// The time an ended job took, its stages summed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTime {
  pub queue_ms: i64,
  pub model_ms: i64,
  pub checks_ms: i64,
  pub other_ms: i64,
  pub ended_at: i64,
}

async fn keep_time(db: &DatabaseConnection, job: i64) -> Result<(), String> {
  let key = format!("{ACCOUNTS_KEY}{job}");
  let Some(kept) = settings::get(db, &key).await.map_err(|why| why.detail)? else {
    return Ok(());
  };
  let Ok(accounts) = serde_json::from_str::<BTreeMap<String, Account>>(&kept) else {
    eprintln!("stage time: {key} could not be read, so job {job} has no time record");

    return Ok(());
  };
  let ended = store::one(db, r#"SELECT "ended_at" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .map_err(|why| why.detail)?
    .and_then(|row| row.try_get::<Option<i64>>("", "ended_at").ok().flatten());
  let mut time = JobTime {
    ended_at: ended.unwrap_or_else(agency_server::now_ms),
    ..Default::default()
  };

  for account in accounts.values() {
    time.queue_ms += account.queue_ms;
    time.model_ms += account.model_ms;
    time.checks_ms += account.checks_ms;
    time.other_ms += account.other_ms;
  }

  let text = serde_json::to_string(&time).map_err(|why| why.to_string())?;

  settings::set(db, &format!("{TIMES_KEY}{job}"), &text).await.map_err(|why| why.detail)
}

async fn expire_times(db: &DatabaseConnection) -> Result<(), String> {
  let days = i64::try_from(STAGE_TIME.ended_keep_days).unwrap_or(i64::MAX);
  let oldest = agency_server::now_ms().saturating_sub(days.saturating_mul(86_400_000));

  for job in settings::numbered(db, TIMES_KEY).await.map_err(|why| why.detail)? {
    let key = format!("{TIMES_KEY}{job}");
    let kept = settings::get(db, &key).await.map_err(|why| why.detail)?;
    let Some(time) = kept.and_then(|text| serde_json::from_str::<JobTime>(&text).ok()) else {
      continue;
    };

    if time.ended_at < oldest {
      settings::forget(db, &key).await.map_err(|why| why.detail)?;
    }
  }

  Ok(())
}

// Whether the notice of `account` was owed to the job's orderer.
async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  item: i64,
  stage: &str,
  account: &Account,
) -> bool {
  if JobService::of(vars).is_none() || outbox::Receiver::of(vars).is_none() {
    return false;
  }

  let member = match crate::control::work::job(db, id).await {
    Ok((member, _)) => member,
    Err(why) => {
      eprintln!("job of item #{item}: its long stage was not told: {}", why.error);

      return false;
    }
  };
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
  let minutes = account.minutes().iter().sum::<u64>();
  let notice = instruction(
    STAGE_LONG_EVENT,
    item,
    &orderer,
    format!("The job of Job#{item} has worked {minutes} minutes on one stage"),
    account.notice(id, item, stage),
  );

  match outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await {
    Ok(()) => {
      println!("job of item #{item}: its long stage {stage} owed to its orderer");
      true
    }
    Err(why) => {
      eprintln!("job of item #{item}: its long stage was not owed: {why}");
      false
    }
  }
}

async fn count_job(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  job: Job,
  line: &impl Line,
  watched: Option<&Asked>,
  now: i64,
) -> Result<(), String> {
  let key = format!("{ACCOUNTS_KEY}{id}");
  let mut accounts: BTreeMap<String, Account> =
    match settings::get(db, &key).await.map_err(|why| why.detail)? {
      Some(kept) => serde_json::from_str(&kept).map_err(|why| format!("{key} could not be read: {why}"))?,
      None => BTreeMap::new(),
    };
  let asks_line = !job.held && job.stages.values().any(|open| open.steps);
  let held = match asks_line || watched.is_some() {
    true => crate::job_review::held_checkouts(db, id, job.assignment).await,
    false => Vec::new(),
  };
  let repository = held.first().map(|(repository, _)| repository.clone());
  let checkouts: Vec<PathBuf> = held.into_iter().map(|(_, path)| path).collect();
  let asked = match job.stages.values().any(|open| open.doing == Doing::Merge) {
    true => checkouts.as_slice(),
    false if asks_line => checkouts.get(..1).unwrap_or_default(),
    false => &[],
  };
  let statuses = join_all(asked.iter().map(|checkout| line.status(checkout))).await;
  let waiting = statuses
    .first()
    .and_then(Option::as_ref)
    .map_or(0, |status| steps_waiting(status, &checkouts));
  let waiting = i64::try_from(waiting).unwrap_or(i64::MAX);
  let mut reading = Reading::default();

  for (stage, open) in job.stages {
    let part = match job.held {
      true => None,
      false => part_of(open.doing, &statuses, &checkouts),
    };
    let waiting = if open.steps { waiting } else { 0 };
    let account = accounts.entry(stage.clone()).or_default();

    account.count(now, open.started, part, waiting, &open.standing);

    // Watched overruns take this notice's place; the threshold still passes, so none is owed late.
    if let Some(threshold) = account.due()
      && (watched.is_some() || tell(db, vars, id, job.item, &stage, account).await)
    {
      account.told(threshold);
    }

    if watched.is_some() && !job.held {
      reading.add(open, account, now);
    }
  }

  if let Some(asked) = watched
    && !job.held
  {
    let subject = Subject::Job {
      job: id,
      item: job.item,
    };
    let held_back = reading.runs.iter().any(|run| asked.runs.contains(run));

    reading.seen.items = vec![job.item];
    reading.seen.checkouts = checkouts;
    overrun(db, vars, subject, repository.as_deref(), reading, held_back, now).await?;
  }

  let kept = serde_json::to_string(&accounts).map_err(|why| why.to_string())?;

  settings::set(db, &key, &kept).await.map_err(|why| why.detail)
}

// The runs a question about a run past its time still stands for, each with its parent.
struct Asked {
  runs: BTreeSet<String>,
}

async fn asked(db: &DatabaseConnection) -> Result<Asked, String> {
  let rows = store::all(
    db,
    r#"SELECT c."run", c."parent" FROM "clock_asks" a JOIN "run_clocks" c ON c."run" = a."run"
        WHERE a."closed_at" IS NULL"#,
    vec![],
  )
  .await
  .map_err(|why| why.detail)?;
  let runs = rows
    .iter()
    .flat_map(|row| ["run", "parent"].map(|name| row.try_get::<Option<String>>("", name).ok().flatten()))
    .flatten()
    .collect();

  Ok(Asked { runs })
}

// What one watched reading of a job takes to its overrun.
#[derive(Default)]
struct Reading {
  stage_ms: i64,
  commands: Vec<(&'static str, i64)>,
  runs: BTreeSet<String>,
  seen: Seen,
}

impl Reading {
  // The stage worked longest gives the stage's time, where it went and its beginning.
  fn add(&mut self, open: Open, account: &Account, now: i64) {
    for (command, since) in &open.standing {
      if let Some(kind) = OVERRUNS.command_kind(&one_line(command))
        && *since > 0
      {
        self.commands.push((&kind.name, now - since));
      }
    }

    if self.seen.since == 0 || account.worked_ms() > self.stage_ms {
      self.stage_ms = account.worked_ms();
      self.seen.since = open.started;
      self.seen.spent = vec![account.spent()];
    }

    self.seen.running.extend(account.running());
    self.runs.extend(open.runs);
  }
}

// The job's times held against their limits, a row opened for its orderer where one is newly past.
async fn overrun(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  subject: Subject<'_>,
  repository: Option<&str>,
  mut reading: Reading,
  asked: bool,
  now: i64,
) -> Result<(), String> {
  let stage_kinds = OVERRUNS.kinds.iter().filter(|kind| kind.source == Source::Stage);
  let mut taken: Vec<(&str, i64)> =
    stage_kinds.map(|kind| (kind.name.as_str(), reading.stage_ms)).collect();

  taken.append(&mut reading.commands);

  // A command asked about as overdue is judged by that question first.
  let held_back =
    |kind: &str| asked && OVERRUNS.kind(kind).is_some_and(|kind| kind.source == Source::Command);
  let found = overruns::read(db, subject, repository, &taken, held_back, &reading.seen, now).await?;

  if found.row.is_some() || found.over.is_empty() {
    return Ok(());
  }

  let Subject::Job { job, .. } = subject else { return Ok(()) };
  let (member, _) = crate::control::work::job(db, job).await.map_err(|why| why.error)?;
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
  let heard = [(orderer.room, orderer.ordered_by)];

  overruns::open(db, subject, repository, &found.over, &heard, &reading.seen, now).await
}

/// One reading at `now` of every live job's open runs, as `waits` and `line` tell them: each stage's account
/// counted on and told where it passed a threshold, and the accounts of ended jobs forgotten.
pub async fn count(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  waits: &RunWaits,
  line: &impl Line,
  now: i64,
) -> Result<(), String> {
  let jobs = open_jobs(db, waits).await?;
  let watched = match overrun_settings::watch(db).await {
    true => Some(asked(db).await?),
    false => None,
  };
  let counted = jobs
    .into_iter()
    .map(|(id, job)| count_job(db, vars, id, job, line, watched.as_ref(), now));

  for why in join_all(counted).await.into_iter().filter_map(Result::err) {
    eprintln!("stage time: {why}");
  }

  forget_ended(db).await
}

/// The clock's reading. A test's ground reads nothing, and a reading of the run waits that fails changes nothing.
pub async fn pass(ground: &Ground) -> Result<(), String> {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return Ok(());
  }

  let waits = agency::run_waits().await?;

  count(&ground.db, ground.vars(), &waits, &Testbed, agency_server::now_ms()).await
}
