//! A job's lease kept on the harness's behalf (docs/api.md, 「assignments and jobs」): every job still
//! starting or running has its item's lease renewed in the job service, and a lease the service no longer holds
//! taken again on the same item for the same holder, and its assignee where it names one, the job keeping
//! the new lease's id. An item that moved under a running job — held, dropped, merged or leased by another
//! holder — is left as it stands and told once to its orderer. An ended job whose lease stands for the item's
//! close has it renewed the same way until the service holds it no more — the close moved the item to done, or
//! the lease was given back — and is never leased again; an item still leased at the pass after the one that
//! first found its job ended and has stood so for `close_wait_seconds` is told once for that lease to its
//! orderer, the span counted from the moment its commit went live where one waited, unless its commit waits for its
//! repository's batch deployment (docs/agent-control.md, 「An item's change is told to its orderer」). Where the
//! run that carried that commit ended without going live, the lease is given back, so a free seat asks for the
//! item again. An ended job whose item has a later job lets its kept lease go and neither renews, gives back nor
//! tells anything of it: the lease is the later job's. A running job's lease holds fixed what its launch read of the item, and an ended job's holds
//! nothing fixed (docs/repositories.md, 「An agent an item names」). A deployment that names no job service keeps
//! nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use policy::job_leases::JOB_LEASES;
use policy::job_notices::JOB_NOTICES;
use policy::job_review::Pipeline;
use reqwest::StatusCode;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use store::{all, run};

use crate::given_plan::PLAN_LABEL;
use crate::item_states::deploy_failed;
use crate::job_end::{REASON_DEPLOY_FAILED, WAIT_REASON_LABEL};
use crate::job_notices;
use crate::job_rows;
use crate::watches::queue_idle::merged_awaiting_deploy;
use agency_server::Refusal;
use agency_server::deployed::local_checkouts;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;
use agency_server::repositories::{AGENT_LABEL, MODEL_LABEL, REPOSITORIES_LABEL, ROLE_LABEL};

/// The item fields a job's launch reads beside its labels: the repository its job runs in and the room it
/// answers to.
const LAUNCH_FIELDS: [&str; 2] = ["assigneeName", "scope"];

/// What of its item a running job's lease holds fixed (docs/repositories.md, 「An agent an item names」): the labels
/// and fields its launch read, with the job and the agent it runs on as the job service's reason for a refusal.
pub fn launch_frozen(job: i64, agent: Option<&str>, pipeline: &Pipeline) -> Value {
  launch_frozen_without(job, agent, pipeline, &[])
}

// The same, the label keys in `loosened` left out: the keys a move of a stage's seat writes while the lease lets
// them go.
fn launch_frozen_without(job: i64, agent: Option<&str>, pipeline: &Pipeline, loosened: &[String]) -> Value {
  let runs_on =
    agent.map_or_else(|| "the agent its first stage took".to_owned(), |agent| format!("the agent {agent}"));
  let mut labels: Vec<String> = [AGENT_LABEL, ROLE_LABEL, MODEL_LABEL, REPOSITORIES_LABEL, PLAN_LABEL]
    .iter()
    .map(|label| (*label).to_owned())
    .collect();

  // Every stage's labels are what the launch read, so a change of one reaches the item's next launch
  // (docs/repositories.md, 「An agent an item names」).
  for node in &pipeline.node {
    labels.push(agency_server::repositories::stage_agent_label(&node.key));
    labels.push(agency_server::repositories::stage_model_label(&node.key));
  }

  labels.retain(|label| !loosened.contains(label));

  json!({
    "fields": LAUNCH_FIELDS,
    "labels": labels,
    "reason": format!(
      "job {job} runs on {runs_on} with what its launch read for every stage; the owner moves a stage's seat through agency's job move, and any other change reaches the item's next launch once the job has stopped"
    ),
  })
}

/// One stage's seat labels written on a running job's item, for the owner's move of that stage's seat: the lease
/// lets those label keys go for the write and holds them fixed again once it has been made, so a move is the one
/// change a lease's launch reading admits. `labels` are merged as the job service merges them, a key given `None`
/// taken off. False where the deployment names no job service and nothing was written; an error is the job
/// service's own refusal or failure, and nothing stands changed.
pub async fn move_stage_labels(
  vars: &BTreeMap<String, String>,
  job: i64,
  item: i64,
  lease: i64,
  agent: Option<&str>,
  pipeline: &Pipeline,
  labels: &[(String, Option<String>)],
) -> Result<bool, String> {
  let Some(found) = JobService::of(vars) else {
    return Ok(false);
  };
  let service = Service { jobs: &found };
  let loosened: Vec<String> = labels.iter().map(|(key, _)| key.clone()).collect();
  let merge: Vec<(&str, Option<&str>)> =
    labels.iter().map(|(key, value)| (key.as_str(), value.as_deref())).collect();

  service.renew(lease, &launch_frozen_without(job, agent, pipeline, &loosened)).await?;

  let written = found.merge_labels(&[item], &merge).await;

  // The hold is put back whether the write was made or not; a lease that could not be asked is held again by the
  // next pass, which renews every running job's lease with what its launch read.
  if let Err(why) = service.renew(lease, &launch_frozen(job, agent, pipeline)).await {
    eprintln!("job {job}: its launch's labels were not held fixed again on lease {lease}: {why}");
  }

  written.map(|()| true)
}

/// A launched job's lease set to hold fixed what its launch read, at once rather than at the next pass. A lease the
/// job service could not be asked to hold is said in the log, and the next pass asks again.
pub async fn hold_launch(
  vars: &BTreeMap<String, String>,
  job: i64,
  lease: i64,
  agent: Option<&str>,
  pipeline: &Pipeline,
) {
  let Some(jobs) = JobService::of(vars) else {
    return;
  };
  let service = Service { jobs: &jobs };

  match service.renew(lease, &launch_frozen(job, agent, pipeline)).await {
    Ok(true) => {}
    Ok(false) => eprintln!("job {job}: its lease {lease} was gone as its launch was held fixed"),
    Err(why) => eprintln!("job {job}: what its launch read was not held fixed on lease {lease}: {why}"),
  }
}

/// The settings rows, one a running job by its id, of the state its item was told to have moved to.
pub const MOVED_TOLD_PREFIX: &str = "job_moved_told:";
/// The settings rows, one an ended job by its id, of its item's close: the moment a pass first found the
/// lease still standing.
pub const CLOSE_PREFIX: &str = "job_close_mark:";
/// The prefix of the key an ended job's unclosed item is owed under, the item's number after it; the row is
/// marked with the lease it was told for.
pub const CLOSE_OWED: &str = "job-awaits-close:";

/// What a pass did with one running job's lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kept {
  /// The lease stood and was renewed.
  Renewed,
  /// The lease had run out and the item was leased again, under this id.
  Taken(i64),
  /// An ended job's lease the service holds no more: the item's close ended it, or it was given back.
  Closed,
  /// An ended job's lease given back, the run that carried its item's commit having ended without going live.
  Returned,
  /// An ended job's kept lease let go untouched, a later job of its item existing.
  Superseded,
  /// Neither: the item is another holder's or no longer open, or the job service could not be asked; why.
  Left(String),
}

// What the lease pass works each row with.
struct Leasing<'a> {
  db: &'a DatabaseConnection,
  jobs: &'a JobService,
  service: &'a Service<'a>,
  tells: &'a Tells<'a>,
  home: &'a Path,
}

// The lease an ended job kept for its close: let go where a later job of the item holds it now, given back where the
// deployment failed, else renewed until the close.
async fn ended_lease(
  leasing: &Leasing<'_>,
  id: i64,
  item: i64,
  lease: i64,
  checkouts: &mut Option<BTreeMap<String, PathBuf>>,
) -> Result<Kept, Refusal> {
  let &Leasing {
    db,
    jobs,
    service,
    tells,
    home,
  } = leasing;

  let failed = tells.deploy_failed(item, checkouts, home).await;

  // Asked right before the lease is touched: a job may have been launched since the pass read its rows.
  if job_rows::let_lease_go_if_superseded(db, id).await? {
    println!("job {id}: a later job of item #{item} holds lease {lease} now");
    return Ok(Kept::Superseded);
  }

  Ok(if failed {
    match service.give_back(lease).await {
      Ok(()) => {
        run(db, r#"UPDATE "jobs" SET "lease_kept" = false WHERE "id" = $1"#, vec![id.into()]).await?;
        println!("job {id}: the deployment of item #{item}'s commit failed, its lease {lease} given back");

        // Written once the lease has ended, which holds nothing of the item any more.
        let reason = [(WAIT_REASON_LABEL, Some(REASON_DEPLOY_FAILED))];

        if let Err(why) = jobs.merge_labels(&[item], &reason).await {
          eprintln!("job {id}: its item #{item} was not told why it waits: {why}");
        }

        Kept::Returned
      }
      Err(why) => {
        eprintln!("job {id}: the lease {lease} on item #{item} was not given back: {why}");
        Kept::Left(why)
      }
    }
  } else {
    // An ended job runs on nothing its item's next launch could change.
    match service.renew(lease, &Value::Null).await {
      Ok(true) => {
        tells.unclosed(id, item, lease).await;
        Kept::Renewed
      }
      Ok(false) => {
        run(db, r#"UPDATE "jobs" SET "lease_kept" = false WHERE "id" = $1"#, vec![id.into()]).await?;
        println!("job {id}: the lease {lease} on item #{item} has ended with the item's close");
        Kept::Closed
      }
      Err(why) => {
        eprintln!(
          "job {id}: the lease {lease} on item #{item}, kept for its close, was not renewed: {why}"
        );
        Kept::Left(why)
      }
    }
  })
}

// A running job's row as the lease pass read it.
struct Running<'a> {
  id: i64,
  item: i64,
  lease: i64,
  holder: &'a str,
  worker: &'a str,
  agent: Option<&'a str>,
  nodes: Result<Option<String>, String>,
}

// A running job's lease renewed, or taken again where it had run out.
async fn running_lease(leasing: &Leasing<'_>, row: Running<'_>) -> Result<Kept, Refusal> {
  let &Leasing {
    db, service, tells, ..
  } = leasing;
  let Running {
    id,
    item,
    lease,
    holder,
    worker,
    agent,
    nodes,
  } = row;

  let pipeline = nodes.and_then(crate::job_review::pipeline_kept).unwrap_or_else(|why| {
    eprintln!("job {id}: its lease holds the labels of the policy's pipeline: {why}");

    crate::pipeline_graph::of(None)
  });
  let frozen = launch_frozen(id, agent, &pipeline);

  Ok(match service.renew(lease, &frozen).await {
    Ok(true) => Kept::Renewed,
    Ok(false) => match service.take(item, holder, &frozen).await {
      Ok(Took::Leased(taken)) => {
        run(
          db,
          r#"UPDATE "jobs" SET "lease_id" = $1 WHERE "id" = $2"#,
          vec![taken.into(), id.into()],
        )
        .await?;
        println!("job {id}: the lease on item #{item} had run out, taken again as lease {taken}");
        Kept::Taken(taken)
      }
      Ok(Took::Moved(held)) => {
        let why = format!("the item is {}, so it is left as it stands", job_notices::moved_state(&held));

        eprintln!("job {id}: the lease on item #{item} had run out and was not taken again: {why}");
        tells.moved(id, worker, &held).await;
        Kept::Left(why)
      }
      Err(why) => {
        eprintln!("job {id}: the lease on item #{item} had run out and was not taken again: {why}");
        Kept::Left(why)
      }
    },
    Err(why) => {
      eprintln!("job {id}: the lease {lease} on item #{item} was not renewed: {why}");
      Kept::Left(why)
    }
  })
}

/// One pass over the running jobs, each one's lease renewed or taken again, and the ended jobs whose lease
/// stands for the item's close, each one's renewed, given back where its commit's run failed, or let go once the
/// service holds it no more or a later job of its item exists. Deploy records are read under `home`. Answers each job with what was done; nothing
/// where the deployment names no job service.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  home: &Path,
) -> Result<Vec<(i64, Kept)>, Refusal> {
  let Some(jobs) = JobService::of(vars) else {
    return Ok(vec![]);
  };
  let rows = all(
    db,
    r#"SELECT "id", "item_id", "lease_id", "holder_name", "worker_name", "state", "item_agent", "review_nodes"
       FROM "jobs"
       WHERE "state" IN ('starting', 'running', 'reviewing') OR ("state" = 'ended' AND "lease_kept") ORDER BY "id""#,
    vec![],
  )
  .await?;
  let service = Service { jobs: &jobs };
  let tells = Tells {
    db,
    vars,
    service: jobs.clone(),
    receiver: Receiver::of(vars).is_some(),
  };
  let mut kept = vec![];
  let mut running = BTreeSet::new();
  let mut ended = BTreeSet::new();
  let mut unclosed = BTreeSet::new();
  let mut checkouts = None;
  let leasing = Leasing {
    db,
    jobs: &jobs,
    service: &service,
    tells: &tells,
    home,
  };

  for row in rows {
    let (Ok(id), Ok(item), Ok(lease), Ok(holder), Ok(worker), Ok(state)) = (
      row.try_get::<i64>("", "id"),
      row.try_get::<i64>("", "item_id"),
      row.try_get::<i64>("", "lease_id"),
      row.try_get::<String>("", "holder_name"),
      row.try_get::<String>("", "worker_name"),
      row.try_get::<String>("", "state"),
    ) else {
      continue;
    };
    let agent = row.try_get::<Option<String>>("", "item_agent").ok().flatten();

    if item <= 0 {
      continue;
    }

    if state == "ended" {
      let done = ended_lease(&leasing, id, item, lease, &mut checkouts).await?;

      // A lease that ended lets its close mark go with this pass; one not read keeps its item owed as it stood.
      if !matches!(done, Kept::Closed | Kept::Returned | Kept::Superseded) {
        ended.insert(id);
        unclosed.insert(item);
      }

      kept.push((id, done));
      continue;
    }

    running.insert(id);

    let nodes = row.try_get("", "review_nodes").map_err(|why| why.to_string());
    let row = Running {
      id,
      item,
      lease,
      holder: &holder,
      worker: &worker,
      agent: agent.as_deref(),
      nodes,
    };
    let done = running_lease(&leasing, row).await?;

    kept.push((id, done));
  }

  tells.let_go(&running, &ended, &unclosed).await;

  Ok(kept)
}

// What became of a lease asked again: taken, under its id, or not, the item having moved, as it stands.
enum Took {
  Leased(i64),
  Moved(Value),
}

// The job service as the pass reaches it.
struct Service<'a> {
  jobs: &'a JobService,
}

impl Service<'_> {
  // Whether the lease stood and was renewed, holding `frozen` fixed; false where the service holds it no more.
  async fn renew(&self, lease: i64, frozen: &Value) -> Result<bool, String> {
    if lease <= 0 {
      return Ok(false);
    }

    let answer = self
      .jobs
      .send(
        self
          .jobs
          .request(reqwest::Method::PATCH, &format!("/leases/{lease}"))
          .json(&json!({ "ttlMs": JOB_LEASES.ttl_ms, "frozen": frozen })),
      )
      .await
      .map_err(|why| why.to_string())?;

    match answer.status() {
      status if status.is_success() => Ok(true),
      StatusCode::GONE | StatusCode::NOT_FOUND => Ok(false),
      status => Err(format!("the job service answered {status}")),
    }
  }

  // The lease given back, so its item is open again; one already gone is no failure.
  async fn give_back(&self, lease: i64) -> Result<(), String> {
    let answer = self
      .jobs
      .send(self.jobs.request(reqwest::Method::DELETE, &format!("/leases/{lease}")))
      .await
      .map_err(|why| why.to_string())?;

    match answer.status() {
      status if status.is_success() => Ok(()),
      StatusCode::GONE | StatusCode::NOT_FOUND => Ok(()),
      status => Err(format!("the job service answered {status}")),
    }
  }

  // The item leased again for the job's holder and worker, holding `frozen` fixed, where it is open: the new lease's
  // id; the item as it stands where it is no longer open, or another holder took it first.
  async fn take(&self, item: i64, holder: &str, frozen: &Value) -> Result<Took, String> {
    let read = self
      .jobs
      .send(self.jobs.request(reqwest::Method::GET, &format!("/items/{item}")))
      .await
      .map_err(|why| why.to_string())?;

    if !read.status().is_success() {
      return Err(format!("the item could not be read: {}", read.status()));
    }

    let held: Value = read.json().await.map_err(|why| why.to_string())?;

    if held["state"].as_str() != Some("open") {
      return Ok(Took::Moved(held));
    }

    let mut asked = json!({
      "queueName": held["queueName"],
      "itemId": item,
      "holderName": holder,
      "ttlMs": JOB_LEASES.ttl_ms,
      "frozen": frozen,
    });

    // An item with an assignee is taken only by a lease naming that assignee.
    if held["assigneeName"].as_str().is_some_and(|assignee| !assignee.is_empty()) {
      asked["assigneeName"] = held["assigneeName"].clone();
    }

    let answer = self
      .jobs
      .send(self.jobs.request(reqwest::Method::POST, "/leases").json(&asked))
      .await
      .map_err(|why| why.to_string())?;
    let status = answer.status();
    let taken: Value = answer.json().await.unwrap_or(Value::Null);

    match taken["id"].as_i64() {
      Some(lease) if status.is_success() => Ok(Took::Leased(lease)),
      // Another holder took the item first: it is leased, but not to this job.
      _ if status == StatusCode::CONFLICT => {
        let mut moved = held;

        moved["state"] = json!("leased");
        Ok(Took::Moved(moved))
      }
      _ => Err(format!("the job service answered {status} to the lease: {}", taken["error"])),
    }
  }
}

// What the pass tells an item's orderer, and the marks it keeps so each is told once.
struct Tells<'a> {
  db: &'a DatabaseConnection,
  vars: &'a BTreeMap<String, String>,
  service: JobService,
  /// Whether the deployment names a receiver: where it names none, nothing is told.
  receiver: bool,
}

impl Tells<'_> {
  async fn mark(&self, key: &str) -> Option<String> {
    settings::get(self.db, key).await.ok().flatten()
  }

  async fn set(&self, key: &str, value: &str) {
    if let Err(why) = settings::set(self.db, key, value).await {
      eprintln!("jobs' leases: the mark {key} was not kept: {}", why.detail);
    }
  }

  // An item that moved under a running job, owed to its orderer once for that job and that state, and for a
  // merge to the carrying item's orderer too where it answers another room, under a key of that room's.
  async fn moved(&self, job: i64, worker: &str, item: &Value) {
    if !self.receiver {
      return;
    }

    let key = format!("{MOVED_TOLD_PREFIX}{job}");
    let state = job_notices::moved_state(item);

    if self.mark(&key).await.as_deref() == Some(state.as_str()) {
      return;
    }

    let owed = async {
      let orderer = self.service.orderer_of(item).await?;
      let notice = Notice::instruction(job_notices::moved(item, job, worker, &orderer), Keep::Once);

      outbox::owe(self.db, self.vars, notice).await?;

      if let Some(into) = item["mergedInto"].as_i64() {
        let (_, carrying) = self.service.orderer_of_id(into).await?;

        if carrying.room != orderer.room {
          let notice = Notice::instruction(job_notices::moved(item, job, worker, &carrying), Keep::Once);
          let key =
            format!("{}@{}", notice.key, carrying.room.map_or("owner".to_owned(), |room| room.to_string()));

          outbox::owe(self.db, self.vars, notice.keyed(key)).await?;
        }
      }

      Ok::<_, String>(())
    };

    match owed.await {
      Ok(()) => {
        self.set(&key, &state).await;
        println!("job {job}: its item moved to {state} under it, owed to its orderer");
      }
      Err(why) => eprintln!("job {job}: its item's move was not owed: {why}"),
    }
  }

  // Whether the item still stands leased behind a deployment that failed. The checkouts are read once a pass, at
  // the first item whose commit waits; an item that cannot be read keeps its lease.
  async fn deploy_failed(
    &self,
    item: i64,
    checkouts: &mut Option<BTreeMap<String, PathBuf>>,
    home: &Path,
  ) -> bool {
    let read = match self.service.item(item).await {
      Ok(Some(read)) if read["state"] == "leased" && merged_awaiting_deploy(&read) => read,
      Ok(_) => return false,
      Err(why) => {
        eprintln!("jobs' leases: item #{item} was not read for its deployment: {why}");
        return false;
      }
    };

    if checkouts.is_none() {
      *checkouts = Some(local_checkouts(self.db).await);
    }

    match checkouts {
      Some(checkouts) => deploy_failed(checkouts, home, &read).await,
      None => false,
    }
  }

  // An ended job's item still leased: marked with the moment of the first pass that finds it so, and read at each
  // pass after it. An item whose commit waits for its repository's batch deployment is told by the notice of that
  // commit, so a notice of it told before is let go and its mark is renewed, which counts the wait from the moment
  // the commit goes live; any other is owed to its orderer once for the lease and kept, once the mark is
  // `close_wait_seconds` old.
  async fn unclosed(&self, job: i64, item: i64, lease: i64) {
    if !self.receiver {
      return;
    }

    let key = format!("{CLOSE_PREFIX}{job}");

    let now = agency_server::now_ms();
    let Some(since) = self.mark(&key).await.and_then(|mark| mark.parse::<i64>().ok()) else {
      self.set(&key, &now.to_string()).await;
      return;
    };

    let owed_key = format!("{CLOSE_OWED}{item}");
    let lease_mark = lease.to_string();
    let told = async {
      let owed = outbox::owed(self.db, &owed_key).await?.remove("");
      // An item the service holds no longer has nobody to tell.
      let Some(read) = self.service.item(item).await? else {
        if let Some(owed) = owed {
          outbox::let_go_as_read(self.db, self.vars, &owed_key, &owed).await?;
        }

        return Ok(false);
      };

      // An item whose notices are switched off is told no more of its close (docs/agent-control.md, 「An item's
      // notices switched off」), as one whose commit waits for its deployment is not.
      if merged_awaiting_deploy(&read) || crate::watches::queue_idle::notices_off(&read) {
        if let Some(owed) = owed {
          outbox::let_go_as_read(self.db, self.vars, &owed_key, &owed).await?;
        }

        if merged_awaiting_deploy(&read) {
          self.set(&key, &now.to_string()).await;
        }

        return Ok(false);
      }

      if now - since < i64::try_from(JOB_NOTICES.close_wait_seconds * 1000).unwrap_or(i64::MAX) {
        return Ok(false);
      }

      if owed.is_some_and(|owed| owed.mark == lease_mark) {
        return Ok(false);
      }

      let orderer = self.service.orderer_of(&read).await?;
      let notice = Notice::instruction(job_notices::awaits_close(item, lease, &orderer), Keep::Kept);

      outbox::owe(self.db, self.vars, notice.marked(lease_mark)).await?;

      Ok::<_, String>(true)
    };

    match told.await {
      Ok(true) => println!("job {job}: item #{item} still leased after its end, owed to its orderer"),
      Ok(false) => {}
      Err(why) => eprintln!("job {job}: item #{item} awaiting its close was not owed: {why}"),
    }
  }

  // The marks of jobs that moved on let go: a moved item's once its job no longer runs, a close's once its job's
  // lease is no longer kept, and with it the notice of its item, where no other ended job keeps that item's
  // lease.
  async fn let_go(&self, running: &BTreeSet<i64>, ended: &BTreeSet<i64>, unclosed: &BTreeSet<i64>) {
    match outbox::owed(self.db, CLOSE_OWED).await {
      Ok(owed) => {
        for (item, row) in owed {
          if item.parse::<i64>().is_ok_and(|item| unclosed.contains(&item)) {
            continue;
          }

          let key = format!("{CLOSE_OWED}{item}");

          if let Err(why) = outbox::let_go_as_read(self.db, self.vars, &key, &row).await {
            eprintln!("jobs' leases: the notice {key} was not let go: {why}");
          }
        }
      }
      Err(why) => eprintln!("jobs' leases: the notices of unclosed items were not read: {why}"),
    }

    for (prefix, standing) in [(MOVED_TOLD_PREFIX, running), (CLOSE_PREFIX, ended)] {
      let Ok(marked) = settings::numbered(self.db, prefix).await else { continue };

      for job in marked.into_iter().filter(|job| !standing.contains(job)) {
        if let Err(why) = settings::forget(self.db, &format!("{prefix}{job}")).await {
          eprintln!("jobs' leases: the mark {prefix}{job} was not let go: {}", why.detail);
        }
      }
    }
  }
}
