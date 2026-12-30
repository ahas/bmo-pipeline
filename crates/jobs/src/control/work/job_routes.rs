use super::assignments::{checkouts_named, name_repositories, release, standing_checkout};
use super::carrying::{is_carrying, moving};
use super::finish::job_handoff_noted;
use super::hold::stop_asked;
use super::reap::{STOPPED, ending};
use super::row::{JOB_COLUMNS, body, job, job_value, missing, page, publish};
use super::send_end::job_send_ended;
use crate::agency::RunStops;
use crate::job_waits;
use crate::seats;
use agency_server::control::{Call, Refused, Route, answer, bad, query_flag, query_number, query_text};
use agency_server::places::Ground;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use policy::job_handoff::JOB_HANDOFF;
use serde_json::{Value, json};
use server_base::now_ms;
use std::collections::BTreeSet;
use store::{all, one, run};

/// The jobs: recent, by room, by worker, by holder, running.
pub struct ListJobs;

impl Route for ListJobs {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let db = &call.ground().db;
    let asked = job_search(&call)?;
    // After a cursor the nearest jobs are the oldest of the newer ones, so they are read upward.
    let upward = asked.after.is_some();
    let sql = format!(
      r#"SELECT {JOB_COLUMNS} FROM "jobs"
         WHERE ($1::bigint IS NULL OR "id" > $1) AND ($2::bigint IS NULL OR "id" < $2)
           AND ($3::text IS NULL OR "worker_name" = $3) AND ($4::text IS NULL OR "holder_name" = $4)
           AND ($5::jsonb = '[]'::jsonb OR "state" IN (SELECT jsonb_array_elements_text($5::jsonb)))
           AND ($6::boolean IS NULL OR ("state" IN ('starting', 'running', 'reviewing')) = $6)
           AND ($7::bigint IS NULL OR "room_id" = $7) AND ($8::bigint IS NULL OR "item_id" = $8)
           AND ($10::jsonb IS NULL OR "worker_name" IN (SELECT jsonb_array_elements_text($10::jsonb)))
           AND ($11::text IS NULL OR "role" = $11)
         ORDER BY "id" {} LIMIT $9"#,
      if upward { "ASC" } else { "DESC" }
    );
    let states = serde_json::to_string(&asked.states).unwrap_or_else(|_| "[]".to_owned());
    let rows = all(
      db,
      &sql,
      vec![
        asked.after.into(),
        asked.before.into(),
        match asked.worker {
          Some(worker) => Some(standing_checkout(db, worker).await?),
          None => None,
        }
        .into(),
        asked.holder.into(),
        states.into(),
        asked.running.into(),
        asked.room.into(),
        asked.item.into(),
        ((asked.limit + 1) as i64).into(),
        checkouts_named(db, asked.repository.as_deref()).await?.into(),
        asked.role.into(),
      ],
    )
    .await?;
    let mut items: Vec<Value> = rows.iter().map(job_value).collect::<Result<_, _>>()?;
    let more = items.len() > asked.limit;

    name_repositories(db, &mut items).await?;

    items.truncate(asked.limit);

    if upward {
      items.reverse();
    }

    carry_waiting(call.ground(), &mut items).await;

    Ok(answer(StatusCode::OK, page(items, more)))
  }
}

/// Every name the jobs' list is asked by (docs/api.md, 「assignments and jobs」).
const JOB_FILTERS: [&str; 11] = [
  "running",
  "itemId",
  "roomId",
  "repositoryName",
  "roleName",
  "workerName",
  "holderName",
  "state",
  "after",
  "before",
  "limit",
];

// What the jobs' list is narrowed by and where its page stands, as the query names it.
struct JobSearch {
  after: Option<i64>,
  before: Option<i64>,
  limit: usize,
  running: Option<bool>,
  states: Vec<String>,
  item: Option<i64>,
  room: Option<i64>,
  repository: Option<String>,
  worker: Option<String>,
  role: Option<String>,
  holder: Option<String>,
}

fn job_search(call: &Call) -> Result<JobSearch, Refused> {
  if let Some(name) = call.query_names().into_iter().find(|name| !JOB_FILTERS.contains(&name.as_str())) {
    return Err(bad(format!("the jobs are not narrowed by {name}")));
  }

  let running = query_flag(call, "running")?;
  let limit = match query_number(call, "limit")? {
    Some(limit) if limit < 1 => return Err(bad("limit is a whole number of at least 1")),
    Some(limit) => usize::try_from(limit).unwrap_or(500).min(500),
    None => 50,
  };

  Ok(JobSearch {
    after: query_number(call, "after")?,
    before: query_number(call, "before")?,
    limit,
    running,
    states: query_text(call, "state")
      .map(|states| {
        states
          .split(',')
          .map(str::trim)
          .filter(|state| !state.is_empty())
          .map(str::to_owned)
          .collect()
      })
      .unwrap_or_default(),
    item: query_number(call, "itemId")?,
    room: query_number(call, "roomId")?,
    repository: query_text(call, "repositoryName"),
    worker: query_text(call, "workerName"),
    role: query_text(call, "roleName"),
    holder: query_text(call, "holderName"),
  })
}

agency_server::moved!(ListJobs {
  id: "listJobs",
  summary: "Jobs newest first: by state or running, by item, room, repository, checkout, role or holder.",
  params: [
    Param {
      name: "running",
      place: "query",
      required: false,
      kind: "boolean",
      description: "true the jobs starting or running, false every other",
    },
    Param {
      name: "itemId",
      place: "query",
      required: false,
      kind: "integer",
      description: "",
    },
    ROOM_ID_IN_QUERY,
    REPOSITORY_NAME_IN_QUERY,
    Param {
      name: "workerName",
      place: "query",
      required: false,
      kind: "string",
      description: "one checkout: the jobs in it alone",
    },
    Param {
      name: "roleName",
      place: "query",
      required: false,
      kind: "string",
      description: "the role the jobs run as",
    },
    HOLDER_NAME_IN_QUERY,
    Param {
      name: "state",
      place: "query",
      required: false,
      kind: "string",
      description: "one state, or several comma-separated",
    },
    Param {
      name: "after",
      place: "query",
      required: false,
      kind: "integer",
      description: "a job's id: the jobs after it, nearest to it",
    },
    Param {
      name: "before",
      place: "query",
      required: false,
      kind: "integer",
      description: "a job's id: the jobs before it",
    },
    Param {
      name: "limit",
      place: "query",
      required: false,
      kind: "integer",
      description: "how many jobs a page holds: 50 where none is named, at most 500",
    },
  ],
  answers: [200: JobPage],
  codes: ["bad-request"],
});

/// One job and the tokens its model has spent.
pub struct ReadJob;

impl Route for ReadJob {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let ground = call.ground();
    let mut member = job(&ground.db, id).await?.0;

    carry_waiting(ground, std::slice::from_mut(&mut member)).await;

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ReadJob {
  id: "readJobsByJobId",
  summary: "One job and what its send spent.",
  params: [JOB_ID_IN_PATH],
  answers: [200: Job],
  codes: ["not-found"],
});

/// Whether this process carries a send of the job now: what a server standing apart from the pipeline asks before
/// it closes an ended job's open run as cut.
pub struct ReadJobCarried;

impl Route for ReadJobCarried {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}/carried";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let carried = bmo_agency_client::JobCarried {
      carried: is_carrying(id),
    };

    Ok(answer(StatusCode::OK, serde_json::json!(carried)))
  }
}

agency_server::moved!(ReadJobCarried {
  id: "getJobCarried",
  summary: "Whether the job pipeline carries a send of the job now.",
  params: [JOB_ID_IN_PATH],
  answers: [200: JobCarried],
  codes: ["bad-request"],
});

/// What each job of `members` waits on, filled in as `jobWaiting` (docs/api.md, 「assignments and jobs」). The
/// rows are read in one query and every agent's background record once, so a page of the list costs one read of
/// each and not one per row.
pub(crate) async fn carry_waiting(ground: &Ground, members: &mut [Value]) {
  let ids: Vec<i64> = members.iter().filter_map(|member| member["id"].as_i64()).collect();
  // A wait the reading did not reach says nothing rather than refusing the page: the jobs stand on it either
  // way, and a consumer that needs a wait reads the answer again.
  let marks = job_waits::marks(&ground.db, &ids).await.unwrap_or_default();

  job_waits::carry(&marks, members);

  // The two marks of a job that makes no progress: its send standing still, and its check failing again over
  // checkouts nobody changed, each with its moment (docs/api.md, 「assignments and jobs」).
  let held = crate::job_checks::Marks::read(&ground.db).await;

  for member in members.iter_mut() {
    let live = matches!(member["state"].as_str(), Some("starting" | "running" | "reviewing"));
    let (stalled, looping) = match live {
      true => held.carried(member["itemId"].as_i64().unwrap_or_default()),
      false => (Value::Null, Value::Null),
    };

    member["jobStalled"] = stalled;
    member["jobLooping"] = looping;
  }
}

// How often a stop looks again whether the job's send has ended.
const STOP_LOOK: std::time::Duration = std::time::Duration::from_millis(250);

/// A job stopped by asking its send to end (docs/api.md, 「assignments and jobs」): the reason kept as its stop
/// mark and its run cancelled, then waited on, however long the send's own ending takes, until the send's
/// end has written the job stopped with that reason. A job no send carries is written stopped at once, as is one
/// whose send stops being carried with the job's end unwritten.
pub async fn stop_job(ground: &Ground, stops: &RunStops, id: i64, reason: &str) -> Result<Value, Refused> {
  let db = &ground.db;
  let (member, _) = job(db, id).await?;
  let state = member["state"].as_str().unwrap_or_default();

  if !matches!(state, "starting" | "running" | "reviewing") {
    return Err(Refused::new(StatusCode::CONFLICT, format!("job {id} is {state}")));
  }

  let run_name = member["runName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned);
  let kept = match &run_name {
    Some(name) => agency_server::run_pickup::kept(db, name).await,
    None => false,
  };

  {
    // Never between a send's end reading the stop mark and clearing it, which would drop this stop unread.
    let _turn = moving(id).lock_owned().await;

    agency_server::queue::stops::mark_job_stopped(db, id, reason).await?;

    if let Some(name) = &run_name {
      stops.cancel(name).await?;
    }
  }

  let mut branches = BTreeSet::new();

  cancel_branches(db, stops, id, &mut branches).await?;

  if is_carrying(id) || kept || !branches.is_empty() {
    // The send has ended once the job's end is written and nothing carries or keeps the send any more, so
    // the worker reads idle by the time the stop answers.
    loop {
      // A job that forked while it was being stopped names branches the first pass did not.
      cancel_branches(db, stops, id, &mut branches).await?;

      let mut held = false;

      for name in run_name.iter().chain(&branches) {
        held = held || agency_server::run_pickup::kept(db, name).await;
      }

      held = held || is_carrying(id);

      // Read after what holds the send, so an end written as it was let go is seen.
      let (mut member, _) = job(db, id).await?;

      if !held {
        // Nothing is left to write the end of a job still live, which is written stopped below.
        if matches!(member["state"].as_str(), Some("starting" | "running" | "reviewing")) {
          break;
        }

        for name in run_name.iter().chain(&branches) {
          let _ = agency_server::queue::cancels::take_back(db, name).await;
        }

        carry_waiting(ground, std::slice::from_mut(&mut member)).await;

        return Ok(member);
      }

      tokio::time::sleep(STOP_LOOK).await;
    }
  }

  // No send carries it: the stop is written here, as the send's end would have written it, its run log
  // standing for the handoff of a session no send holds.
  println!("job {id}: stop consumed: no send carried it: {}", reason.trim());
  job_handoff_noted(
    ground,
    id,
    &crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.stopped_idle).await,
  )
  .await;
  let _ = agency_server::queue::stops::clear_job_stop(db, id).await;
  let now = now_ms();

  run(
    db,
    r#"UPDATE "jobs" SET "state" = 'stopped', "outcome" = 'stopped', "report" = $1, "ended_at" = $2
       WHERE "id" = $3 AND "state" IN ('starting', 'running', 'reviewing')"#,
    vec![reason.into(), now.into(), id.into()],
  )
  .await?;
  seats::of(ground).job_ended(id, &format!("stopped: {reason}")).await;
  release(db, member["assignmentId"].as_i64().unwrap_or_default()).await?;

  for name in run_name.iter().chain(&branches) {
    let _ = agency_server::queue::cancels::take_back(db, name).await;
  }

  let (member, _) = job(db, id).await?;

  crate::job_end::delivered(ground, &member).await;
  publish(ground, "job.changed", member.clone());

  let mut member = member;

  carry_waiting(ground, std::slice::from_mut(&mut member)).await;

  Ok(member)
}

// The runs of the branches the job waits on cancelled, each once: `cancelled` holds those already asked.
async fn cancel_branches(
  db: &sea_orm::DatabaseConnection,
  stops: &RunStops,
  id: i64,
  cancelled: &mut BTreeSet<String>,
) -> Result<(), Refused> {
  let runs = crate::job_branches::runs(db, id).await.map_err(Refused::failed)?;

  for run in runs {
    if !cancelled.contains(&run) {
      stops.cancel(&run).await?;
      cancelled.insert(run);
    }
  }

  Ok(())
}

/// A job's stage moved to another seat while its send is carried: the sentence kept as the job's move mark and its
/// run cancelled, with no wait on the send's own ending. What the cut send did is dropped and the same stage is
/// handed back on the new seat from the words the send went out with (docs/job-review.md, 「A stage moved to
/// another seat」). Answers whether a send was asked; false where nothing carries the job, whose next send then goes
/// out on the new seat as it is.
pub async fn move_send(ground: &Ground, stops: &RunStops, id: i64, why: &str) -> Result<bool, Refused> {
  let db = &ground.db;
  let (member, _) = job(db, id).await?;
  let run_name = member["runName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned);
  let kept = match &run_name {
    Some(name) => agency_server::run_pickup::kept(db, name).await,
    None => false,
  };

  if !is_carrying(id) && !kept {
    return Ok(false);
  }

  let _turn = moving(id).lock_owned().await;

  agency_server::queue::stops::mark_job_moved(db, id, why).await?;

  if let Some(name) = &run_name {
    stops.cancel(name).await?;
  }

  Ok(true)
}

/// A move asked while the job waited to take its seat or checkout again cut no send: the mark and the cancel
/// `move_send` raised are withdrawn, or the next send's run name would be refused. A stop's cancel is left standing.
pub(crate) async fn withdraw_move(ground: &Ground, id: i64) {
  let db = &ground.db;
  let _turn = moving(id).lock_owned().await;
  let moved = agency_server::queue::stops::job_move_reason(db, id).await.ok().flatten().is_some();

  if !moved || stop_asked(ground, id).await {
    return;
  }

  if let Ok((member, _)) = job(db, id).await
    && let Some(name) = member["runName"].as_str().filter(|name| !name.is_empty())
    && let Err(why) = agency_server::queue::cancels::take_back(db, name).await
  {
    eprintln!("job {id}: the cancel of its run was not taken back: {}", why.detail);
  }

  if let Err(why) = agency_server::queue::stops::clear_job_move(db, id).await {
    eprintln!("job {id}: the mark of its stage's move was not cleared: {}", why.detail);
  }
}

/// A head pane that died: every job its worker is running ends failed with the pane's exit code and last
/// stderr line as its report; its lease is given back by the ordinary end.
pub async fn pane_died(ground: &Ground, worker: &str, code: i32, last: &str) -> Result<Vec<i64>, String> {
  let rows = all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "worker_name" = $1 AND "state" IN ('starting', 'running') ORDER BY "id""#,
    vec![worker.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let mut ended = vec![];
  let reason = format!(
    "The pane for {worker} died with exit code {code}. Its last stderr line: {}",
    if last.trim().is_empty() { "none" } else { last.trim() }
  );

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };

    job_send_ended(ground, id, agent_session::SendEnd::failed("pane-death", &reason, None)).await;
    ended.push(id);
  }

  Ok(ended)
}

/// A pane's death told to agency: the worker, its exit code and the last line it wrote on stderr.
pub struct PaneDeath;

impl Route for PaneDeath {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/pane-deaths";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let key = call.query("agent").unwrap_or_default();
    let code: i32 = call
      .query("code")
      .unwrap_or_default()
      .parse()
      .map_err(|_| bad("code is a whole number"))?;
    let last = call.query("last").unwrap_or_default();

    if key.trim().is_empty() {
      return Err(bad("agent is required"));
    }

    // Only a checkout's head stands where a job runs; a supervisor's head of the same name ends no job of it.
    let Some(worker) = agency_server::places::checkout_of_key(&key) else {
      return Ok(answer(StatusCode::ACCEPTED, json!({ "jobs": [] })));
    };

    match pane_died(call.ground(), worker, code, &last).await {
      Ok(jobs) => Ok(answer(StatusCode::ACCEPTED, json!({ "jobs": jobs }))),
      Err(why) => Err(Refused::failed(why)),
    }
  }
}

agency_server::moved!(PaneDeath {
  id: "tellPaneDeath",
  tag: "jobs",
  summary: "A head pane died: every job its worker is running ends failed with the exit code and last stderr line as its report.",
  params: [
    Param {
      name: "agent",
      place: "query",
      required: true,
      kind: "string",
      description: "",
    },
    Param {
      name: "code",
      place: "query",
      required: true,
      kind: "integer",
      description: "",
    },
    Param {
      name: "last",
      place: "query",
      required: false,
      kind: "string",
      description: "",
    },
  ],
  answers: [202],
  codes: ["bad-request"],
});

/// End a job with its outcome, or stop it, its send asked to end first.
pub struct ChangeJob;

impl Route for ChangeJob {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/jobs/{jobId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let asked = body(&mut call).await?;
    let db = &call.ground().db;
    let now = now_ms();
    let (member, _) = job(db, id).await?;
    let state = member["state"].as_str().unwrap_or_default();
    if state == "ended" || state == "stopped" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("job {id} is {state}")));
    }

    let wanted = asked
      .get("state")
      .and_then(Value::as_str)
      .map(|state| match state {
        "ended" => Ok("ended"),
        "stopped" => Ok("stopped"),
        other => Err(bad(format!("a job ends or stops, not {other}"))),
      })
      .transpose()?
      .unwrap_or("ended");
    let outcome = asked.get("outcome").and_then(Value::as_str).map(str::to_owned);
    let report = asked.get("report").and_then(Value::as_str).map(str::to_owned);

    if wanted == "stopped" {
      let reason = report.unwrap_or_else(|| STOPPED.to_owned());

      let stops = RunStops::of_call(&call);

      return Ok(answer(StatusCode::OK, stop_job(call.ground(), &stops, id, &reason).await?));
    }

    run(
      db,
      r#"UPDATE "jobs" SET "state" = $1, "outcome" = COALESCE($2, "outcome"),
              "report" = COALESCE($3, "report"), "ended_at" = $4 WHERE "id" = $5"#,
      vec![wanted.into(), outcome.clone().into(), report.into(), now.into(), id.into()],
    )
    .await?;
    seats::of(call.ground()).job_ended(id, &ending(wanted, outcome.as_deref())).await;
    let assignment_id = member["assignmentId"].as_i64().unwrap_or_default();

    if let Err(why) = release(db, assignment_id).await {
      eprintln!("job {id}: its assignment {assignment_id} was not released: {}", why.error);
    }

    let (member, _) = job(db, id).await?;

    crate::job_end::delivered(call.ground(), &member).await;
    publish(
      call.ground(),
      if wanted == "ended" { "job.ended" } else { "job.changed" },
      member.clone(),
    );

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ChangeJob {
  id: "changeJobsByJobId",
  summary: "End a job with its outcome, or stop it, its send asked to end first and the job answered once that send has ended, however long that takes; its assignment is released, and the harness gives the lease back or closes the item in the job service.",
  params: [JOB_ID_IN_PATH],
  body: JobChange,
  answers: [200: Job],
  codes: ["bad-request", "not-found", "conflict"],
});

/// The prompt a job was launched with.
pub struct ReadJobPrompt;

impl Route for ReadJobPrompt {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}/prompt";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let row = one(
      &call.ground().db,
      r#"SELECT "prompt", "prompt_english" FROM "jobs" WHERE "id" = $1"#,
      vec![id.into()],
    )
    .await?
    .ok_or_else(|| missing(format!("job {id}")))?;

    Ok(answer(
      StatusCode::OK,
      json!({
        "jobId": id,
        "text": row.try_get::<String>("", "prompt")?,
        "english": row.try_get::<Option<String>>("", "prompt_english")?,
      }),
    ))
  }
}

agency_server::moved!(ReadJobPrompt {
  id: "listJobsPromptByJobId",
  summary: "The prompt the job was launched with, with its English where it was translated.",
  params: [JOB_ID_IN_PATH],
  answers: [200: JobPrompt],
  codes: ["not-found"],
});

// ---- session work and loads ----
