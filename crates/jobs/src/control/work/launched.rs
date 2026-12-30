use super::carry::{Branch, Carried, carry_job};
use super::carrying::kept_owed_words;
use super::hold::stop_asked;
use super::identity::{item_agent_of_job, orderer_of_job};
use super::prompt::{reading_reaches, referenced, under_title};
use super::row::{job, role_of_job};
use super::send_end::Ended;
use super::sessions::{OnSession, session_held};
use super::stages::{log_handoff_ahead, parted, stage_seat, stage_taken_of};
use crate::pipeline_graph;
use crate::seats;
use agency_server::now_ms;
use agency_server::places::Ground;
use agent_session::Sessions;
use policy::job_review::{Node, NodeKind};
use std::sync::Arc;
use store::run;

/// One send of a job carried on the sessions given, to the end it comes to: its first, launched with its kept
/// words or its composed prompt, or one its review asks for (docs/job-review.md, 「The sends the review asks
/// for」).
pub async fn launched<S: Sessions + Send + Sync>(
  ground: &Ground,
  sessions: Option<Arc<S>>,
  id: i64,
  send: Option<crate::job_review::ReviewSend>,
) -> Result<Option<Ended>, String> {
  // A tool node runs no send: its tool is called, with no seat or session settled, and what the tool wrote is the
  // stage's report. A stage sent out again after a restart calls its tool again.
  if let Some(node) = tool_node(ground, id).await? {
    return called_tool(ground, id, None, &node).await;
  }

  // A send of the review runs on the seat of the stage it works; the stage's agent and road are settled before
  // the send is carried (docs/repositories.md, 「An agent an item names」).
  let mut first_of_stage = false;

  if send.is_some() {
    if !stage_seat(ground, id).await? {
      return Ok(None);
    }

    // What the stage settled on is kept under its own number before its send goes out, so the read the send's
    // words are made from answers this stage with this seat. A record that cannot be read or written ends the
    // stage's send as an error naming the job.
    first_of_stage = stage_taken_of(ground, id).await?;
  }

  let (member, prompt) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let worker_name = member["workerName"].as_str().unwrap_or_default().to_owned();
  let holder = member["holderName"].as_str().unwrap_or_default().to_owned();
  // Who the job works for, whose brain its prompt reads and whose account its program acts as, is the supervisor
  // that ordered its item; its holder, whose seat and supply carry the run, is whoever launched it.
  let orderer = orderer_of_job(ground, id).await?;
  let item = member["itemId"].as_i64().unwrap_or_default();

  println!("job {id}: starting on worker {worker_name} for item {item}");

  let role = role_of_job(ground, id).await?;
  let room = member["roomId"].as_i64().unwrap_or(0);
  let title = prompt.lines().next().unwrap_or_default().trim_start_matches("# ").to_owned();
  let name = format!("job-{id}");
  let Some(sessions) = sessions else {
    return Err("agency stands no places to carry sessions on".to_owned());
  };
  // Every checkout the job is to be lent is lent before its send goes out, the job waiting while one is busy
  // (docs/worker-slots.md, 「A checkout lent to a job」); a job stopped meanwhile goes no further.
  let Some(lent) = crate::control::loans::lend_job(ground, id).await? else {
    return Ok(None);
  };
  let lent_section =
    crate::control::loans::lent_words(&lent, &agency_server::places::loan_branch::job_branch(item));

  // The job's own support worktree is made before its prompt is composed, since the prompt's header reads the
  // checkout's directory (docs/worker-slots.md, 「Names and places」).
  agency_server::places::checkouts::ensure_support_checkout(ground, &worker_name).await?;
  agency_server::places::checkouts::put_job_on_branch(ground, &worker_name, item).await?;
  // Its checkouts' job trees link one another, so a consumer builds on a lent library's checkout
  // (docs/worker-slots.md, 「A checkout lent to a job」).
  crate::control::loans::wire_job(ground, id).await.map_err(|why| why.error)?;

  // The gate's reading goes with a job's first prompt whenever the supervisor the job works for has both switches
  // on, whatever the instruction says; a job working for nobody stands as it was. The first prompt closes
  // with what the review opens with; a send the review asks for goes out with its own words instead.
  let whole = send.as_ref().is_none_or(|send| send.fresh);
  let send_of_review = send.is_some();
  // Whether the send's session is left where it stands: the first send of a part that works another repository
  // than the part before, or runs on another seat, opens a new session on the handoff the part before leaves
  // (docs/job-review.md, 「Parts」).
  let mut leaves = false;
  let mut held = None;
  let (prompt, resume, carried) = match send {
    // A first send launched again after agency's restart goes out with the words it kept, its reference and its
    // review's opening already in them.
    None => match kept_owed_words(&ground.db, id).await {
      Some(words) => (words, None, None),
      None => {
        let prompt = under_title(&prompt, &lent_section);

        if !lent_section.is_empty() {
          kept_prompt(&ground.db, id, &prompt).await;
        }

        // The checkout's bundle is read now and stands above the lent checkouts, never kept on the job's row
        // (docs/worker-bench.md, 「Preamble」).
        let prompt = crate::control::preamble::bundled(ground, &worker_name, item, &prompt).await;
        let prompt = if reading_reaches(ground, &orderer).await {
          referenced(ground.peers.gate.as_ref(), &orderer, &member, &prompt).await
        } else {
          prompt
        };
        let opening = crate::job_review::opened(ground, id).await?;

        (format!("{prompt}\n\n{opening}"), None, None)
      }
    },
    Some(send) => {
      // A send that took loans again after its review paused says where each now stands, ahead of its words.
      let words = match lent.iter().any(|lent| lent.fresh) {
        true => format!("{lent_section}\n{}", send.words),
        false => send.words,
      };

      let part = match send_of_review {
        true => parted(ground, id).await?,
        false => None,
      };

      // A stage handed over opens a fresh session on its words alone: they already carry the job's prompt, the
      // stage's content and its step, so neither the session of the stage before nor the review's record is
      // added (docs/job-review.md, 「The sends the review asks for」). Every other send continues its stage's
      // session, and opens on the record where that session cannot be resumed. A part after another that opens
      // a session with none of the part before to ask is given the handoff its run log composes.
      if send.fresh {
        let words = match &part {
          Some(_) => log_handoff_ahead(ground, id, &member, &words).await,
          None => words,
        };
        // The first stage's words open the job's own prompt, which carries its checkout's bundle from the launch.
        let carried = (member["review"]["stage"].as_i64() != Some(1)).then(|| words.clone());

        (words, None, carried)
      } else {
        let carried = crate::job_review::carried(ground, &member, &prompt, &words).await?;

        leaves = first_of_stage && send.resume.is_some() && part.as_ref().is_some_and(|part| part.moves);

        if first_of_stage && send.resume.is_some() && part.is_some() {
          held = session_held(ground, id).await;
        }

        let carried = match (&send.resume, &part) {
          (None, Some(_)) => log_handoff_ahead(ground, id, &member, &carried).await,
          _ => carried,
        };

        (words, send.resume, Some(carried))
      }
    }
  };
  if let Err(why) = agency_server::queue::stops::mark_send_whole(&ground.db, id, whole).await {
    eprintln!("job {id}: the words its send went out on were not marked: {}", why.detail);
  }

  let item_agent = item_agent_of_job(ground, id).await;
  let mut carrier = OnSession {
    ground,
    sessions,
    member: &member,
    worker: &worker_name,
    role: &role,
    orderer: &orderer,
    agent: item_agent.as_deref(),
    room,
    name: &name,
    title: &title,
    roads: 0,
    began: now_ms(),
    resume,
    carried,
    walked: Vec::new(),
    chosen: None,
    leaves,
    held,
    handed: None,
    went_on: None,
    branch: None,
  };

  begin_browser_mark(ground, id).await?;

  carry_job(
    ground,
    &Carried {
      id,
      worker: &worker_name,
      holder: &holder,
      prompt: &prompt,
      branch: None,
    },
    &mut carrier,
  )
  .await
}

// The send's browser mark written anew, naming the part it carries out, with nothing run yet (docs/job-review.md,
// 「Parts」).
async fn begin_browser_mark(ground: &Ground, id: i64) -> Result<(), String> {
  let standing = crate::job_review::standing(&ground.db, id).await.map_err(|why| why.error)?;
  let part = standing
    .stage
    .and_then(|stage| crate::job_review::part_handed(&standing, stage))
    .map(|(part, parts, _)| (part as u32, parts as u32));

  if let Err(why) = agency_server::queue::job_browser::begin(&ground.db, id, part).await {
    eprintln!("job {id}: the browser mark of its send was not written: {}", why.detail);
  }

  Ok(())
}

// The tool node the job stands at, none where it stands at no stage or at a node that runs a send.
async fn tool_node(ground: &Ground, id: i64) -> Result<Option<Node>, String> {
  let standing = crate::job_review::standing(&ground.db, id).await.map_err(|why| why.error)?;
  let Some(stage) = standing.stage else { return Ok(None) };
  let pipeline = standing.pipeline();

  Ok(
    pipeline_graph::node_at(&pipeline, stage, standing.stages.len())
      .filter(|node| node.kind == NodeKind::Tool)
      .cloned(),
  )
}

/// The tool `node` names called for the job, in place of a send: the end of the stage, or none where the job was
/// called off. Its report is what the tool wrote, and the stage's word that its step is done is said for it. A tool
/// that failed or was refused says no word, so its report, which names why, goes to the examiner as a step left
/// unsaid. The node of a branch of a fork names its `branch`.
pub(crate) async fn called_tool(
  ground: &Ground,
  id: i64,
  branch: Option<&str>,
  node: &Node,
) -> Result<Option<Ended>, String> {
  let Some(tool) = &node.tool else {
    return Err(format!("job {id}: its node {} is a tool node naming no tool", node.key));
  };

  if stop_asked(ground, id).await {
    return Ok(None);
  }

  let (member, _) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let orderer = orderer_of_job(ground, id).await?;
  let role = role_of_job(ground, id).await?;
  let run = match branch {
    Some(key) => format!("job-{id}{}{key}", seats::BRANCH_KEY),
    None => format!("job-{id}"),
  };
  let worker = member["workerName"].as_str().unwrap_or_default();
  let checkout = agency_server::worker_session::records::checkout_path(&ground.db, worker)
    .await
    .map_err(|why| format!("job {id}: its checkout {worker} could not be read: {why}"))?
    .unwrap_or_default();
  let caller = crate::agency::ToolCaller {
    agent: &orderer,
    role: &role,
    checkout: &checkout,
    run: &run,
  };
  let report = match crate::agency::call_tool(ground, &caller, tool).await {
    Ok(report) => {
      match crate::job_review::say_done(
        ground,
        id,
        branch,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        None,
        None,
        None,
      )
      .await
      {
        Ok(_) => report,
        Err(refused) => refused.error,
      }
    }
    Err(report) => report,
  };

  println!("job {id}: its tool node {} called {}/{}", node.key, tool.namespace, tool.name);

  Ok(Some(("ended".to_owned(), None, Some(report), None)))
}

/// One send of a branch of a job's fork, opened on `words` in a new session: its end, or none where the job was
/// called off before it came. The job's checkout stands as the send that forked left it.
pub(crate) async fn launched_branch<S: Sessions + Send + Sync>(
  ground: &Ground,
  sessions: Arc<S>,
  id: i64,
  branch: &Branch,
  words: &str,
) -> Result<Option<Ended>, String> {
  let (member, prompt) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let worker = member["workerName"].as_str().unwrap_or_default().to_owned();
  let holder = member["holderName"].as_str().unwrap_or_default().to_owned();
  let orderer = orderer_of_job(ground, id).await?;
  let title = prompt.lines().next().unwrap_or_default().trim_start_matches("# ").to_owned();
  let name = format!("job-{id}{}{}", seats::BRANCH_KEY, branch.node);
  let mut carrier = OnSession {
    ground,
    sessions,
    member: &member,
    worker: &worker,
    role: &branch.role,
    orderer: &orderer,
    agent: branch.agent.as_deref(),
    room: member["roomId"].as_i64().unwrap_or(0),
    name: &name,
    title: &title,
    roads: 0,
    began: now_ms(),
    resume: None,
    carried: Some(words.to_owned()),
    walked: Vec::new(),
    chosen: None,
    leaves: false,
    held: None,
    handed: None,
    went_on: None,
    branch: Some(branch),
  };

  carry_job(
    ground,
    &Carried {
      id,
      worker: &worker,
      holder: &holder,
      prompt: words,
      branch: Some(branch),
    },
    &mut carrier,
  )
  .await
}

// The prompt a job was launched with, written again once it names the checkouts lent to it.
async fn kept_prompt(db: &sea_orm::DatabaseConnection, id: i64, prompt: &str) {
  if let Err(why) =
    run(db, r#"UPDATE "jobs" SET "prompt" = $1 WHERE "id" = $2"#, vec![prompt.into(), id.into()]).await
  {
    eprintln!("job {id}: the prompt naming its loans was not kept: {why}");
  }
}
