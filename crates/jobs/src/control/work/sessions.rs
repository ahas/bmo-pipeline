use super::carry::{Branch, Carrier};
use super::carrying::keep_owed_words;
use super::hold::{moved_away, send_off};
use super::identity::orderer_of_job;
use super::resume::{LET_GO, let_go, settle_let_go};
use super::row::{job, noted_line, publish};
use super::seats::{branch_seat, item_account, job_seat, named_agent_account};
use super::send_end::closed;
use super::stages::stage_seats_of;
use crate::seats;
use agency_server::control::session_ops::{WorkAsk, work_of};
use agency_server::herdr_backend::send_spent;
use agency_server::now_ms;
use agency_server::order::Entry;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::Request;
use agency_server::places::{AgentRow, Ground};
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::road;
use agency_server::road::Road;
use agency_server::run_ledger;
use agency_server::run_ledger::Opening;
use agency_server::run_log::AgentKind;
use agency_server::worker_session::warmth::session_reopens;
use agent_session::{
  Apart, JobMark, RoadParts, Scope, Send as SessionSend, SendContext, SendEnd, SessionId, Sessions, Start,
  WorkParts,
};
use policy::job_handoff::JOB_HANDOFF;
use policy::job_review::JOB_REVIEW;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;
use store::{one, run};

/// The work parts a run of `role` at a checkout is carried with on a road: its provider and model, and the
/// effort and answer ceiling the road's entry names for it. `orderer` is the supervisor the job works for, the one
/// that ordered its item, whose own variables the run holds, so it acts as that supervisor's account
/// (docs/agent-ownership.md, 「What the supervisor's row carries」).
#[allow(clippy::too_many_arguments)]
pub async fn role_work_parts(
  ground: &Ground,
  role: &str,
  worker_name: &str,
  orderer: &str,
  room: i64,
  name: &str,
  title: &str,
  entry: &Entry,
) -> Result<WorkParts, String> {
  let row = AgentRow::checkout_named(&ground.db, worker_name)
    .await
    .map_err(|why| why.detail)?
    .ok_or_else(|| format!("no worker is named {worker_name}"))?;
  let cwd = row.cwd.ok_or_else(|| format!("worker {worker_name} names no checkout directory"))?;
  let apart = Apart {
    provider: entry.provider.clone(),
    model: entry.model.clone(),
    effort: entry.effort.clone(),
    cwd,
    role: Some(role.to_owned()),
    road: Some(road_parts(entry)),
    ..Apart::default()
  };
  let asked = WorkAsk {
    name: Some(name.to_owned()),
    title: Some(title.to_owned()),
    chat: Some(room),
    unit: Some(name.to_owned()),
    orderer: Some(orderer.to_owned()),
    ..WorkAsk::default()
  };

  work_of(&ground.db, &ground.roots.data, worker_name, &apart, asked)
    .await
    .map_err(|why| why.detail)
}

// The road of a send's parts, carried on its session's start so a route lays the same parts on the send.
fn parts_road(parts: &WorkParts) -> RoadParts {
  RoadParts {
    answer_tokens: parts.mapping.answer_tokens,
    thinking: parts.mapping.thinking,
    thinking_budget: parts.mapping.thinking_budget,
    subagent_model: parts.mapping.subagent_model.clone(),
    accounts: parts.accounts.clone(),
  }
}

/// The parts of a road entry a role's session goes out on: its answer ceiling, whether it thinks, its thinking's
/// cap, the model its subagents run on, and the account it names.
pub(crate) fn road_parts(entry: &Entry) -> RoadParts {
  RoadParts {
    answer_tokens: entry.answer_tokens.and_then(|tokens| u64::try_from(tokens).ok()),
    thinking: entry.thinks(),
    thinking_budget: entry.thinking_budget,
    subagent_model: entry.subagent_model.clone(),
    accounts: entry.account.iter().cloned().collect(),
  }
}

// A job's sends, each a run of its role at its checkout (docs/agents.md, 「A run」): on the work parts of its
// road, holding a slot of its role while it goes, in a session of the role's started for the send and ended
// with it, with a run of the ledger opened for it and closed as it ends.
pub(super) struct OnSession<'a, S: Sessions> {
  pub(super) ground: &'a Ground,
  pub(super) sessions: Arc<S>,
  pub(super) member: &'a Value,
  pub(super) worker: &'a str,
  pub(super) role: &'a str,
  // The supervisor the job works for, whose own variables its program holds.
  pub(super) orderer: &'a str,
  // The one agent its item named, where it named one.
  pub(super) agent: Option<&'a str>,
  pub(super) room: i64,
  pub(super) name: &'a str,
  pub(super) title: &'a str,
  pub(super) roads: usize,
  // When this send of the job began, which keeps each send's slot requests apart from those of the job's
  // earlier sends, a review asking for several (docs/job-review.md, 「The sends the review asks for」).
  pub(super) began: i64,
  // The session a send of the job's review continues, where the job's last send left one.
  pub(super) resume: Option<agency_server::job_listener::Resumed>,
  // The prompt a send of its review goes out with where that session cannot be continued on the road taken.
  pub(super) carried: Option<String>,
  // The accounts the next send walks, as its resolution answered them.
  pub(super) walked: Vec<String>,
  // The supply the next send goes out on, as `supply_of_send` chose it, told to agency once the seat is given.
  pub(super) chosen: Option<agency_server::supply::Chosen>,
  // Whether the session the send continues is not gone on in: the send opens a new one on the handoff that session
  // writes when asked.
  pub(super) leaves: bool,
  // The tokens the session the send continues held when its last send ended, read for the first send of a part
  // only; none where it was not asked or no figure was kept (docs/job-review.md, 「Parts」).
  pub(super) held: Option<i64>,
  // The handoff of a session the model refused for its size, which every send of this carrying opens its new
  // session on, ahead of the words it carries (docs/job-review.md, 「Parts」).
  pub(super) handed: Option<String>,
  // The session the send last tried continued, kept for the handoff it is asked for where that send is refused.
  pub(super) went_on: Option<agency_server::job_listener::Resumed>,
  // The branch of the job's fork the send works, none for a send of the job's own line.
  pub(super) branch: Option<&'a Branch>,
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // The seat one send of the job goes out on, on its road and keyed by its checkout so one checkout carries one
  // run at a time.
  async fn slot(&self, id: i64, taken: &Road, parts: &WorkParts) -> Result<Option<Request>, String> {
    let fixed = agency_server::order::Entry {
      provider: taken.provider.clone(),
      account: taken.account.clone(),
      model: taken.model.clone(),
      effort: parts.mapping.effort.clone(),
      thinking: None,
      thinking_budget: None,
      answer_tokens: parts.mapping.answer_tokens.and_then(|tokens| i64::try_from(tokens).ok()),
      advisor: None,
      subagent_model: None,
    };
    // The ask belongs to the account of the agent the item named, where it named one: the job runs on that
    // agent's seat. A stage naming no agent asks as the account its launch was for, whose seats alone it may be
    // let in on (docs/role-slots.md, 「Accounts」; docs/repositories.md, 「An agent an item names」).
    let agent_account = match self.agent {
      Some(agent) => named_agent_account(&self.ground.db, agent).await?,
      None => item_account(self.ground, id, self.member["holderName"].as_str().unwrap_or_default()).await?,
    };
    let seat_place = stage_seats_of(self.ground, id).await?.map(|config| config.place);
    let request_key = match self.branch {
      Some(branch) => format!("job-{id}{}{}-{}-{}", seats::BRANCH_KEY, branch.node, self.began, self.roads),
      None => format!("job-{id}-{}-{}", self.began, self.roads),
    };
    let asked = dispatch::Asked {
      request_key,
      owner: format!("{}{id}", dispatch::JOB_OWNER),
      wanted: dispatch::Wanted {
        role: self.role,
        path: Some(&parts.cwd),
        fixed: Some(fixed),
        agent: self.agent,
      },
      // One checkout holds one active request, so the branches that share it name none.
      place_key: self.branch.is_none().then_some(self.worker),
      // The place the item stands in, whose seats take a stage naming no agent: a named agent takes the request
      // wherever it stands (docs/role-agents.md, 「The place a seat belongs to」).
      seat_place: seat_place.as_deref(),
      title: Some(self.title),
      account: agent_account.as_deref(),
      under_way: crate::job_review::stage_begun(
        &self.ground.db,
        id,
        self.branch.map(|branch| branch.stage),
      )
      .await?,
      ..dispatch::Asked::default()
    };

    // A branch's stage is marked under way as its seat is kept (`job_branches::seat_taken`).
    match self.branch {
      Some(branch) => branch_seat(self.ground, id, branch, &asked).await,
      None => {
        let seat = job_seat(self.ground, id, &asked).await?;

        if seat.is_some() {
          crate::job_review::stage_let_in(&self.ground.db, id).await?;
        }

        Ok(seat)
      }
    }
  }
}

impl<S: Sessions + Send + Sync> Carrier for OnSession<'_, S> {
  fn walks(&mut self, accounts: Vec<String>) {
    self.walked = accounts;
  }

  fn keeps(&mut self, chosen: &agency_server::supply::Chosen) {
    self.chosen = Some(chosen.clone());
  }

  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    let id = self.member["id"].as_i64().unwrap_or_default();
    let walked = self.walked.clone();
    let mut sessions_opened = 0;
    let mut end = self.carry_once(taken, entry, prompt).await;

    // A send the model refused for the size of its session goes on in a new session opened on a handoff, the same
    // road kept, a bounded number of times (docs/job-review.md, 「Parts」).
    loop {
      let Ok(refused) = &end else { return end };

      if !road::context_refused(refused)
        || sessions_opened >= JOB_HANDOFF.full_sessions_most
        || send_off(self.ground, id, self.branch).await
      {
        return end;
      }

      sessions_opened += 1;
      self.opened_after_refusal(id, prompt).await;
      self.walked = walked.clone();
      end = self.carry_once(taken, entry, prompt).await;
    }
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // What a send does once its session was refused for its size: the session's handoff asked where the send
  // continued one, else composed from the job's run log, noted on the item and in the job's log, and kept so the
  // new session, and a restart before it goes out, opens on it.
  async fn opened_after_refusal(&mut self, id: i64, prompt: &str) {
    let ground = self.ground;
    let handoff = match self.went_on.take() {
      Some(left) => asked_handoff(ground, self.sessions.as_ref(), self.member, &left).await,
      None => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.context_full).await,
    };
    let line = "The model refused the send for the size of its session, so the job goes on in a new session \
                opened on a handoff.";

    self.noted(id, &handoff).await;
    noted_line(ground, id, line).await;
    eprintln!("job {id}: {line}");

    self.resume = None;

    if self.branch.is_none() {
      let carried = self.carried.as_deref().unwrap_or(prompt);

      if let Err(why) = run(
        &ground.db,
        r#"UPDATE "jobs" SET "review_session" = NULL WHERE "id" = $1"#,
        vec![id.into()],
      )
      .await
      {
        eprintln!("job {id}: the session it leaves was not dropped: {why}");
      }

      keep_owed_words(&ground.db, id, Some(&crate::job_handoff::ahead(&handoff.text, carried))).await;
    }

    self.handed = Some(handoff.text);
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // One try of a send on the road taken, in the job's session where it can be continued and in a new one
  // otherwise.
  async fn carry_once(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    let ground = self.ground;
    let member = self.member;
    let id = member["id"].as_i64().unwrap_or_default();
    self.went_on = None;
    // Where a session was refused for its size, the new one opens on its handoff ahead of the words the send
    // carries, never behind another handoff.
    let (prompt, carried) = match (&self.handed, &self.carried) {
      (Some(handoff), Some(carried)) => {
        (prompt.to_owned(), Some(crate::job_handoff::ahead(handoff, carried)))
      }
      (Some(handoff), None) => (crate::job_handoff::ahead(handoff, prompt), None),
      (None, carried) => (prompt.to_owned(), carried.clone()),
    };
    let prompt = prompt.as_str();
    let mut parts = role_work_parts(
      ground,
      self.role,
      self.worker,
      self.orderer,
      self.room,
      self.name,
      self.title,
      entry,
    )
    .await?;

    if !self.walked.is_empty() {
      parts.accounts = std::mem::take(&mut self.walked);
    }

    self.roads += 1;

    // The seat stays the job's past this send: its end, or its review's pause, gives it back.
    let Some(_seat) = self.slot(id, taken, &parts).await? else {
      return Err(format!("job {id} was stopped while it waited for a slot of the {} role", self.role));
    };
    // The supply the send goes out on is told to agency now the seat is given: agency keeps each choice in its
    // memory alone, so one told before a wait for a seat is gone when agency restarts inside that wait, and the
    // send would go out without the person's key (docs/supply.md, 「Choosing a source as a run starts」).
    if let Some(chosen) = &self.chosen {
      crate::agency::tell_supply(&[self.worker, &agency_server::supply::job_key(id)], chosen).await?;
    }
    // A send of the review continues the job's own session on the road and the effort that session stands on;
    // on another, or where the send's line puts it back for a prefix moved under the session, the session is
    // asked for its handoff first, noted on the item, and the send opens a new one carrying the job's prompt and
    // its review so far, opened on that handoff (docs/sessions.md, 「The handoff a job's session leaves」).
    let effort = parts.mapping.effort.as_deref();
    let continued_on = self.resume.as_ref().filter(|resumed| !self.leaves && resumed.on(taken, effort));
    let resume = match continued_on {
      Some(resumed) if !self.lacks_room(id, taken, &parts).await => Some(resumed.session.clone()),
      _ => None,
    };

    if let (Some(left), None) = (&self.resume, &resume) {
      return self.opened_on_handoff(id, taken, &parts, prompt, left).await;
    }

    // A fresh session opens on the job's prompt, so it carries the checkout's bundle read now, under the title
    // and above the handoff (docs/worker-bench.md, 「Preamble」).
    let item = member["itemId"].as_i64().unwrap_or_default();
    let fresh = match (&resume, &carried) {
      (None, Some(carried)) => {
        Some(crate::control::preamble::bundled(ground, self.worker, item, carried).await)
      }
      _ => None,
    };
    let prompt = fresh.as_deref().unwrap_or(prompt);
    // Where the session's record is gone the send opens a new one on what it carries, its run log standing for
    // the handoff the session can no longer write.
    let gone = match (&resume, &carried) {
      (Some(_), Some(_)) => {
        Some(crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await)
      }
      _ => None,
    };
    let instead = match (&gone, &carried) {
      (Some(handoff), Some(carried)) => {
        let opening = crate::job_handoff::ahead(&handoff.text, carried);

        Some(crate::control::preamble::bundled(ground, self.worker, item, &opening).await)
      }
      _ => None,
    };
    self.went_on = resume.is_some().then(|| self.resume.clone()).flatten();
    let continued = Continued {
      session: resume.clone(),
      instead,
      prefix: self.resume.as_ref().and_then(|resumed| resumed.prefix.clone()),
    };
    let carried = self.on_session(id, taken, &parts, prompt, continued).await;

    // The send's line put it back before anything went in: the prefix the session was opened under moved.
    if let (Ok(end), Some(left)) = (&carried, &self.resume)
      && end.outcome == agent_session::Outcome::Reprepared
    {
      return self.opened_on_handoff(id, taken, &parts, prompt, left).await;
    }

    if let Ok(end) = &carried {
      if self.branch.is_none() {
        crate::job_review::session_left(&ground.db, id, taken, end).await;
      }

      // A send that answered on another session than the one it was to continue opened on the run log.
      if let (Some(named), Some(handoff)) = (&resume, &gone)
        && end.reply.as_ref().and_then(|reply| reply.session_id.as_deref()) != Some(named.as_str())
      {
        self.noted(id, handoff).await;
      }
    }

    carried
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // Whether the session the send would continue is too full for the model it stands on: what it held is above
  // `part_room_share` of the window less the answer the send reserves. A size or a window that is not known goes
  // on in the session (docs/job-review.md, 「Parts」).
  async fn lacks_room(&self, id: i64, taken: &Road, parts: &WorkParts) -> bool {
    let Some(held) = self.held else { return false };
    let ground = self.ground;
    let model = match agency_server::lines::standing::gateway_model(
      ground,
      &ground.machine(),
      &taken.provider,
      &taken.model,
      None,
    )
    .await
    {
      Ok(Some(model)) => model,
      Ok(None) => return false,
      Err(why) => {
        eprintln!("job {id}: the window of its road could not be read: {why:?}");
        return false;
      }
    };
    let ceiling = parts
      .mapping
      .answer_tokens
      .and_then(|tokens| i64::try_from(tokens).ok())
      .unwrap_or(model.answer_tokens);
    let room = (model.context_tokens - ceiling).max(0);

    held as f64 > JOB_REVIEW.part_room_share * room as f64
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // The send on a fresh session where the job's own cannot be continued: the session it leaves asked for its
  // handoff and the handoff noted on the item before anything else, then the send opened on it ahead of what it
  // carries.
  async fn opened_on_handoff(
    &self,
    id: i64,
    taken: &Road,
    parts: &WorkParts,
    prompt: &str,
    left: &agency_server::job_listener::Resumed,
  ) -> Result<SendEnd, String> {
    let ground = self.ground;
    let handoff = asked_handoff(ground, self.sessions.as_ref(), self.member, left).await;

    self.noted(id, &handoff).await;

    let item = self.member["itemId"].as_i64().unwrap_or_default();
    let fresh = match &self.carried {
      Some(carried) => {
        let opening = crate::job_handoff::ahead(&handoff.text, carried);

        Some(crate::control::preamble::bundled(ground, self.worker, item, &opening).await)
      }
      None => None,
    };
    let carried = self
      .on_session(id, taken, parts, fresh.as_deref().unwrap_or(prompt), Continued::default())
      .await;

    if let Ok(end) = &carried {
      crate::job_review::session_left(&ground.db, id, taken, end).await;
    }

    carried
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // A handoff noted on the job's item.
  async fn noted(&self, id: i64, handoff: &crate::job_handoff::Handoff) {
    if let Some(item) = self.member["itemId"].as_i64() {
      crate::job_handoff::noted(self.ground, id, item, handoff).await;
    }
  }
}

// The job's session a send continues, where it names one: the harness session, the words the send goes out with
// instead where its record is gone, and the key of the command it was opened under.
#[derive(Default)]
struct Continued {
  session: Option<String>,
  instead: Option<String>,
  prefix: Option<String>,
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // One send of the job in a session of its role started for it at the checkout on the road, the session
  // ended with the send.
  async fn on_session(
    &self,
    id: i64,
    taken: &Road,
    parts: &WorkParts,
    prompt: &str,
    continued: Continued,
  ) -> Result<SendEnd, String> {
    let ground = self.ground;
    let member = self.member;
    let session = self
      .sessions
      .start(Start {
        agent: self.worker.to_owned(),
        scope: Scope::Apart(Apart {
          provider: taken.provider.clone(),
          model: taken.model.clone(),
          effort: parts.mapping.effort.clone(),
          cwd: parts.cwd.clone(),
          role: Some(self.role.to_owned()),
          // A job's first send names no session of its own and opens a new one, never the one its agent kept
          // from another job (docs/sessions.md, 「A role's session」).
          fresh: continued.session.is_none(),
          resume: continued.session,
          resume_else: continued.instead,
          resume_prefix: continued.prefix,
          road: Some(parts_road(parts)),
          ..Apart::default()
        }),
      })
      .await
      .map_err(|fault| fault.message)?;
    // The stage of the plan this send works, kept on the run it opens with, so every figure the send leaves
    // is counted to a stage of the item (docs/run-records.md, 「The run ledger」).
    let stage = match self.branch {
      Some(branch) => Some(branch.stage),
      None => agency_server::job_facts::stage_worked(&ground.db, id).await?,
    };
    let ledger = run_ledger::open(
      &ground.db,
      &Opening {
        agent: self.worker.to_owned(),
        kind: AgentKind::Checkout,
        chat_id: member["roomId"].as_i64(),
        // A branch's run counts to its job, which the sweep of runs left behind reads (docs/run-records.md).
        work_unit: format!("job-{id}"),
        depth: 0,
        cap_ms: None,
        started_at: now_ms(),
        started_by: Some(member["holderName"].as_str().unwrap_or_default().to_owned()),
        search_id: None,
        round: None,
        message_id: None,
        title: None,
        stage,
        carried: false,
      },
    )
    .await
    .map_err(|why| why.detail)?;

    // The supply source the send went out on is kept on its run (docs/run-records.md, 「The run ledger」).
    if let Some(chosen) = agency_server::supply::chosen_for(&ground.roots.data, self.worker) {
      let _ = run_ledger::mark_supply(&ground.db, ledger, chosen.source.word()).await;
    }

    // Whether this send is the job's first to go out, which its orderer is told of (docs/agent-control.md, 「A
    // job's start is told to its orderer」).
    let first = one(&ground.db, r#"SELECT "state" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .ok()
      .flatten()
      .and_then(|row| row.try_get::<String>("", "state").ok())
      .is_some_and(|state| state == "starting");
    let marked = match self.branch {
      Some(branch) => {
        crate::job_branches::send_began(&ground.db, id, &branch.node, &session.id.0, self.name, ledger)
          .await
      }
      None => run(
        &ground.db,
        r#"UPDATE "jobs" SET "state" = 'running', "session_id" = $1, "run_name" = $2, "model" = $3,
             "run_id" = $5
           WHERE "id" = $4"#,
        vec![
          session.id.0.clone().into(),
          self.name.to_owned().into(),
          parts.mapping.model.clone().into(),
          id.into(),
          ledger.into(),
        ],
      )
      .await
      .map(drop)
      .map_err(|why| why.detail),
    };

    // A run opened for a send that never goes out is closed with it.
    if let Err(why) = marked {
      closed(ground, ledger, "failed", None, None).await;
      self.ended(&session.id).await;
      return Err(why);
    }

    crate::job_words::session_began(&ground.db, id, &session.id.0).await;

    if let Ok((member, _)) = job(&ground.db, id).await {
      if first {
        crate::job_notices::tell_started(&ground.db, ground.vars(), &member, &taken.model).await;
      }

      publish(ground, "job.changed", member);
    }

    // The words kept for the job while no send of it took them go out behind this send's own prompt
    // (docs/agent-control.md, 「Words for a running job」). A branch takes none: they wait for a send of the job's
    // own line.
    let kept = match self.branch {
      Some(_) => crate::job_words::Carried::default(),
      None => crate::job_words::carried(&ground.db, ground.peers.gate.as_ref(), id).await,
    };
    let sent = self
      .sessions
      .send(SessionSend {
        session: session.id.clone(),
        prompt: kept.behind(prompt),
        context: SendContext {
          job: Some(JobMark {
            job: id,
            item: member["itemId"].as_i64(),
          }),
          work: Some(parts.clone()),
          ..SendContext::default()
        },
      })
      .await;

    if let Ok(end) = &sent
      && let_go(end)
    {
      if self.branch.is_none() {
        settle_let_go(ground, id, taken, parts.mapping.effort.clone(), end, kept, &parts.name).await;
      }

      closed(ground, ledger, agency_server::run_sweep::CUT, None, None).await;
      return Err(LET_GO.to_owned());
    }

    // The send came back from its session, answered or not: its words are no longer the job's to go out with,
    // unless its stage was asked to move: the stage's new seat opens its session on them.
    if self.branch.is_none() && !moved_away(ground, id).await {
      keep_owed_words(&ground.db, id, None).await;
    }

    self.ended(&session.id).await;

    let end = match sent {
      Ok(end) => end,
      Err(fault) => {
        kept.left(&ground.db).await;
        closed(ground, ledger, "failed", None, None).await;
        return Err(fault.message);
      }
    };

    // A send whose road stopped answering, or whose session the model refused for its size, goes out again, which
    // carries the kept words again.
    if road::stopped_answering(&end, JOB_WORK_KEY).is_some() || road::context_refused(&end) {
      kept.left(&ground.db).await;
    } else {
      kept.taken(&ground.db, id, &parts.name).await;
    }
    let outcome = match end.outcome {
      agent_session::Outcome::Answered => "answered".to_owned(),
      other => format!("{other:?}").to_lowercase(),
    };

    closed(
      ground,
      ledger,
      &outcome,
      end.reply.as_ref().and_then(|reply| reply.context_tokens),
      send_spent(&end),
    )
    .await;

    Ok(end)
  }

  // A send's session ended with it, its place closed (docs/agents.md, 「A run in a pane of its own」).
  async fn ended(&self, session: &SessionId) {
    if let Err(fault) = self.sessions.end(session).await {
      eprintln!("{}: the job's session was not ended: {}", session.0, fault.message);
    }
  }
}

// The tokens the job's last send left in its session, as its run in the ledger kept them; none where the job has
// no run, the run kept no figure or the record cannot be read.
pub(super) async fn session_held(ground: &Ground, id: i64) -> Option<i64> {
  let row = one(
    &ground.db,
    r#"SELECT r."context_tokens" FROM "jobs" AS j JOIN "runs" AS r ON r."id" = j."run_id" WHERE j."id" = $1"#,
    vec![id.into()],
  )
  .await;

  match row {
    Ok(row) => row.and_then(|row| row.try_get::<Option<i64>>("", "context_tokens").ok().flatten()),
    Err(why) => {
      eprintln!("job {id}: the size of its session could not be read: {why}");
      None
    }
  }
}

/// The handoff of the session a job's last send answered on, `left`, asked one more send on its own road and
/// under the job's run (docs/sessions.md, 「The handoff a job's session leaves」): what that session answered,
/// else the last lines the job's run logged, which also stand for a cooled session grown long, unasked.
pub(crate) async fn asked_handoff<S: Sessions>(
  ground: &Ground,
  sessions: &S,
  member: &Value,
  left: &agency_server::job_listener::Resumed,
) -> crate::job_handoff::Handoff {
  let id = member["id"].as_i64().unwrap_or_default();
  let role = member["roleName"].as_str().unwrap_or_else(|| agency_server::agent_roles::job_role());
  let worker = member["workerName"].as_str().unwrap_or_default();
  let room = member["roomId"].as_i64().unwrap_or_default();
  let name = format!("job-{id}");
  let title = member["prompt"]
    .as_str()
    .and_then(|prompt| prompt.lines().next())
    .map_or_else(|| name.clone(), |line| line.trim_start_matches("# ").to_owned());
  let entry = Entry {
    provider: left.provider.clone(),
    account: left.account.clone(),
    model: left.model.clone(),
    // The session is asked at the effort it answered on, where its last send named one.
    effort: left.effort.clone(),
    thinking: None,
    thinking_budget: None,
    // The ask is answered in a small share of the room a nearly full session has left, never above the
    // model's own ceiling.
    answer_tokens: match agency_server::lines::standing::gateway_model(
      ground,
      &ground.machine(),
      &left.provider,
      &left.model,
      None,
    )
    .await
    {
      Ok(Some(model)) => Some(JOB_HANDOFF.answer_tokens.min(model.answer_tokens)),
      Ok(None) => None,
      Err(why) => {
        eprintln!("job {id}: the model's answer ceiling could not be read: {why:?}");
        None
      }
    },
    advisor: None,
    subagent_model: None,
  };
  let parts = match orderer_of_job(ground, id).await {
    Ok(orderer) => role_work_parts(ground, role, worker, &orderer, room, &name, &title, &entry).await,
    Err(why) => Err(why),
  };
  let parts = match parts {
    Ok(parts) => parts,
    Err(why) => {
      eprintln!("job {id}: the session it leaves could not be asked for its handoff: {why}");
      return crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await;
    }
  };
  // Asking a cooled session grown long would write its whole cache again.
  match session_reopens(ground, &left.provider, &left.model, Path::new(&parts.cwd), &left.session, now_ms())
    .await
  {
    Ok(true) => return crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await,
    Ok(false) => {}
    Err(why) => eprintln!("job {id}: whether the session it leaves has cooled could not be read: {why:?}"),
  }
  let session = match sessions
    .start(Start {
      agent: worker.to_owned(),
      scope: Scope::Apart(Apart {
        provider: left.provider.clone(),
        model: left.model.clone(),
        effort: parts.mapping.effort.clone(),
        cwd: parts.cwd.clone(),
        role: Some(role.to_owned()),
        resume: Some(left.session.clone()),
        road: Some(parts_road(&parts)),
        ..Apart::default()
      }),
    })
    .await
  {
    Ok(session) => session,
    Err(fault) => {
      eprintln!("job {id}: the session it leaves could not be asked for its handoff: {}", fault.message);
      return crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await;
    }
  };
  let sent = sessions
    .send(SessionSend {
      session: session.id.clone(),
      prompt: JOB_HANDOFF.instruction.clone(),
      context: SendContext {
        job: Some(JobMark {
          job: id,
          item: member["itemId"].as_i64(),
        }),
        work: Some(parts),
        ..SendContext::default()
      },
    })
    .await;

  if let Err(fault) = sessions.end(&session.id).await {
    eprintln!("{}: the session asked for its handoff was not ended: {}", session.id.0, fault.message);
  }

  match sent {
    // Only the session asked writes its handoff: an answer from one opened in its place is no handoff of it.
    Ok(end)
      if end.reply.as_ref().and_then(|reply| reply.session_id.as_deref())
        == Some(left.session.as_str()) =>
    {
      crate::job_handoff::of_answer(ground, id, end.answer.as_deref(), &JOB_HANDOFF.why.no_answer).await
    }
    Ok(_) => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await,
    Err(fault) => {
      eprintln!("job {id}: the session it leaves did not answer for its handoff: {}", fault.message);
      crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await
    }
  }
}

/// The handoff of a session handed over as its job ends, asked before the session is closed and noted on the
/// job's item, where a job's send last answered on it (docs/sessions.md, 「The handoff a job's session leaves」).
pub async fn handed_over<S: Sessions>(ground: &Ground, sessions: &S, session: &str) {
  // A deployment that names no job service has nowhere to note it, so nothing is asked.
  if agency_server::queue::orderer::JobService::of(ground.vars()).is_none() {
    return;
  }

  let Ok(Some(row)) = one(
    &ground.db,
    r#"SELECT "id", "review_session" FROM "jobs" WHERE "session_id" = $1 ORDER BY "id" DESC LIMIT 1"#,
    vec![session.to_owned().into()],
  )
  .await
  else {
    return;
  };
  let id: i64 = row.try_get("", "id").unwrap_or_default();
  let left: Option<agency_server::job_listener::Resumed> = row
    .try_get::<Option<String>>("", "review_session")
    .ok()
    .flatten()
    .and_then(|kept| serde_json::from_str(&kept).ok());
  let Ok((member, _)) = job(&ground.db, id).await else {
    return;
  };
  let Some(item) = member["itemId"].as_i64() else {
    return;
  };
  let handoff = match &left {
    Some(left) => asked_handoff(ground, sessions, &member, left).await,
    None => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await,
  };

  crate::job_handoff::noted(ground, id, item, &handoff).await;
}
