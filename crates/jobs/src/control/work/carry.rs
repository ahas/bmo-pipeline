use super::carrying::keep_owed_words;
use super::finish::add_job_cost;
use super::hold::{hold_job, moved_away, send_off, wait_for_road, wait_for_supply};
use super::identity::{
  item_agent_of_job, job_account, job_carrying, job_taker, launch_account, seat_runs, taken_model,
  unnamed_seats,
};
use super::roads::{
  cursor_follows, fallback_left, kept_roads, own_road_on, road_value, roads_kept, roads_of_job, rotate_to,
  same_road, standing_road, standing_written, summed, with_roads,
};
use super::row::{noted_line, role_of_job};
use super::send_end::{Ended, ended_by, noted_cause};
use crate::agency::RunStops;
use agency_server::herdr_backend::send_spent;
use agency_server::now_ms;
use agency_server::order::Entry;
use agency_server::peak_hours::{self, Peaks};
use agency_server::places::Ground;
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::repositories::Pin;
use agency_server::road;
use agency_server::road::{Closed, Road, continued};
use agency_server::role_agents::{RoleAgent, Taker};
use agency_server::run_ledger::Spent;
use agent_session::SendEnd;
use serde_json::Value;
use store::one;

/// What carries one send of a job on one road: the worker's session through the session contract, or a
/// test's stand-in for it. A send that could not be carried at all is its error; any send that was is its
/// end, however it ended. The entry is the road's, with the effort and answer ceiling the send goes out on.
pub trait Carrier {
  fn carry(
    &mut self,
    taken: &Road,
    entry: &Entry,
    prompt: &str,
  ) -> impl Future<Output = Result<SendEnd, String>>;

  /// The accounts the next send walks, in order, as its resolution answered them (docs/provider-order.md, 「A row's
  /// roads, in their order」): nothing kept, unless the carrier keeps them.
  fn walks(&mut self, _accounts: Vec<String>) {}

  /// The supply the send goes out on, as `supply_of_send` chose it, handed over before the send so the carrier can
  /// tell agency of it once its seat is given (docs/supply.md, 「Choosing a source as a run starts」): nothing kept,
  /// unless the carrier keeps it.
  fn keeps(&mut self, _chosen: &agency_server::supply::Chosen) {}
}

/// The job a walk of roads carries: its id, its worker, the holder that asked it, its `holderName`, and the
/// prompt it was launched with. A holder the store holds a supervisor for is the supervisor a role that names
/// no road follows.
pub struct Carried<'a> {
  pub id: i64,
  pub worker: &'a str,
  pub holder: &'a str,
  pub prompt: &'a str,
  /// The branch of the job's fork this send works, none for a send of the job's own line.
  pub branch: Option<&'a Branch>,
}

/// A branch of a job's fork as one send of it is carried: its node, the role the node runs as and its stage number.
/// Such a send holds a seat, a session and a ledger run of its own, and writes none of what the job's row keeps of
/// its own line of sends.
#[derive(Clone, Debug)]
pub struct Branch {
  pub node: String,
  pub role: String,
  pub stage: i64,
  /// The agent the node runs on, none where it runs on a seat its role gives.
  pub agent: Option<String>,
}

impl Carried<'_> {
  // The role the send runs as.
  pub(super) async fn role(&self, ground: &Ground) -> Result<String, String> {
    match self.branch {
      Some(branch) => Ok(branch.role.clone()),
      None => role_of_job(ground, self.id).await,
    }
  }

  // The agent the send's stage names.
  pub(super) async fn agent(&self, ground: &Ground) -> Option<String> {
    match self.branch {
      Some(branch) => branch.agent.clone(),
      None => item_agent_of_job(ground, self.id).await,
    }
  }

  // The words the send goes out with, kept on the job's row for its own line alone.
  async fn keep_words(&self, db: &sea_orm::DatabaseConnection, words: &str) {
    if self.branch.is_none() {
      keep_owed_words(db, self.id, Some(words)).await;
    }
  }

  // The model the send is asked on, which only the job's own line keeps.
  pub(super) async fn model(&self, ground: &Ground, role: &str) -> Result<Option<Pin>, String> {
    match self.branch {
      Some(_) => Ok(None),
      None => taken_model(ground, self.id, role).await,
    }
  }
}

// Where a carrying sets out: the road it stands on, the job's own road, and whom its runs are for.
struct SettingOut {
  // The model the job was asked on, none where it stood on a fallback before this carrying began.
  asked_on: Option<Pin>,
  origin_kept: bool,
  own_road: Option<agency_server::order::Entry>,
  user: agency_server::control::claude_accounts::Carrying,
  taker: Taker,
  on_fallback: Option<agency_server::order::Entry>,
}

async fn setting_out(
  ground: &Ground,
  job: &Carried<'_>,
  role: &str,
  item: Option<&Pin>,
) -> Result<SettingOut, String> {
  // The fallback road of the job's agent the job moved onto, where it did, in this send or an earlier one: it stays
  // there to its end, so a send of a job that moved goes out on that road again without asking the road it left
  // (docs/role-agents.md, 「An agent's roads」) — unless no seat the job may take runs it any longer, when the
  // send goes out as its role (docs/repositories.md, 「A model no seat runs」).
  let moved_road = match job.branch {
    Some(_) => None,
    None => standing_road(ground, job.id).await,
  };
  let standing = match moved_road {
    Some((road, _))
      if !seat_runs(
        ground,
        role,
        launch_account(ground, job.id).await?,
        Some(&road.provider),
        &road.model,
      )
      .await? =>
    {
      println!(
        "job {}: no seat of the {role} role it may take runs the road {} {} it moved onto, so its send goes out \
         as its role",
        job.id, road.provider, road.model
      );

      None
    }
    standing => standing,
  };
  let role = Some(role);
  // The model the job was asked on, written back on its row where it leaves a fallback that cannot carry it; none
  // where the job stood on a fallback before this carrying began, whose row names that fallback's alone.
  let asked_on = item.filter(|_| standing.as_ref().is_none_or(|(_, origin)| *origin)).cloned();
  // The road the job set out on, kept on its row once its first send goes out, is its own road while its agent
  // still lists it for the job's model; any other road it stands on is a fallback it moved onto, and its own road
  // is the first of the list after that fallback with the job's model (docs/role-agents.md, 「An agent's roads」).
  let mut origin_kept = false;
  let mut standing = standing;
  let mut own_road = None;

  if let Some((road, true)) = &standing {
    let listed = roads_of_job(ground, job, role).await?.iter().any(|listed| {
      same_road(listed, road)
        && item.is_none_or(|pin| listed.provider == pin.provider && listed.model == pin.model)
    });

    if listed {
      own_road = Some(road.clone());
      origin_kept = true;
    } else {
      standing = None;
    }
  }

  let standing = standing.map(|(road, _)| road);

  if own_road.is_none() {
    own_road = own_road_on(ground, job, role, item, standing.as_ref().filter(|_| !origin_kept)).await?;
  }
  // Whom the job's runs are for: its seat's owner, else its holder's, whose logins alone its roads walk, on the
  // roads of the seats it may be let in on alone.
  let user = job_carrying(ground, job).await;
  let taker = job_taker(ground, job).await?;
  let on_fallback = standing.or_else(|| own_road.clone());

  Ok(SettingOut {
    asked_on,
    origin_kept,
    own_road,
    user,
    taker,
    on_fallback,
  })
}

/// A job carried across its roads (docs/cache-fallback.md, 「The road judgement」): each send goes out on
/// the road the resolution answers for the job's worker now; a send whose road stopped answering is carried
/// again on the next road, the same job in the same checkout, at most once on each provider, its prompt
/// opened with the line saying it continues the work; where nothing in the order can answer, the job
/// waits, held with the reason, until a provider can; and where the provider answered that it cannot serve
/// now — a 5xx, a refused connection — the job waits for that answer's block to open, its sentence in
/// `heldFor`, rather than ending as the send did — unless its last send ended on every Claude account
/// refusing it, which ends the job on that login failure. The end it answers carries every road's spending
/// and, in its report, where the job ran and why it moved, the Claude accounts its sends moved across among
/// them; none where the job was ended from outside.
pub async fn carry_job<C: Carrier>(
  ground: &Ground,
  job: &Carried<'_>,
  carrier: &mut C,
) -> Result<Option<Ended>, String> {
  // A support worker's worktree stands before any road takes its send, since the send's program is stood
  // in it and a program handed a folder that is not there never starts (docs/worker-slots.md, 「Names and
  // places」).
  agency_server::places::checkouts::ensure_support_checkout(ground, job.worker).await?;

  let role = job.role(ground).await?;
  let item = job.model(ground, &role).await?;
  let item = item.as_ref();
  let SettingOut {
    asked_on,
    mut origin_kept,
    own_road,
    user,
    taker,
    mut on_fallback,
  } = setting_out(ground, job, &role, item).await?;
  let role = Some(role.as_str());
  let asked_by = Some(job.holder).filter(|name| !name.is_empty());
  // The road the job's walk of its agent's list set out on: the walk goes round the list once from it, whatever the
  // cursor does meanwhile.
  let mut origin: Option<agency_server::order::Entry> = match &on_fallback {
    Some(road) => Some(road.clone()),
    None => roads_of_job(ground, job, role).await?.into_iter().next(),
  };
  // Whether the job moved onto another road of its agent in this carrying and has not gone out on it yet, with the
  // road it left for a clear reason, where it left one: the agent's cursor follows the job once its send goes out.
  let mut moved_off = false;
  let mut left_road: Option<agency_server::order::Entry> = None;
  // Why the job moved onto its fallback, kept for the road the next send goes out on.
  let mut fell_back_why: Option<String> = None;
  let mut left: Vec<Closed> = vec![];
  let mut roads: Vec<(Road, Option<String>)> = vec![];
  let mut values: Vec<Value> = vec![];
  let mut spent: Option<Spent> = None;
  let mut prompt = job.prompt.to_owned();
  let mut last: Option<Ended> = None;
  // The kind of failure the last send left its road for, where it left one.
  let mut last_stop: Option<road::BlockKind> = None;
  // Whether the last send ended on every Claude account of its walk refusing it.
  let mut refused_everywhere = false;
  // Whether the job waits for supply, told once for the wait (docs/supply.md, 「Running out mid-send」).
  let mut supply_waits = false;
  // The provider and model of a model the person owns that refused the job's last send, which marks no key of
  // theirs, so the job's next choice on it passes their personal supply over (docs/supply.md, 「Owned supply」).
  let mut owned_refused: Option<(String, String)> = None;
  // Whether a send of this carrying went out again because it ended as though agency held no supply choice for the
  // job (docs/supply.md, 「Running out mid-send」): once, so a credential truly closed cannot turn this into a loop.
  let mut lost_choice_retried = false;

  job.keep_words(&ground.db, &prompt).await;

  loop {
    // A job whose stage was asked to move to another seat goes out on no road, nor does a branch called off.
    let off = match job.branch {
      Some(_) => send_off(ground, job.id, job.branch).await,
      None => moved_away(ground, job.id).await,
    };

    if off {
      return Ok(None);
    }

    // The roads at their peak are closed beside those the job left, which alone say what the job left.
    let peaks = peak_closures(ground, job, role).await?;
    let closed = [left.as_slice(), &peaks].concat();
    let resolution = match &on_fallback {
      Some(fallback) => road::for_job_on(ground, role, fallback, &closed, user).await?,
      None => road::for_job(ground, role, Some(job.worker), item, &closed, asked_by, user, &taker).await?,
    };
    // A road left for its peak is not spent, so it moves no agent's road in use.
    let off_peak = |road: &agency_server::order::Entry| !peaks.iter().any(|closed| closed.closes(road));
    let Some((taken, entry)) = resolution.going().map(|(road, entry)| (road.clone(), entry.clone())) else {
      // A provider that answered it cannot serve now — a 5xx, a refused connection — is waited for rather
      // than ended as that send's failure: the road's own availability does not read that answer, so the
      // answer's block is what holds the job (docs/cache-fallback.md, 「Who receives that failure」).
      let answered_it_cannot_serve =
        matches!(last_stop, Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. }));

      // Where the road cannot answer for a clear reason — read before anything went out, or a send the provider
      // refused for the credential or a limit — the job moves onto its agent's next fallback road that answers, and
      // goes on there with the handoff of the session it leaves; a road refused for anything else is waited for
      // (docs/role-agents.md, 「An agent's roads」).
      let clear = if left.is_empty() {
        resolution.clear()
      } else {
        matches!(last_stop, Some(road::BlockKind::Access | road::BlockKind::Limit { .. }))
      };

      if !answered_it_cannot_serve
        && clear
        && let Some((fallback, why)) =
          fallback_for_job(ground, job, role, origin.as_ref(), on_fallback.as_ref(), &resolution, &closed)
            .await?
      {
        let words = format!("{}/{}", fallback.provider, fallback.model);
        let line = format!(
          "The road cannot answer now, so the job goes on on its agent's fallback road {words}: {why}"
        );

        noted_line(ground, job.id, &line).await;
        eprintln!("job {}: {line}", job.id);
        if job.branch.is_none() {
          standing_written(ground, job.id, &fallback, false).await;
        }
        origin_kept = false;
        moved_off = true;
        left_road = on_fallback.clone().filter(off_peak);

        prompt = crate::job_handoff::ahead(
          &crate::job_handoff::road_stopped(ground, job.id).await.text,
          &format!("{line}\n\n{}", job.prompt),
        );
        job.keep_words(&ground.db, &prompt).await;
        on_fallback = Some(fallback);
        fell_back_why = Some(line);
        left.clear();
        last = None;
        last_stop = None;
        continue;
      }

      // A fallback road that cannot carry the job, with none below it that answers, is left for the top of its
      // agent's list, its own road for the item's model where it has one, the road it left passed over: the job goes
      // out on the first road that answers or waits for one, never ending for it (docs/role-agents.md, 「An agent's
      // roads」). A fallback whose provider answered that it cannot serve now is waited for on its block instead,
      // the session it had kept.
      if !answered_it_cannot_serve && on_fallback.is_some() && on_fallback != own_road {
        moved_off = true;
        left_road = on_fallback.clone().filter(|road| clear && off_peak(road));
        on_fallback = own_road.clone();
        origin = match &own_road {
          Some(road) => Some(road.clone()),
          None => roads_of_job(ground, job, role).await?.into_iter().next(),
        };
        origin_kept = false;

        if job.branch.is_none() {
          fallback_left(ground, job.id, asked_on.as_ref()).await;
        }

        continue;
      }

      // Every road that can answer now was already tried in this job, or every account of the last refused
      // it, which only a person settles: it ends as its last send did.
      if !answered_it_cannot_serve
        && let Some((state, outcome, report, _)) = last.take()
        && (refused_everywhere
          || road::for_job(ground, role, Some(job.worker), item, &[], asked_by, user, &taker)
            .await?
            .road()
            .is_some())
      {
        return Ok(Some((state, outcome, with_roads(report, &roads), spent)));
      }

      let blocked = if answered_it_cannot_serve { roads.last().map(|(road, _)| road) } else { None };

      if !wait_for_road(ground, job, &resolution, blocked, on_fallback.as_ref(), &left).await? {
        return Ok(None);
      }

      origin = match &on_fallback {
        Some(road) => Some(road.clone()),
        None => roads_of_job(ground, job, role).await?.into_iter().next(),
      };
      left.clear();
      left_road = None;
      last = None;
      last_stop = None;
      continue;
    };
    // The supply the send goes out on inside its road: a person's job waits, holding no slot, where none is
    // left (docs/supply.md, 「Choosing a source as a run starts」).
    let passed = owned_refused
      .as_ref()
      .is_some_and(|(provider, model)| *provider == taken.provider && *model == taken.model);
    let chosen = match supply_of_send(ground, job, &taken, passed).await? {
      agency_server::supply::Choice::Go(chosen) => chosen,
      // A road naming a credential whose source the person's order does not hold is a clear reason read before
      // anything went out: the job leaves that road and walks on to the next of its list (docs/supply.md, 「A road
      // naming a credential」).
      agency_server::supply::Choice::Closed(closed)
        if closed.why == agency_server::supply::Shortfall::CredentialClosed && taken.account.is_some() =>
      {
        left.push(Closed {
          account: taken.account.clone(),
          ..Closed::plain(&taken.provider, closed.reason)
        });
        last_stop = Some(road::BlockKind::Access);
        continue;
      }
      agency_server::supply::Choice::Closed(closed) => {
        if !wait_for_supply(ground, job, &taken, &closed, &mut supply_waits).await? {
          return Ok(None);
        }

        // A beat of the wait past, the model the person owns is asked again, as a refused key is once its
        // person sets it again.
        owned_refused = None;
        continue;
      }
    };

    if std::mem::take(&mut supply_waits) {
      hold_job(ground, job.id, None, false).await;
    }

    let why = roads
      .last()
      .and_then(|_| left.last().map(|left| left.reason.clone()))
      .or_else(|| fell_back_why.take());
    // A send that goes out again on the road the last one left, its provider having answered it cannot serve
    // now, has not moved: the road is written once, and the job's report names no move.
    let moved = roads.last().is_none_or(|(last, _)| last != &taken);

    road::went(ground, &resolution, Some(&taken), &[]).await;

    if moved {
      values.push(road_value(&taken, why.as_deref()));
      roads.push((taken.clone(), why));

      if job.branch.is_none() {
        kept_roads(ground, job.id, &roads, &values, resolution.chosen_by).await;
      }
    }

    let walked = resolution.walked_accounts();

    carrier.walks(walked.clone());
    carrier.keeps(&chosen);

    // The road the job sets out on is kept on its row, so a send after this one goes out on it again wherever its
    // agent's cursor has moved to meanwhile.
    if job.branch.is_none()
      && !origin_kept
      && let Some(road) = on_fallback.as_ref().filter(|road| Some(*road) == own_road.as_ref())
    {
      standing_written(ground, job.id, road, true).await;
      origin_kept = true;
    }

    if std::mem::take(&mut moved_off) {
      cursor_follows(ground, job, &entry, left_road.take().as_ref()).await;
    }

    let carried = Box::pin(carrier.carry(&taken, &entry, &prompt));
    let (end, ran_out) = Box::pin(metered_carry(ground, job, &taken, &chosen, carried)).await?;
    let end = end?;

    // A reservation with nothing left stopped the send: the job waits for supply and carries on in the same
    // checkout once a source takes it (docs/supply.md, 「Running out mid-send」).
    if let Some(closed) = ran_out {
      spent = summed(spent, send_spent(&end));
      noted_line(ground, job.id, &closed.sentence).await;
      prompt = crate::job_handoff::ahead(
        &crate::job_handoff::road_stopped(ground, job.id).await.text,
        &continued(&taken, &closed.reason, job.prompt),
      );
      job.keep_words(&ground.db, &prompt).await;

      if !wait_for_supply(ground, job, &taken, &closed, &mut supply_waits).await? {
        return Ok(Some((
          "ended".to_owned(),
          Some("stopped".to_owned()),
          with_roads(Some(closed.sentence), &roads),
          spent,
        )));
      }

      continue;
    }

    // The walk inside the send keeps each Claude account it moved the send to on the job's row as it moves.
    if job.branch.is_none()
      && let Some((kept, kept_values)) = roads_kept(ground, job.id).await
      && kept_values.len() > values.len()
    {
      roads = kept;
      values = kept_values;
    }

    spent = summed(spent, send_spent(&end));
    noted_cause(ground, job.id, &end).await;

    let branch = job.branch.map(|branch| branch.node.as_str());
    let (outcome, report) = ended_by(&end, crate::job_review::said_at(&ground.db, job.id, branch).await);

    // The road answered a real send: only now is a road that had moved or closed back (docs/provider-order.md,
    // 「The facts told」).
    if end.outcome == agent_session::Outcome::Answered {
      road::answered(ground, &resolution, &taken).await;
    }

    // A send on the fallback road the job moved onto that ended on a question nobody is coming to answer is that
    // road unable to carry the job, never the job's end: the road is passed over and the job asks its agent's list
    // again (docs/cache-fallback.md, 「Who receives that failure」).
    if end.outcome == agent_session::Outcome::Blocked
      && on_fallback.is_some()
      && on_fallback != own_road
      && !send_off(ground, job.id, job.branch).await
    {
      let line =
        policy::fill_marks(&policy::roads::ROADS.job.fallback_blocked, &[("road", &taken.words())]);

      noted_line(ground, job.id, &line).await;
      eprintln!("job {}: {line}", job.id);

      let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

      prompt = crate::job_handoff::ahead(&handoff.text, &continued(&taken, &line, job.prompt));
      job.keep_words(&ground.db, &prompt).await;
      if walked.is_empty() {
        left.push(Closed {
          account: taken.account.clone(),
          ..Closed::plain(&taken.provider, line)
        });
      } else {
        left.extend(walked.iter().map(|account| Closed {
          account: Some(account.clone()),
          ..Closed::plain(&taken.provider, line.clone())
        }));
      }
      refused_everywhere = false;
      last_stop = None;
      last = None;
      continue;
    }

    // A job asked to stop goes out on no further road, whatever its send came to.
    let stopped = match road::stopped_answering(&end, JOB_WORK_KEY) {
      Some(stopped) if !send_off(ground, job.id, job.branch).await => stopped,
      _ => return Ok(Some(("ended".to_owned(), outcome, with_roads(report, &roads), spent))),
    };

    // The road the send ended on: the Claude account its walk last moved it to, where it moved.
    let ended_on = roads.last().map_or_else(|| taken.clone(), |(road, _)| road.clone());

    // A person's own supply that answers as though no choice were held for it is a choice agency lost rather than a
    // credential its provider refused: agency keeps each choice in its memory alone, so one told before the job's
    // wait for a seat is gone when agency restarts inside that wait, and the send then goes out without the person's
    // key. The send goes out once more on the same account, which tells agency the choice again as its seat is given.
    // Where the credential really is closed, the choice asked again says so and the job waits for supply as it
    // would have (docs/supply.md, 「Running out mid-send」).
    if chosen.source.is_persons_own()
      && !lost_choice_retried
      && (stopped.contains(policy::roads::ROADS.reasons.none_carried.as_str())
        || stopped.contains(policy::gateway::GATEWAY.own_key_only.as_str()))
    {
      lost_choice_retried = true;

      noted_line(
        ground,
        job.id,
        &format!(
          "The job's own supply on {} answered as though no choice were held for it, which is how a supply choice \
           agency lost reads: {stopped}. Its send goes out once more on that account.",
          ended_on.words()
        ),
      )
      .await;

      // The send that came back let go of the words kept for the job, so the prompt it was asked with is written
      // again for this one, which goes out on the same words: where the failed send carried a handoff, the retry
      // carries it too.
      job.keep_words(&ground.db, &prompt).await;
      last = None;
      last_stop = None;
      continue;
    }

    // A person's own credential, or their organisation's, the provider refused passes over to the next source on the
    // same road, in a new session, and blocks no road (docs/supply.md, 「Running out mid-send」).
    if chosen.source.is_persons_own()
      && road::BlockKind::of_words(&stopped).is_some_and(|kind| kind.is_credential())
    {
      personal_refused(ground, job, &chosen, &stopped).await;
      if matches!(chosen.source, agency_server::supply::Source::Owned) {
        owned_refused = Some((chosen.provider.clone(), chosen.model.clone()));
      }
      noted_line(
        ground,
        job.id,
        &format!("The job's own supply on {} was refused: {stopped}", ended_on.words()),
      )
      .await;

      let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

      prompt = crate::job_handoff::ahead(&handoff.text, &continued(&ended_on, &stopped, job.prompt));
      job.keep_words(&ground.db, &prompt).await;
      refused_everywhere = false;
      last_stop = road::BlockKind::of_words(&stopped);
      last = Some(("ended".to_owned(), outcome, report, None));
      continue;
    }

    noted_line(
      ground,
      job.id,
      &format!("The job's road {} stopped answering: {stopped}", ended_on.words()),
    )
    .await;
    road::leave(ground, &taken, &stopped).await;

    // A road that stopped answering cannot be asked for the session's handoff: the job's run log stands for
    // it, noted on the item and opening the send on the next road (docs/sessions.md, 「The handoff a job's
    // session leaves」).
    let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

    prompt = crate::job_handoff::ahead(&handoff.text, &continued(&ended_on, &stopped, job.prompt));
    job.keep_words(&ground.db, &prompt).await;
    last_stop = road::BlockKind::of_words(&stopped);
    // A limit naming its login leaves that one alone: it rests, a picked-up send tried none after it, and a road
    // naming no login stays open for the next. Otherwise every account the send walked is a road it left, each by its
    // own account; a road that named none is left whole.
    if let Some(agent_session::Failure::Limit {
      account: Some(met), ..
    }) = &end.failure
    {
      left.push(Closed {
        account: Some(met.clone()),
        ..Closed::plain(&taken.provider, stopped)
      });
    } else if walked.is_empty() {
      left.push(Closed::plain(&taken.provider, stopped));
    } else {
      left.extend(walked.iter().map(|account| Closed {
        account: Some(account.clone()),
        ..Closed::plain(&taken.provider, stopped.clone())
      }));
    }
    refused_everywhere = matches!(
      &end.failure,
      Some(agent_session::Failure::Account {
        failure: agent_session::AccountFailure::Login,
        ..
      })
    );
    last = Some(("ended".to_owned(), outcome, report, None));
  }
}

/// The supply a job's send takes on the road it goes out on (docs/supply.md, 「Choosing a source as a run
/// starts」): the source chosen, kept for its launch and its walk under its checkout and its job and written on its
/// row; or, where none is left, why. Where `owned_passed`, a model the person owns refused the job on this
/// road, and its personal supply is passed over to the rest of its order.
async fn supply_of_send(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  owned_passed: bool,
) -> Result<agency_server::supply::Choice, String> {
  let account = job_account(ground, job.id, job.holder).await?;
  let room = room_of_job(ground, job.id).await;
  let asked = agency_server::supply::Asked {
    kind: agency_server::supply::Kind::Job,
    id: job.id,
    agent: job.worker,
    account,
    provider: &taken.provider,
    model: &taken.model,
    credential: taken.account.as_deref(),
    job: Some(job.id),
    supervisor: Some(job.holder).filter(|holder| !holder.is_empty()),
    room,
  };
  let mut choice = agency_server::supply::choose(ground, &asked).await.map_err(|why| why.detail)?;

  if owned_passed
    && let agency_server::supply::Choice::Go(chosen) = &choice
    && matches!(chosen.source, agency_server::supply::Source::Owned)
  {
    choice = agency_server::supply::pass_owned(ground, chosen).await.map_err(|why| why.detail)?;
  }

  if let agency_server::supply::Choice::Go(chosen) = &choice {
    let told = agency_server::supply::told::Told {
      supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
      room,
    };

    agency_server::supply::settle_choice(ground, job.worker, chosen, Some(job.id), &told).await;
    let key = agency_server::supply::job_key(job.id);

    agency_server::supply::remember(&ground.roots.data, &key, chosen);
    add_job_cost(&ground.db, job.id, None, Some(chosen.source.word())).await;
  }

  Ok(choice)
}

/// The room a job answers in, where its row names one.
pub(super) async fn room_of_job(ground: &Ground, id: i64) -> Option<i64> {
  one(&ground.db, r#"SELECT "room_id" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<i64>>("", "room_id")
    .ok()
    .flatten()
}

/// A job's send carried with the meter on its reservation, where it went out on one: the send's end, and where
/// the meter found no source left, why, the send cancelled as its program is asked to stop. The reservation is
/// settled as the send ends.
async fn metered_carry<F>(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  chosen: &agency_server::supply::Chosen,
  carry: F,
) -> Result<(Result<SendEnd, String>, Option<agency_server::supply::Closed>), String>
where
  F: std::future::Future<Output = Result<SendEnd, String>>,
{
  use agency_server::supply::meter;
  use agency_server::supply::meter::Reading;

  let since = now_ms();
  let reading = if taken.provider == "claude-code" {
    Reading::JobStatusLine {
      job: job.id,
      worker: job.worker.to_owned(),
      since,
    }
  } else {
    Reading::Gateway {
      run: job.worker.to_owned(),
      since,
    }
  };
  let Some(shared) =
    meter::metered(chosen, reading, job.worker, Some(job.id), room_of_job(ground, job.id).await)
  else {
    return Ok((carry.await, None));
  };
  let watch = meter::watch(ground, shared.clone());

  tokio::pin!(carry);
  tokio::pin!(watch);

  let (end, ran_out) = tokio::select! {
    end = &mut carry => (end, None),
    closed = &mut watch => {
      let closed = Some(closed);

      if let Ok((member, _)) = crate::control::work::job(&ground.db, job.id).await
        && let Some(name) = member["runName"].as_str().filter(|name| !name.is_empty())
      {
        let _ = RunStops::of_ground(ground).cancel(name).await;
      }

      (carry.await, closed)
    }
  };

  if let Err(why) = meter::finish(ground, &shared).await {
    eprintln!("job {}: its supply reservation was not settled: {why}", job.id);
  }

  Ok((end, ran_out))
}

/// A person's own credential refused under a job's send: a gateway road's key waits for its person, told once
/// to their own supervisor room; a Claude login's walk already marked it, and a model they own marks no key,
/// since none was used (docs/supply.md, 「Owned supply」).
async fn personal_refused(
  ground: &Ground,
  job: &Carried<'_>,
  chosen: &agency_server::supply::Chosen,
  why: &str,
) {
  if chosen.account.is_none() {
    return;
  }

  if let Err(refused) = agency_server::supply::refuse_personal_key(ground, chosen).await {
    eprintln!("job {}: its refused key was not marked: {}", job.id, refused.detail);
  }

  let told = agency_server::supply::told::Told {
    supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
    room: room_of_job(ground, job.id).await,
  };

  agency_server::supply::told::refused(ground, &told, &chosen.run, &chosen.provider, why).await;
}

// The closures peak hours lay on the roads of these agents now: each agent's own where `named` says the send names
// its agent, else those closed for every seat that holds them (docs/peak-hours.md, 「An agent that rests at peak」).
pub(super) async fn peaks_of(
  ground: &Ground,
  seats: &[RoleAgent],
  named: bool,
) -> Result<Vec<Closed>, String> {
  let peaks = Peaks::read(&ground.db, seats).await.map_err(|why| why.error)?;
  let now = peak_hours::now();

  Ok(match named {
    true => seats
      .iter()
      .flat_map(|seat| seat.roads().into_iter().filter_map(|road| peaks.closed(seat, &road, now)))
      .collect(),
    false => peaks.closed_to_all(seats, now),
  })
}

// The roads a send passes for peak hours, read afresh at each look: none for work already under way, which goes on
// through them.
pub(super) async fn peak_closures(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<Vec<Closed>, String> {
  let branch = job.branch.map(|branch| branch.stage);

  if crate::job_review::stage_begun(&ground.db, job.id, branch).await? {
    return Ok(vec![]);
  }

  match job.agent(ground).await {
    Some(name) => {
      let seat = agency_server::role_agents::named(&ground.db, &name).await.map_err(|why| why.detail)?;

      peaks_of(ground, seat.as_slice(), true).await
    }
    None => peaks_of(ground, &unnamed_seats(ground, job, role).await?.1, false).await,
  }
}

/// The next fallback road of a job that can answer now, after the road it stands on, with the reason the road
/// before it gave: of its agent's roads, or, where its stage names none, of every seat it may be let in on. None
/// where no fallback is left past it, or where one refuses for no clear reason, which is waited for as any road
/// is (docs/role-agents.md, 「An agent's roads」).
pub(super) async fn fallback_for_job(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
  origin: Option<&agency_server::order::Entry>,
  standing: Option<&agency_server::order::Entry>,
  refused: &road::Resolution,
  left: &[Closed],
) -> Result<Option<(agency_server::order::Entry, String)>, String> {
  let mut roads = roads_of_job(ground, job, role).await?;

  // An agent's list is gone round once from the road the job set out on, where the cursor stands now and later
  // does not matter; the roads of seats a stage names no agent for keep their own order.
  if let Some(origin) = origin
    && job.agent(ground).await.is_some()
  {
    rotate_to(&mut roads, origin, false);
  }

  // Past the road the job stands on, its login with it, where it stands on one of these roads; from the first
  // road where it stands on none, since the road its first send was refused on is the one its item
  // names, which need not be the agent's own (docs/role-agents.md, 「An agent's roads」).
  let from = standing
    .and_then(|standing| roads.iter().position(|road| same_road(road, standing)))
    .map_or(0, |at| at + 1);
  let mut why = refused
    .sentence()
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .collect::<Vec<_>>()
    .join(" ");
  // Whose logins the job walks is asked once for every fallback the send tries.
  let carrying = job_carrying(ground, job).await;

  for fallback in roads.into_iter().skip(from) {
    // A road the job's send just left, refused for its credential or a limit on its way, is not asked again.
    if left.iter().any(|closed| closed.closes(&fallback)) {
      continue;
    }

    let resolution = road::for_job_on(ground, role, &fallback, &[], carrying).await?;

    if resolution.going().is_some() {
      return Ok(Some((fallback, why)));
    }

    if !resolution.clear() {
      return Ok(None);
    }

    why = resolution
      .sentence()
      .lines()
      .map(str::trim)
      .filter(|line| !line.is_empty())
      .collect::<Vec<_>>()
      .join(" ");
  }

  Ok(None)
}
