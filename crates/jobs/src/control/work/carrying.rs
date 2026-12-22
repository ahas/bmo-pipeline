use super::finish::finish;
use super::launched::launched;
use super::resume::{launched_again, was_let_go};
use super::row::job;
use super::send_end::closed;
use crate::sessions::{self, JobSessions};
use agency_server::places::Ground;
use agency_server::run_ledger;
use agent_session::{FaultKind, SessionId, Sessions};
use std::sync::Arc;
use store::{one, run};

// The jobs this process carries now, from their launch until their end is written: one waiting for a road, or
// between one road and the next, has no live execution behind it and is still no job the process lost. Each job
// counts the marks held on it, since a send its end hands to the review may mark it again before the mark of the
// send that ended is let go.
static CARRYING: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<i64, usize>>> =
  std::sync::LazyLock::new(Default::default);

// One move's cancel and the end of the send it cuts at a time per job: the end waits for the move's cancel to be
// written, or a cancel mark written late would cut the run the stage's new seat starts.
static MOVING: std::sync::LazyLock<
  std::sync::Mutex<std::collections::HashMap<i64, Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::LazyLock::new(Default::default);

pub(super) fn moving(id: i64) -> Arc<tokio::sync::Mutex<()>> {
  let mut held = MOVING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);

  held.entry(id).or_default().clone()
}

/// Whether this process carries a send of the job now, its own line's or a branch's.
pub fn is_carrying(id: i64) -> bool {
  carrying().contains_key(&id) || crate::job_branches::carries(id)
}

fn carrying() -> std::sync::MutexGuard<'static, std::collections::HashMap<i64, usize>> {
  CARRYING.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

// A mark that this process carries a send of a job, let go as it drops.
pub(super) struct Carrying(i64);

impl Carrying {
  pub(super) fn of(id: i64) -> Self {
    *carrying().entry(id).or_default() += 1;

    Self(id)
  }
}

impl Drop for Carrying {
  fn drop(&mut self) {
    let mut held = carrying();

    if let Some(marks) = held.get_mut(&self.0) {
      *marks -= 1;

      if *marks == 0 {
        held.remove(&self.0);
      }
    }
  }
}

// The run of one job: the worker's session started, the item's sends carried across its roads, and the
// job's end written, its assignment released, and an end that is no answer noted in the job's log. A job
// ended from outside while it waited for a road keeps the end written for it. The job stays carried until its
// end is written, so no pass that ends a job left running takes it in between.
pub(super) async fn launch<S: Sessions + 'static>(ground: Arc<Ground>, sessions: Option<Arc<S>>, id: i64) {
  carry(ground, sessions, id, None).await;
}

/// A send a job's review asks for (docs/job-review.md, 「The sends the review asks for」): carried as the job's
/// first send is, in the job's own session where it can be resumed, and its end written as any job send's end
/// is, back into the review where it answered.
pub async fn carry_review_send<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  send: crate::job_review::ReviewSend,
) {
  carry(ground, sessions, id, Some(send)).await;
}

// One send of a job carried, its end written, and the send its review hands back carried on.
async fn carry<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  send: Option<crate::job_review::ReviewSend>,
) {
  let _carried = Carrying::of(id);
  let ended = launched(&ground, sessions.clone(), id, send).await;

  if was_let_go(&ended) {
    return launched_again(ground, sessions, id, Carrying::of(id)).await;
  }

  let handed = finish(&ground, sessions.clone(), id, ended).await;

  agency_server::places::base_mains::after_send(&ground);
  agency_server::places::workspace::after_send(&ground);

  if let (Some(sessions), Some(handed)) = (sessions, handed) {
    crate::job_review::carried_on(ground, sessions, id, handed).await;
  }
}

/// The words of the send a job carries, kept on its row until that send comes back from its session, or let go
/// (docs/api.md, 「assignments and jobs」): a server that starts launches a job whose send had not gone out again
/// from them. A store that would not take them is said and stops nothing.
pub(crate) async fn keep_owed_words(db: &sea_orm::DatabaseConnection, id: i64, words: Option<&str>) {
  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "owed_words" = $1 WHERE "id" = $2"#,
    vec![words.map(str::to_owned).into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the words of its send were not kept: {why}");
  }
}

// The words of the send a job carries, as its row keeps them.
pub(super) async fn kept_owed_words(db: &sea_orm::DatabaseConnection, id: i64) -> Option<String> {
  one(db, r#"SELECT "owed_words" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<String>>("", "owed_words")
    .ok()
    .flatten()
}

/// Whether the end of the job's send is still to be heard: no send of the job is carried here and the run its
/// last send opened stands open.
pub(crate) async fn end_unheard(ground: &Ground, id: i64) -> bool {
  if is_carrying(id) {
    return false;
  }

  let Ok((member, _)) = job(&ground.db, id).await else { return false };

  run_open(&ground.db, member["runId"].as_i64()).await
}

// Whether the run the ledger holds under this number stands open.
pub(super) async fn run_open(db: &sea_orm::DatabaseConnection, run: Option<i64>) -> bool {
  match run.filter(|run| *run > 0) {
    Some(run) => run_ledger::read(db, run)
      .await
      .map(|held| held.is_some_and(|held| held.finished_at.is_none()))
      .unwrap_or(false),
    None => false,
  }
}

/// The ledger run of a send that never came back closed as cut, where it stands open.
pub(crate) async fn cut(ground: &Ground, run: Option<i64>) {
  if let Some(run) = run
    && run_open(&ground.db, Some(run)).await
  {
    closed(ground, run, agency_server::run_sweep::CUT, None, None).await;
  }
}

/// Whether the end of the send that went out into `session` as `run_name`, with `ledger` as its run, is still to be
/// had from that session, going there or ended unheard; an error where the session cannot be read.
pub(crate) async fn send_followed(
  ground: &Ground,
  sessions: &JobSessions,
  id: i64,
  session: &SessionId,
  run_name: &str,
  ledger: Option<i64>,
) -> Result<bool, String> {
  let going = match sessions.run_going(session).await {
    Ok(going) => going.is_some_and(|run| run == run_name),
    Err(fault) if fault.kind == FaultKind::Unknown => false,
    Err(fault) => return Err(fault.message),
  };
  let key = sessions::send_key(id, &session.0);

  Ok(
    going
      || (run_open(&ground.db, ledger).await
        && agency_server::send_keys::kept(&ground.db, &session.0, &key).await.is_some()),
  )
}
