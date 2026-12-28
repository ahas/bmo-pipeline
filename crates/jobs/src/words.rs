//! Words said into a job's working send (docs/agent-control.md, 「Words that arrive while a send is
//! working」): a job reached by its id, or a repository's worker reached by the repository, offered to the
//! job's send going in its checkout, or where nothing works there carried in a send of its own on the
//! worker's session under the worker's own lock and clock (docs/agent-control.md, 「Words said to a
//! worker」).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::http::StatusCode;
use base64::Engine as _;
use bmo_agency_client::{WordsAsk, WordsSaid, WordsSent};
use policy::fill_marks;
use policy::worker_words::WORKER_WORDS;
use store::all;

use crate::job_words;
use agency_server::control::{Refused, bad};
use agency_server::door::aside;
use agency_server::door::resident::{AsideOutcome, Overrun, Overtime, Watch};
use agency_server::places::{AgentRow, Ground, checkout_key};
use agency_server::run_log::{AgentKind, Target};
use agency_server::worker_session;
use agency_server::worker_session::{Missed, PROVIDER, Sent, Side};
use agency_server::{Refusal, now_ms};

/// Who the owner of the deployment says a word in the control port's name.
pub const OWNER: &str = "owner";

/// The line a word's words and what became of them stand as in a run's log.
const WORD_LINE: &str = "word";

/// The sends of a worker's own session running now, by the worker, so words said meanwhile go into one.
static HANDING: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Mutex::default);

fn handing() -> MutexGuard<'static, HashMap<String, String>> {
  HANDING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The words a body says, read and checked: one word or one file at least, within the policy's bounds.
pub fn asked(body: serde_json::Value) -> Result<WordsAsk, Refused> {
  let ask: WordsAsk = serde_json::from_value(body)
    .map_err(|why| bad(format!("the words do not read: {why}")).with_field("words"))?;
  let words = ask.words.trim();

  if words.is_empty() && ask.files.is_empty() {
    return Err(bad("words or files (one at least) are required").with_field("words"));
  }

  if words.encode_utf16().count() > WORKER_WORDS.most_words {
    return Err(bad(format!(
      "the words are longer than a word may be: {} UTF-16 units at most",
      WORKER_WORDS.most_words
    )));
  }

  if ask.files.len() > WORKER_WORDS.most_files {
    return Err(bad(format!("a word carries {} files at most", WORKER_WORDS.most_files)));
  }

  for file in &ask.files {
    if file.name.trim().is_empty() {
      return Err(bad("a file said with the words names no file"));
    }

    if file.data.len().div_ceil(4).saturating_mul(3) > WORKER_WORDS.most_file_bytes {
      return Err(
        Refused::new(
          StatusCode::PAYLOAD_TOO_LARGE,
          format!("a file said with the words holds {} bytes at most", WORKER_WORDS.most_file_bytes),
        )
        .with_code("too-large"),
      );
    }
  }

  Ok(ask)
}

/// Who says the words: the body's own name, the owner where it names none.
pub fn sender(ask: &WordsAsk) -> String {
  ask.by.as_deref().map(str::trim).filter(|by| !by.is_empty()).unwrap_or(OWNER).to_owned()
}

// The repository named and the job of its checkouts the words go by: the named worker's, else one with a send
// under way, else the first.
async fn repository_worker(
  ground: &Ground,
  repository: &str,
  named: Option<&str>,
) -> Result<(agency_server::repositories::Repository, Option<JobAt>), Refused> {
  let held = agency_server::repositories::named(&ground.db, repository)
    .await
    .map_err(|why| Refused::failed(why.detail))?
    .ok_or_else(|| {
      Refused::new(
        StatusCode::NOT_FOUND,
        format!("no repository is named {repository}; `bmo repository list` names every repository"),
      )
      .with_code("unknown-repository")
    })?;
  let checkouts = checkouts_of(ground, repository).await?;

  if let Some(worker) = named
    && !checkouts.iter().any(|checkout| checkout.name == worker)
  {
    return Err(
      Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("{worker} is no checkout of {repository}"))
        .with_code("unknown-worker"),
    );
  }

  let jobs = open_jobs(ground, &checkouts).await?;
  let chosen = match named {
    Some(worker) => jobs.iter().find(|job| job.worker == worker).cloned(),
    None => {
      let mut working = None;

      for job in &jobs {
        if job_words::send_of(&ground.db, job.id).await.is_some() {
          working = Some(job.clone());
          break;
        }
      }

      working.or_else(|| jobs.first().cloned())
    }
  };

  Ok((held, chosen))
}

// The words put into the worker's own send already running.
async fn offered(
  ground: &Arc<Ground>,
  worker: &str,
  run: String,
  prompt: &str,
) -> Result<WordsSent, Refused> {
  let at = Where::of_worker(worker, &run);

  write_line(ground, &at, "prompt", Some(WORD_LINE), prompt).await?;

  let Some(mut offer) = aside::offer(&run, prompt, Vec::new(), false) else {
    return Ok(WordsSent {
      said: WordsSaid::Refused,
      run: Some(run),
      reason: Some("the word's send is not listening for words at this moment".to_owned()),
      ..WordsSent::default()
    });
  };
  let said = match (&mut offer.answer).await {
    Ok(outcome) => outcome,
    Err(_) => AsideOutcome::Refused,
  };

  refused_or_taken(ground, &at, run, said).await
}

/// Words said to a repository's worker: the job's where one runs in one of its checkouts, into its send or kept
/// for its next, or, where none runs there, carried in a send of its own on the worker's session. The owner's
/// alone.
pub async fn to_repository(
  ground: Arc<Ground>,
  repository: &str,
  ask: WordsAsk,
) -> Result<WordsSent, Refused> {
  if sender(&ask) != OWNER {
    return Err(
      Refused::new(StatusCode::FORBIDDEN, "words to a repository's worker are the owner's alone")
        .with_code("not-the-sender"),
    );
  }

  let named = ask.worker.as_deref().map(str::trim).filter(|worker| !worker.is_empty());
  let (held, chosen) = repository_worker(&ground, repository, named).await?;

  // A job that runs in the checkout takes the words by its own road, into its send or kept for its next.
  if let Some(chosen) = &chosen
    && let Some(job) = job_words::named(&ground.db, chosen.id).await?.filter(job_words::Job::runs)
  {
    return to_job(&ground, job, ask).await;
  }

  let worker = match (&chosen, named) {
    (Some(job), _) => job.worker.clone(),
    (None, Some(worker)) => worker.to_owned(),
    (None, None) => held.name.clone(),
  };
  let row = AgentRow::checkout_named(&ground.db, &worker)
    .await
    .map_err(|why| Refused::failed(why.detail))?
    .ok_or_else(|| {
      Refused::new(StatusCode::NOT_FOUND, format!("no worker is named {worker}"))
        .with_code("unknown-worker")
    })?;

  if row.node.is_some() {
    return Err(
      Refused::new(
        StatusCode::CONFLICT,
        format!("{worker} stands on another machine, so no send of its own can be stood here"),
      )
      .with_code("worker-on-node"),
    );
  }

  let prompt = with_files(&ground, &checkout_key(&worker), &ask)?;

  // A send of the worker's own already running takes the words at its next look.
  let running = { handing().get(&worker).cloned() };

  if let Some(run) = running {
    return offered(&ground, &worker, run, &prompt).await;
  }

  // A session whose role's order names no model on Claude Code cannot stand a send of the worker's own.
  word_send_can_stand(&ground, &worker).await?;

  // The worker's own session is one send at a time: a job's send working there holds its lock.
  let Some(lock) = agency_server::places::locks::try_hold(&agency_server::places::locks::agent_lock_path(
    &ground.roots.data,
    &worker_session::held::scope_of(&worker),
  )) else {
    return Ok(WordsSent {
      said: WordsSaid::Refused,
      reason: Some(format!("another send works at {worker} now, so the words did not go in")),
      ..WordsSent::default()
    });
  };

  // A worker pinned to another provider than Claude Code's holds no session a word's send could go on.
  if let Some((provider, _)) = agency_server::queue::routes::worker_pin(&ground.db, &worker)
    .await
    .map_err(|why| Refused::failed(why.0))?
    .filter(|(provider, _)| provider != PROVIDER)
  {
    let note = fill_marks(&WORKER_WORDS.held.pinned, &[("provider", &provider)]);
    let run = word_run(&worker);

    write_word(&ground, &Where::of_worker(&worker, &run), &prompt, &note).await?;

    return Ok(WordsSent {
      said: WordsSaid::Refused,
      run: Some(run),
      reason: Some(note),
      ..WordsSent::default()
    });
  }

  let run = word_run(&worker);

  write_word(&ground, &Where::of_worker(&worker, &run), &prompt, "").await?;
  handing().insert(worker.clone(), run.clone());

  let title = fill_marks(&WORKER_WORDS.title, &[("worker", &worker)]);
  let bound = Duration::from_secs(WORKER_WORDS.answer_minutes.saturating_mul(60));
  let started = run.clone();

  tokio::spawn(async move {
    let _lock = lock;

    if let Err(why) = own_send(&ground, &row, &started, &prompt, &title, bound).await {
      eprintln!("word {worker}: {}", why.detail);
    }

    handing().remove(&worker);
  });

  Ok(WordsSent {
    said: WordsSaid::Started,
    run: Some(run),
    ..WordsSent::default()
  })
}

/// Words said to a job by its id (docs/api.md, 「assignments and jobs」, 「Words and notes for a running job」).
pub async fn to_job_named(ground: Arc<Ground>, id: i64, ask: WordsAsk) -> Result<WordsSent, Refused> {
  let job = job_words::named(&ground.db, id).await?.ok_or_else(|| {
    Refused::new(StatusCode::NOT_FOUND, format!("no job is numbered {id}")).with_code("unknown-job")
  })?;

  to_job(&ground, job, ask).await
}

/// Words said to a job: kept on the job, offered to the send it
/// works now, and carried by its next send where none took them. A job that has ended refuses them as ended.
async fn to_job(ground: &Ground, job: job_words::Job, ask: WordsAsk) -> Result<WordsSent, Refused> {
  if ask.worker.is_some() {
    return Err(bad("a job's words name no worker").with_field("worker"));
  }

  if !job.runs() {
    return Err(
      Refused::new(
        StatusCode::GONE,
        format!("the job {} has ended, so words said to it reach no send", job.id),
      )
      .with_code("run-ended"),
    );
  }

  let by = sender(&ask);

  if !may_say_to_job(&job, &by) {
    return Err(
      Refused::new(
        StatusCode::FORBIDDEN,
        format!(
          "{by} may not say words to the job {}: only the owner and the supervisor that ordered its item",
          job.id
        ),
      )
      .with_code("not-the-sender"),
    );
  }

  let prompt = with_files(ground, &checkout_key(&job.worker), &ask)?;
  let said = job_words::say(&ground.db, ground.peers.gate.as_ref(), &job, &prompt, &by, None)
    .await?
    .ok_or_else(|| Refused::failed(format!("the words for job {} were not kept", job.id)))?;
  let word = match said.outcome {
    Some(AsideOutcome::Delivered) => WordsSaid::Delivered,
    Some(AsideOutcome::Waiting) => WordsSaid::Waiting,
    Some(AsideOutcome::Refused) | None => WordsSaid::Kept,
  };
  let taken = said.outcome == Some(AsideOutcome::Delivered);

  Ok(WordsSent {
    said: word,
    session_id: said.send.as_ref().map(|send| send.session.clone()).or(job.session),
    run: Some(said.run),
    job_id: Some(job.id),
    reason: (!taken).then_some(said.note),
  })
}

/// Whether the sender may say to a job: the owner, or the supervisor that ordered its item, whoever launched the
/// job (docs/agent-control.md, 「Words for a running job」).
fn may_say_to_job(job: &job_words::Job, by: &str) -> bool {
  by == OWNER || by == job.orderer()
}

/// One send of words on the worker's own session, on the line a job runs on and in a session its role keeps:
/// its answer kept under the word's run, and what ended it where it gave none.
async fn own_send(
  ground: &Ground,
  worker: &AgentRow,
  run: &str,
  prompt: &str,
  title: &str,
  bound: Duration,
) -> Result<(), Refusal> {
  let (model, resumed) = worker_model(ground, &worker.name).await?;
  let mut watch = WordWatch;
  let sent = worker_session::send(
    &Side { ground },
    worker_session::Asked {
      worker,
      model,
      session: resumed,
      prompt: prompt.to_owned(),
      name: run.to_owned(),
      title: title.to_owned(),
      label: "word".to_owned(),
      clock: Some(bound),
    },
    &mut watch,
  )
  .await?;
  let at = Where::of_worker(&worker.name, run);

  match sent {
    Sent {
      reached: false,
      missed,
      ..
    } => write_word(ground, &at, "", &held_line(missed.unwrap_or(Missed::Unsubmitted))).await,
    Sent {
      reply: Some(reply), ..
    } => write_line(ground, &at, "text", None, reply.text.trim_end()).await,
    Sent { reply: None, .. } => write_word(ground, &at, "", &WORKER_WORDS.ended.silent).await,
  }
}

/// The model and the session a word's send on a worker goes on: the newest session its role keeps there on a
/// login that answers, else the model the worker role's order names on Claude Code.
async fn worker_model(ground: &Ground, worker: &str) -> Result<(String, Option<String>), Refusal> {
  let now = now_ms();

  for session in agency_server::worker_session::records::sessions(&ground.db, worker).await?.iter().rev() {
    let open = agency_server::control::claude_accounts::account_open(
      agency_server::control::claude_accounts::Judging::of(ground),
      &session.account,
      now,
    )
    .await
    .map_err(|refused| Refusal::failed(refused.error))?;

    if !open {
      continue;
    }

    let ttl = agency_server::lines::standing::session_ttl_ms(ground, &session.model).await;
    let resumed = agency_server::worker_session::records::resumable(
      &ground.db,
      worker,
      &session.model,
      &session.account,
      ttl,
    )
    .await?;

    return Ok((session.model.clone(), resumed));
  }

  let model =
    agency_server::order::role_entry(&ground.db, agency_server::agent_roles::job_role(), PROVIDER)
      .await
      .ok()
      .map(|entry| entry.model)
      .filter(|model| !model.trim().is_empty())
      .ok_or_else(|| {
        Refusal::failed(format!(
          "the {} role's order names no model on {PROVIDER}, so no send of {worker}'s own can stand",
          agency_server::agent_roles::job_role()
        ))
      })?;

  Ok((model, None))
}

// The worker role's model named, or a refusal where it names none, so a route answers before a send stands
// and says why.
async fn word_send_can_stand(ground: &Ground, worker: &str) -> Result<(), Refused> {
  worker_model(ground, worker)
    .await
    .map(|_| ())
    .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why.detail).with_code("no-word-road"))
}

/// One job's run as the words said into it are kept: its id, the checkout it runs on, and the room its lines
/// stand under.
#[derive(Clone, Debug)]
struct JobAt {
  id: i64,
  worker: String,
}

impl JobAt {
  fn of(row: &sea_orm::QueryResult) -> Result<Self, sea_orm::DbErr> {
    Ok(Self {
      id: row.try_get("", "id")?,
      worker: row.try_get("", "worker_name")?,
    })
  }
}

// Every job going in one of these checkouts, newest first.
async fn open_jobs(ground: &Ground, checkouts: &[Checkout]) -> Result<Vec<JobAt>, Refused> {
  let mut jobs = vec![];

  for checkout in checkouts {
    let rows = crate::job_rows::live_in_checkout(&ground.db, &checkout.name).await?;

    for row in rows {
      jobs.push(JobAt::of(&row)?);
    }
  }

  jobs.sort_by_key(|job| std::cmp::Reverse(job.id));

  Ok(jobs)
}

/// One checkout of a repository, as its words may name it.
#[derive(Clone, Debug)]
struct Checkout {
  name: String,
}

// Every checkout of a repository: its base, its support worktrees and its node checkouts.
async fn checkouts_of(ground: &Ground, repository: &str) -> Result<Vec<Checkout>, Refused> {
  let workers = agency_server::queue::workers::workers(&ground.db).await?;

  Ok(
    workers
      .into_iter()
      .filter(|worker| worker.support_of.as_deref().unwrap_or(&worker.name) == repository)
      .map(|worker| Checkout { name: worker.name })
      .collect(),
  )
}

/// The words the run is told: every file said with them written where its program can read it, under the key
/// of the place it runs for, and named before the words as said.
fn with_files(ground: &Ground, key: &str, ask: &WordsAsk) -> Result<String, Refused> {
  let words = ask.words.trim().to_owned();

  if ask.files.is_empty() {
    return Ok(words);
  }

  let folder = ground.roots.data.join("word-files").join(slug(key)).join(now_ms().to_string());

  std::fs::create_dir_all(&folder)
    .map_err(|why| Refused::failed(format!("{} could not be made: {why}", folder.display())))?;

  let engine = base64::engine::general_purpose::STANDARD;
  let mut named = Vec::new();

  for (at, file) in ask.files.iter().enumerate() {
    let bytes = engine.decode(file.data.trim()).map_err(|why| {
      bad(format!("the file {} does not read as base64: {why}", file.name)).with_field("files")
    })?;
    let name = match Path::new(&file.name).file_name().and_then(|name| name.to_str()) {
      Some(name) if !name.trim().is_empty() => name.to_owned(),
      _ => format!("attachment-{at}"),
    };
    let path: PathBuf = folder.join(format!("{at}-{name}"));

    std::fs::write(&path, &bytes)
      .map_err(|why| Refused::failed(format!("{} could not be written: {why}", path.display())))?;
    named.push(format!("- {} ({} bytes)", path.display(), bytes.len()));
  }

  Ok(format!(
    "The owner said these words and attached these files; they stand at these paths, which are theirs to \
     read:\n{}\n\n{words}",
    named.join("\n")
  ))
}

fn slug(text: &str) -> String {
  let kept: String = text
    .chars()
    .map(|letter| {
      if letter.is_ascii_alphanumeric() || matches!(letter, '.' | '_' | '-') {
        letter
      } else {
        '-'
      }
    })
    .collect();

  kept.trim_matches('-').to_owned()
}

/// Where one word's lines stand in a run's log.
#[derive(Clone, Debug)]
struct Where {
  agent: String,
  run: String,
}

impl Where {
  fn of_worker(worker: &str, run: &str) -> Self {
    Self {
      agent: worker.to_owned(),
      run: run.to_owned(),
    }
  }
}

async fn write_line(
  ground: &Ground,
  at: &Where,
  kind: &'static str,
  name: Option<&str>,
  text: &str,
) -> Result<(), Refusal> {
  let target = Target {
    agent: at.agent.clone(),
    kind: AgentKind::Checkout,
    run: at.run.clone(),
    chat_id: None,
    job_id: None,
  };

  match job_words::line_written(&ground.db, target, kind, name, text).await {
    true => Ok(()),
    false => Err(Refusal::failed(format!("a line of {}'s words was not written", at.agent))),
  }
}

// The words as they were said, and what became of them where that is a line of its own.
async fn write_word(ground: &Ground, at: &Where, words: &str, note: &str) -> Result<(), Refusal> {
  write_line(ground, at, "prompt", Some(WORD_LINE), words).await?;

  if !note.trim().is_empty() {
    write_line(ground, at, "note", Some(WORD_LINE), note).await?;
  }

  Ok(())
}

fn held_line(missed: Missed) -> String {
  let held = &WORKER_WORDS.held;

  match missed {
    Missed::Person => held.person.clone(),
    Missed::Untrusted => held.untrusted.clone(),
    Missed::Stopped => held.stopped.clone(),
    Missed::Disabled => held.disabled.clone(),
    Missed::Lost => held.lost.clone(),
    Missed::Resting => held.resting.clone(),
    Missed::Unsubmitted | Missed::Idle => held.unsubmitted.clone(),
  }
}

fn word_run(worker: &str) -> String {
  format!("{}-word-{}-{}", policy::deployment::DEPLOYMENT.agent_key, slug(worker), now_ms())
}

/// The settings row the last word line a job's report told stands under, so that the next report tells only
/// what was said after it (docs/agent-control.md, 「Words for a running job」).
pub fn told_key(job: i64) -> String {
  format!("job_words_told:{job}")
}

pub(crate) const SAID_HEADING: &str = "Words said into this job's send while it ran:";

/// A report as it stands before the words said into its send.
pub(crate) fn before_said(report: &str) -> &str {
  split_said(report).0
}

/// A report parted into what stands before the words said into its send and those words, where it holds any.
pub(crate) fn split_said(report: &str) -> (&str, Option<&str>) {
  let mut at = 0;

  for line in report.split_inclusive('\n') {
    if line.trim_end() == SAID_HEADING {
      return (&report[..at], Some(report[at + line.len()..].trim_end()));
    }

    at += line.len();
  }

  (report, None)
}

// The words said into the job that no report of it told yet, and the last line among them.
async fn untold(db: &sea_orm::DatabaseConnection, job: i64) -> Result<Option<(String, i64)>, Refusal> {
  let through = agency_server::queue::settings::get(db, &told_key(job))
    .await?
    .and_then(|told| told.trim().parse::<i64>().ok())
    .unwrap_or(0);
  let rows = all(
    db,
    r#"SELECT "id", "kind", "text" FROM "agent_log"
       WHERE "job_id" = $1 AND "name" = $2 AND "kind" IN ('prompt', 'note') AND "id" > $3 ORDER BY "id""#,
    vec![job.into(), WORD_LINE.into(), through.into()],
  )
  .await?;

  if rows.is_empty() {
    return Ok(None);
  }

  let mut lines = vec![SAID_HEADING.to_owned()];
  let mut said: Option<String> = None;
  let mut last = through;

  for row in rows {
    let id: i64 = row.try_get("", "id")?;
    let kind: String = row.try_get("", "kind")?;
    let text: String = row.try_get("", "text")?;

    last = last.max(id);

    if kind == "prompt" {
      if let Some(before) = said.replace(text) {
        lines.push(format!("- {before}"));
      }
    } else if let Some(before) = said.take() {
      lines.push(format!("- {before}\n  {text}"));
    } else {
      lines.push(format!("- {text}"));
    }
  }

  if let Some(said) = said {
    lines.push(format!("- {said}"));
  }

  Ok(Some((lines.join("\n"), last)))
}

/// A job's report with the words said into it since its last report, read off its run's own log, where any
/// were; those words are told then, so no later report of the job carries them again.
pub async fn with_words(
  db: &sea_orm::DatabaseConnection,
  job: i64,
  report: Option<String>,
) -> Result<Option<String>, Refusal> {
  let Some((words, last)) = untold(db, job).await? else {
    return Ok(report);
  };

  agency_server::queue::settings::set(db, &told_key(job), &last.to_string()).await?;

  Ok(Some(match report {
    Some(report) if !report.trim().is_empty() => format!("{report}\n\n{words}"),
    _ => words,
  }))
}

/// The words an offer to a word's own send was answered with, what became of them written in that send's run.
async fn refused_or_taken(
  ground: &Ground,
  at: &Where,
  run: String,
  said: AsideOutcome,
) -> Result<WordsSent, Refused> {
  let (word, note) = match said {
    AsideOutcome::Delivered => (WordsSaid::Delivered, "The send took the words.".to_owned()),
    AsideOutcome::Waiting => (
      WordsSaid::Waiting,
      "The send waits on a person's answer, so the words stayed out and go in once it is answered."
        .to_owned(),
    ),
    AsideOutcome::Refused => (
      WordsSaid::Refused,
      "The words did not go in: the send took none, so they belong to the worker's next send.".to_owned(),
    ),
  };

  write_line(ground, at, "note", Some(WORD_LINE), &note).await.map_err(Refused::from)?;

  Ok(WordsSent {
    said: word,
    run: Some(run),
    reason: (said != AsideOutcome::Delivered).then_some(note),
    ..WordsSent::default()
  })
}

/// What a word's own send is watched with: its clock cuts it, so a program that never answers holds the
/// worker no longer than the policy names (docs/agent-control.md, 「A clock asks, it never cuts」).
struct WordWatch;

impl Watch for WordWatch {
  async fn overtime(&mut self, _overdue: &Overrun) -> Overtime {
    Overtime::Cut
  }
}
