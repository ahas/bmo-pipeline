//! A job carried across its roads (docs/cache-fallback.md, 「The road judgement」; docs/api.md, 「assignments
//! and jobs」): a send whose road stopped answering carried again on the next road, the same job, its prompt
//! opened with the line saying it continues the work and its report saying where it ran; at most once on
//! each provider; a failure of the work itself moving nothing; and a job whose item names its model carried
//! on that model alone, over the repository's pin, waiting for it rather than falling back; and a job's send on
//! Claude Code carried by the account walk itself, going out on the next account where the first answers with
//! the firewall's 403, the refusal named in its log and its roads, and ending on the login failure a person
//! settles where every account refuses, rather than waiting.

use std::collections::{HashMap, VecDeque};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};

use crate::support::git::{at, git_in};
use crate::support::grounds::{OrderEntry, deepseek_balance, set_provider_order, signed_in};
use agency_jobs::control::work::{Carried, Carrier, carry_job};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::claude_accounts::{Account, CREDENTIAL_FILE, machine_config_dir};
use agency_server::door::record::Reply;
use agency_server::job_run::claude::failure::{Failure as ClaudeFailure, of_unanswered};
use agency_server::job_run::claude::renewal::Renewing;
use agency_server::job_run::claude::send::{Beside, JobMoves, Settled, ended};
use agency_server::job_run::claude::walk::{Attempt, PassedOver, Walking, on_accounts};
use agency_server::now_ms;
use agency_server::order::Entry;
use agency_server::places::Ground;
use agency_server::queue::routes::{clear_block_by_id, kept_blocks};
use agency_server::rest::{DeploymentResting, RestKind};
use agency_server::road::Road;
use agency_server::road::continued;
use agency_server::run_log::{RunLog, Target};
use agency_server::seeds::deployment;
use agent_session::{Failure, Opened, SendEnd, SpannedAnswer};
use harness_providers::Machine;
use sea_orm::DatabaseConnection;
use serde_json::json;
use std::time::Duration;

use crate::support::rows::{repository, supports};
use crate::support::scratch::Scratch;

fn ground_on(db: DatabaseConnection, home: &std::path::Path) -> Ground {
  ground_naming(db, home, &std::collections::BTreeMap::new())
}

// A ground as `ground_on` stands it, with the peers a test stands in for named beside its own variables.
fn ground_naming(
  db: DatabaseConnection,
  home: &std::path::Path,
  peers: &std::collections::BTreeMap<String, String>,
) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service = Service::new(db, Config::read(|name| variables.get(name).cloned()).unwrap());
  let mut env = vec![
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/nowhere".to_owned()),
  ];

  env.extend(peers.iter().map(|(name, value)| (name.clone(), value.clone())));

  Ground::new(&service, &Machine::with_env(env, home.join("data")), None)
}

fn limit() -> SendEnd {
  SendEnd {
    failure: Some(Failure::Limit {
      resets_at: None,
      account: None,
      silenced: false,
      model: None,
    }),
    ..SendEnd::failed("job-7", "the login's window is full", None)
  }
}

/// A stand-in for the worker's session: each send it is handed kept, each answered by the next end it holds.
struct Ends {
  ends: VecDeque<SendEnd>,
  sends: Vec<(Road, Entry, String)>,
}

impl Carrier for Ends {
  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    self.sends.push((taken.clone(), entry.clone(), prompt.to_owned()));

    self.ends.pop_front().ok_or_else(|| "no end is left".to_owned())
  }
}

// What the resident program left where the API's firewall refused its request, as the jobs it ended wrote it.
const CLOUDFLARE: &str = "Please run /login · API Error: 403 Attention Required! | Cloudflare";

// The model the job's item names, which its Claude Code road goes out on.
const ITEM_MODEL: &str = "item-model";

// A job's send on Claude Code carried by the account walk itself: each login the send goes out on kept with
// the prompt it went out with, the logins named answering with the firewall's refusal and any other with the
// work done, and every login passed over told and kept as a job's send tells and keeps it.
struct Walked<'g> {
  ground: &'g Ground,
  refusing: Vec<&'static str>,
  went_out: Vec<(String, String)>,
  prompt: String,
  log: RunLog,
}

impl Renewing for Walked<'_> {}

impl Attempt<String> for Walked<'_> {
  async fn attempt(&mut self, account: Option<Account>) -> Result<String, ClaudeFailure> {
    let id = account.expect("a login").id;

    self.went_out.push((id.clone(), self.prompt.clone()));

    if self.refusing.contains(&id.as_str()) {
      return Err(of_unanswered(CLOUDFLARE, "coder"));
    }

    Ok("Done.".to_owned())
  }

  async fn passed_over(&mut self, passed: &PassedOver<'_>) {
    let mut moves = JobMoves::of(self.ground, &mut self.log, Some(7), ITEM_MODEL);

    if let Some(prompt) = moves.passed_over(passed, &self.prompt.clone()).await {
      self.prompt = prompt;
    }
  }
}

// The job's sends, each carried account by account by the walk, its end the send's end as a job's send ends.
struct Walks<'g> {
  ground: &'g Ground,
  refusing: Vec<&'static str>,
  sends: Vec<Vec<(String, String)>>,
}

impl Carrier for Walks<'_> {
  async fn carry(&mut self, taken: &Road, _entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    let mut walked = Walked {
      ground: self.ground,
      refusing: self.refusing.clone(),
      went_out: vec![],
      prompt: prompt.to_owned(),
      log: RunLog::new(Target {
        agent: "helper".to_owned(),
        kind: agency_server::run_log::AgentKind::Unnamed,
        run: "job-7".to_owned(),
        chat_id: None,
        job_id: Some(7),
      }),
    };
    let end = match on_accounts(
      &Walking {
        accounts: Default::default(),
        ground: self.ground,
        model: &taken.model,
      },
      "coder",
      Some(crate::support::grounds::SEED_OWNER),
      &mut walked,
    )
    .await
    {
      Ok(answer) => SendEnd::answered("job-7", answer),
      Err(failure) => ended("job-7", Err(failure), Beside::default()),
    };

    self.sends.push(walked.went_out);
    Ok(end)
  }
}

// The store standing, its seeded login named as the owner names his first and a second login after it, each
// signed in with a credential an hour from its moment, which lifts a mark of waiting for a person at once; and
// the job's item naming Claude Code's model, so the job has no other provider to move to.
async fn two_logins(scratch: &Scratch, home: &Path) -> Arc<Ground> {
  two_logins_naming(scratch, home, &std::collections::BTreeMap::new()).await
}

// The same, on a ground that names the peers a test stands in for.
async fn two_logins_naming(
  scratch: &Scratch,
  home: &Path,
  peers: &std::collections::BTreeMap<String, String>,
) -> Arc<Ground> {
  let ground = crate::piped::piped(standing_naming(scratch, home, peers).await);
  let ends = chrono::Utc::now().timestamp_millis() + 3_600_000;

  for (id, name, place) in [("default", "claude-01", 1_i64), ("second", "second", 2)] {
    let login = home.join("logins").join(id);

    std::fs::create_dir_all(&login).unwrap();
    std::fs::write(
      login.join(CREDENTIAL_FILE),
      json!({ "claudeAiOauth": { "accessToken": "a", "refreshToken": "r", "expiresAt": ends } })
        .to_string(),
    )
    .unwrap();
    scratch
      .run(
        r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at",
             "owner_account")
           VALUES ($1, $2, $3, 1, 'directory', $4, 1, $5)
           ON CONFLICT ("id") DO UPDATE SET "name" = $2, "place" = $3, "credential_path" = $4, "owner_account" = $5"#,
        vec![
          id.into(),
          name.into(),
          place.into(),
          login.to_string_lossy().into_owned().into(),
          crate::support::grounds::SEED_OWNER.into(),
        ],
      )
      .await;
  }

  item_names(scratch, "claude-code", ITEM_MODEL).await;
  ground
}

// The notes the job's log holds, in the order they were written.
async fn job_notes(scratch: &Scratch) -> Vec<String> {
  store::all(
    scratch.db(),
    r#"SELECT "text" FROM "agent_log" WHERE "job_id" = 7 AND "kind" = 'note' ORDER BY "id""#,
    vec![],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| row.try_get("", "text").unwrap())
  .collect()
}

// A job whose first Claude account answers with the firewall's 403 goes out again, in the same send, on the
// next account: the refusing account rests alone, the job's log names it and its words, its roads keep the
// account it moved to with that refusal as the reason, its prompt there says it continues the work, and its
// report says where it ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_first_account_answers_a_403_goes_out_on_the_next_with_the_refusal_named() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let mut carrier = Walks {
    ground: &ground,
    refusing: vec!["default"],
    sends: vec![],
  };

  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None), "the job answered on the next account");

  let send = &carrier.sends[..];
  let refused = format!("Claude account claude-01 (default) refused the send: \"{CLOUDFLARE}\"");

  assert_eq!(send.len(), 1, "one send, carried across the accounts inside it");
  assert_eq!(send[0].iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ["default", "second"]);
  assert_eq!(send[0][0].1, job().prompt, "the first account takes the job's own prompt");
  // The login left cannot be asked, so its run log stands as the handoff the next login's send opens on.
  assert!(send[0][1].1.starts_with("## The last session's handoff"), "{}", send[0][1].1);
  assert!(
    send[0][1].1.contains("\n\nThis job already ran on claude-code · item-model (default)"),
    "{}",
    send[0][1].1
  );
  assert!(send[0][1].1.contains(&refused), "{}", send[0][1].1);
  assert!(send[0][1].1.ends_with(job().prompt), "{}", send[0][1].1);

  assert_eq!(
    job_notes(&scratch).await,
    [format!("{refused}. The job goes out again on Claude account second.")]
  );

  let roads: serde_json::Value =
    serde_json::from_str(&job_column(&scratch, "roads").await.unwrap()).unwrap();

  assert_eq!(roads[0]["account"], "default");
  assert_eq!(roads[1]["account"], "second");
  assert_eq!(roads[1]["model"], ITEM_MODEL);
  assert_eq!(roads[1]["reason"], refused.as_str());

  let report = report.unwrap_or_default();

  assert!(report.starts_with("Done."), "{report}");
  assert!(
    report.contains("claude-code · item-model (default) until it stopped answering"),
    "{report}"
  );

  let rest: Option<String> = store::one(
    scratch.db(),
    r#"SELECT "value" FROM "settings" WHERE "key" = 'rest_until:default'"#,
    vec![],
  )
  .await
  .unwrap()
  .map(|row| row.try_get("", "value").unwrap());

  assert!(rest.is_some(), "the refusing account rests");
  assert_eq!(
    store::one(
      scratch.db(),
      r#"SELECT 1 AS "one" FROM "settings" WHERE "key" = 'rest_until:second'"#,
      vec![]
    )
    .await
    .unwrap()
    .map(|_| ()),
    None,
    "no other account rests for it"
  );
}

// A job every Claude account of which answers with the firewall's 403 ends failed, on the login failure naming
// each account and its words and saying a person must sign in, never on the last refusal's bare line and never
// waiting for the refusals' rests to end; its log names each refusal, that no account is left, and the
// failure its road stopped on.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_every_claude_account_of_which_refuses_ends_on_the_login_failure_a_person_settles() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  seat_holds_no_road(&scratch).await;
  let mut carrier = Walks {
    ground: &ground,
    refusing: vec!["default", "second"],
    sends: vec![],
  };

  let ended = tokio::time::timeout(Duration::from_secs(20), carry_job(&ground, &job(), &mut carrier)).await;
  let (state, outcome, report, _) =
    ended.expect("the job ends rather than waits").unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome.as_deref()), ("ended", Some("failed")));
  assert_eq!(carrier.sends.len(), 1, "one send, on every account");
  assert_eq!(
    carrier.sends[0].iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
    ["default", "second"]
  );

  let report = report.unwrap_or_default();
  let failure = format!(
    "claude coder: every Claude account of the road refused this run, and a person must sign in to each \
     again: claude-01 (default) answered \"{CLOUDFLARE}\"; second answered \"{CLOUDFLARE}\""
  );

  assert!(report.starts_with(&failure), "{report}");
  let refused = |account: &str| format!("Claude account {account} refused the send: \"{CLOUDFLARE}\"");

  assert_eq!(
    job_notes(&scratch).await,
    [
      format!("{}. The job goes out again on Claude account second.", refused("claude-01 (default)")),
      format!("{}. No Claude account of the road is left.", refused("second")),
      format!("The job's road claude-code · item-model (second) stopped answering: {failure}"),
    ]
  );
  assert_eq!(job_column(&scratch, "held_for").await, None, "it never waited");
}

// A store whose order is DeepSeek, its key in place, then Claude Code on its one seeded login, and a job in a
// repository's checkout on it; every other provider is missing on a machine with nothing on its path.
async fn standing(scratch: &Scratch, home: &std::path::Path) -> Ground {
  standing_naming(scratch, home, &std::collections::BTreeMap::new()).await
}

// The worker seats and the seeded Claude login are one person's, and job 7 runs on the first seat where no test names
// another: a job walks the logins of its seat's owner (docs/supply.md, 「Who owns a login」).
async fn owned_by_one_person(scratch: &Scratch) {
  crate::support::grounds::own_seeded_login(scratch.db()).await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "owner_account" = $1 WHERE "role" = 'worker' AND "owner_unit" IS NULL"#,
      vec![crate::support::grounds::SEED_OWNER.into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" =
           (SELECT "name" FROM "role_agents" WHERE "role" = 'worker' ORDER BY "name" LIMIT 1)
         WHERE "id" = 7 AND "item_agent" IS NULL"#,
      vec![],
    )
    .await;
}

// The seat job 7 runs on holds no road of its own, so the job has no road of its seat's to move along.
async fn seat_holds_no_road(scratch: &Scratch) {
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL, "fallbacks" = '[]'
         WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
      vec![],
    )
    .await;
}

// The same store and job, on a ground that names the peers a test stands in for.
async fn standing_naming(
  scratch: &Scratch,
  home: &std::path::Path,
  peers: &std::collections::BTreeMap<String, String>,
) -> Ground {
  let data = home.join("data");
  let env = data.join("env");

  std::fs::create_dir_all(&env).unwrap();
  for (name, key) in [("deepseek.key", "a key\n"), ("llm-gateway.key", "a key\n")] {
    let file = env.join(name);

    std::fs::write(&file, key).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
  }

  let members = data.join("llm-gateway");

  std::fs::create_dir_all(&members).unwrap();
  std::fs::write(
    members.join("members.json"),
    r#"[{"name":"deepseek-flash","road":"deepseek","provider":"deepseek","model":"deepseek-flash","api_base":"https://api.deepseek.com/v1","key_file":"deepseek.key","context_tokens":1048576,"answer_tokens":32768,"thinking":true}]"#,
  )
  .unwrap();

  let order: Vec<OrderEntry> = ["deepseek", "claude-code", "codex", "openrouter", "registered"]
    .iter()
    .map(|name| OrderEntry {
      name: (*name).to_owned(),
      enabled: true,
    })
    .collect();

  // A road through agency's gateway is looked at there before a job goes out on it again; the gateway is a
  // stand-in that answers, never the machine's own.
  let gateway = gateway_answering(Arc::new(AtomicU16::new(200)), Arc::default()).await;
  let mut peers = peers.clone();

  peers.insert("BMO_LLM_GATEWAY_URL".to_owned(), gateway);

  let ground = ground_naming(scratch.db().clone(), home, &peers);

  store::seed::settle(scratch.db(), &deployment(&ground.machine())).await.unwrap();
  signed_in(&machine_config_dir(&ground.machine()));
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  set_provider_order(scratch.db(), &order).await.unwrap();
  std::fs::create_dir_all(home.join("helper")).unwrap();
  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "token_count", "started_at", "prompt")
         VALUES (7, 70, 1, 'harness', 1, 'helper', 'running', 0, 0, '# An item')"#,
      vec![],
    )
    .await;
  owned_by_one_person(scratch).await;

  ground
}

// A stand-in for agency's model gateway whose model list answers the status `status` holds at each look, the
// looks counted in `looks`.
async fn gateway_answering(status: Arc<AtomicU16>, looks: Arc<AtomicUsize>) -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().route(
    "/v1/models",
    axum::routing::get(move || async move {
      looks.fetch_add(1, Ordering::SeqCst);

      axum::http::StatusCode::from_u16(status.load(Ordering::SeqCst)).unwrap()
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  base
}

fn job() -> Carried<'static> {
  Carried {
    id: 7,
    worker: "helper",
    holder: "harness",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_road_that_stopped_answering_leaves_the_job_s_run_log_as_the_handoff_the_next_road_opens_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-7".to_owned(),
    chat_id: None,
    job_id: Some(7),
  });

  // The first road's session logged where the work stood before its road stopped answering.
  log
    .write(
      scratch.db(),
      agency_server::run_log::lines::Line {
        kind: "text",
        text: "Edited src/area.rs; its tests still fail.".to_owned(),
        ..Default::default()
      },
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  // The send on the next road opens on the handoff, ahead of the line saying it continues the work.
  let next = &carrier.sends[1].2;
  let opened = next.find("## The last session's handoff").expect("the handoff opens the send");

  assert!(next.contains("Edited src/area.rs; its tests still fail."), "{next}");
  assert!(opened < next.find("already ran on deepseek").unwrap(), "{next}");
  assert!(next.ends_with(job().prompt), "{next}");

  // The handoff stands on the item as a note of its own kind, said to come from the run log.
  let notes = peers.lock().unwrap().notes.get(&70).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(notes[0]["labels"], json!({ "kind": "handoff", "job": "7", "source": "log" }));
  assert!(
    notes[0]["text"].as_str().unwrap().contains("Edited src/area.rs; its tests still fail."),
    "{notes:?}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_whose_road_stopped_answering_goes_out_again_on_the_next_road_and_says_so() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(
    carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
    vec!["deepseek", "claude-code"]
  );
  assert_eq!(carrier.sends[0].2, job().prompt, "the first road takes the job's own prompt");
  assert!(carrier.sends[1].2.contains("already ran on deepseek"), "{}", carrier.sends[1].2);
  assert!(carrier.sends[1].2.ends_with(job().prompt), "{}", carrier.sends[1].2);

  let report = report.unwrap_or_default();

  assert!(report.starts_with("Done."), "{report}");
  assert!(report.contains("The job ran on deepseek"), "{report}");

  let roads: String = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "roads")
    .unwrap();
  let roads: serde_json::Value = serde_json::from_str(&roads).unwrap();

  assert_eq!(roads[0]["provider"], "deepseek");
  assert_eq!(roads[0]["reason"], serde_json::Value::Null);
  assert_eq!(roads[1]["provider"], "claude-code");
  assert_eq!(roads[1]["reason"], "the login's window is full");
}

// A job carried with one send its carrier answers `answer` with: the outcome and report that send leaves.
async fn ended_with(answer: &str) -> (Option<String>, String) {
  ended_as(SendEnd::answered("job-7", answer)).await
}

// A job carried with one send that ends as `end`: the outcome and report that send leaves.
async fn ended_as(end: SendEnd) -> (Option<String>, String) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([end]),
    sends: vec![],
  };
  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  (outcome, report.unwrap_or_default())
}

/// an answer that is a tool call written as text is no report, and an ordinary answer still stands as one
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_written_as_a_tool_call_leaves_no_report_and_an_ordinary_answer_stands() {
  let raw = "<tool_call><function=Read><parameter=file_path>/tmp/one</parameter></function></tool_call>";
  let (outcome, report) = ended_with(raw).await;

  assert_eq!(outcome.as_deref(), Some("failed"));
  assert!(!report.contains("<tool_call>"), "the call's own text is no report: {report}");
  assert!(report.contains("tool call written as text"), "{report}");

  let (outcome, report) = ended_with("The work is done.").await;

  assert_eq!(outcome, None);
  assert_eq!(report, "The work is done.");
}

/// a round whose sends ended on the job's own background work, each woken by that work's notice, reports, through
/// the Claude Code carrier's end, the words its last send ended on alone
#[tokio::test(flavor = "multi_thread")]
async fn a_round_of_sends_ended_on_background_work_reports_its_last_send_alone() {
  let sends = [
    ("Leaving the check running; ending the send.", Opened::Handed),
    ("The check returned exit 0. Leaving the close running.", Opened::Program),
    ("The work is done.", Opened::Program),
  ];
  let reply = Reply {
    text: sends.iter().map(|(text, _)| *text).collect::<Vec<_>>().join("\n\n"),
    answers: sends
      .iter()
      .map(|(text, opened)| SpannedAnswer {
        text: (*text).into(),
        opened: *opened,
        ended_at: None,
      })
      .collect(),
    ..Reply::default()
  };
  let end = ended("job-7", Ok(Settled::Answered(Box::new(reply))), Beside::default());

  assert_eq!(ended_as(end).await, (None, "The work is done.".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_out_at_most_once_on_each_provider_and_then_ends_as_its_last_send_did() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), limit(), SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 2, "each provider once");
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert!(report.unwrap_or_default().contains("The job ran on deepseek"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_of_the_work_itself_moves_nothing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", "the tests failed: 3 of 40", None)]),
    sends: vec![],
  };

  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 1);
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert_eq!(report.as_deref(), Some("the tests failed: 3 of 40"));
}

// The job's row naming the model its item names, and its repository pinned to DeepSeek.
async fn item_names(scratch: &Scratch, provider: &str, model: &str) {
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_provider" = $1, "item_model" = $2 WHERE "id" = 7"#,
      vec![provider.to_owned().into(), model.to_owned().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "pinned_provider" = 'deepseek', "pinned_model" = 'deepseek-flash'
         WHERE "name" = 'helper'"#,
      vec![],
    )
    .await;
}

async fn job_column(scratch: &Scratch, column: &str) -> Option<String> {
  store::one(scratch.db(), &format!(r#"SELECT "{column}" FROM "jobs" WHERE "id" = 7"#), vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", column)
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_item_names_its_model_goes_out_on_it_over_the_pin_and_never_moves_off_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  item_names(&scratch, "claude-code", "item-model").await;
  seat_holds_no_road(&scratch).await;

  let (_, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("claude-code", "item-model")],
    "the item's model alone, over the pin, and nothing after its road stopped answering"
  );
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("item"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_item_s_model_cannot_answer_is_held_with_the_reason_and_never_falls_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 0.0).await;

  let held_written = tokio::time::timeout(std::time::Duration::from_secs(30), async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
  });

  let asked = job();

  tokio::select! {
    _ = carry_job(&ground, &asked, &mut carrier) => panic!("the job waits for its item's model"),
    written = held_written => written.expect("the hold is written"),
  }

  assert!(carrier.sends.is_empty(), "no send went out on another road: {:?}", carrier.sends);

  let held = job_column(&scratch, "held_for").await.unwrap_or_default();

  assert!(held.contains("balance is spent"), "{held}");
}

// A job whose road cannot answer as it starts waits held with the reason, its item's orderer told once, and
// goes out as soon as a quota move says its road answers again, not at the policy's clock.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_road_cannot_answer_is_told_once_and_goes_out_as_its_road_reopens() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let _ = standing(&scratch, home.path()).await;
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = {
    let service = Service::new(scratch.db().clone(), Config::read(|_| None).unwrap());
    let mut env = vec![
      ("HOME".to_owned(), home.path().to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/nowhere".to_owned()),
    ];

    env.extend(vars);
    Ground::new(&service, &Machine::with_env(env, home.path().join("data")), None)
  };
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", serde_json::json!({ "scope": "-400" })));
  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 0.0).await;

  let started = std::time::Instant::now();
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    deepseek_balance(&ground, 5.0).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "login-a",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen);
  let (_, outcome, _, _) = carried.unwrap().expect("an end");

  assert_eq!(outcome, None, "the send answered: {:?}", carrier.sends);
  assert_eq!(carrier.sends.len(), 1);
  assert!(
    started.elapsed() < std::time::Duration::from_secs(30),
    "woken by the move, not the clock"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(told[0]["kind"], "job-waiting:70");
  assert!(told[0]["said"]["order"].as_str().unwrap().contains("balance is spent"), "{told:?}");
}

// A job waiting for a road gives the seat it held back as the wait begins, so its agent is free for another job, and
// goes out as the road opens (docs/role-agents.md, 「When an agent is busy」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_for_a_road_gives_its_seat_back_and_goes_out_as_the_road_opens() {
  use agency_server::order_run::dispatch;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };
  let agent = job_column(&scratch, "item_agent").await.expect("job 7 names its agent");
  let path = home.path().join("helper").to_string_lossy().into_owned();
  let owner = crate::support::grounds::SEED_OWNER.to_string();
  let asked = dispatch::Asked {
    request_key: "job-7-1-1".to_owned(),
    owner: format!("{}7", dispatch::JOB_OWNER),
    wanted: dispatch::Wanted {
      role: "worker",
      path: Some(&path),
      fixed: None,
      agent: Some(&agent),
    },
    place_key: Some("helper"),
    account: Some(&owner),
    ..dispatch::Asked::default()
  };

  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 5.0).await;

  let held =
    crate::support::grounds::let_in_seat(agency_jobs::control::work::job_seat(&ground, 7, &asked)).await;

  assert_eq!(held.state, "active");
  assert!(
    agency_server::agent_capacity::carried(&ground.db, Some(&agent))
      .await
      .unwrap()
      .of(&agent)
      .len()
      == 1
  );
  deepseek_balance(&ground, 0.0).await;

  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The hold is written first and the seat is given back right after it.
    loop {
      let state = dispatch::request(&ground.db, &held.token).await.unwrap().unwrap().state;

      if state != "active" {
        break;
      }

      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
      agency_server::agent_capacity::carried(&ground.db, Some(&agent))
        .await
        .unwrap()
        .takes_more(&agent),
      "its agent is free while the job waits"
    );

    deepseek_balance(&ground, 5.0).await;
    ground.events.publish(DeploymentResting::of(RestKind::Limit, "login-a", 0));
  };
  let carried_job = job();
  let carrying =
    tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &carried_job, &mut carrier));
  let (carried, ()) = tokio::join!(carrying, reopen);

  carried.expect("the job goes out as the road opens").unwrap().expect("an end");
  assert_eq!(carrier.sends.len(), 1, "it went out once the road opened");
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// The job's agent rests at peak, and DeepSeek, its road, is at its peak all day.
async fn rests_at_deepseek_s_peak(scratch: &Scratch, fallbacks: &str) {
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'deepseek', "model" = 'deepseek-flash', "fallbacks" = $1,
           "road_in_use" = NULL, "peak_rest" = 1
         WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
      vec![fallbacks.into()],
    )
    .await;
  scratch
    .run(
      r#"WITH "added" AS (
           INSERT INTO "rest_windows" ("days", "starts", "ends", "timezone", "updated_at")
             VALUES ('[1,2,3,4,5,6,7]', '00:00', '00:00', 'UTC', 0) RETURNING "id")
         INSERT INTO "rest_window_providers" ("window_id", "provider") SELECT "id", 'deepseek' FROM "added""#,
      vec![],
    )
    .await;
}

// A stage not yet under way passes the road at its peak for another of its agent's, which leaves the agent's road in
// use where it was; one already under way goes on through the peak (docs/peak-hours.md).
#[tokio::test(flavor = "multi_thread")]
async fn a_new_stage_passes_a_road_at_its_peak_and_one_under_way_goes_on_through_it() {
  for (begun, provider) in [(false, "claude-code"), (true, "deepseek")] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let ground = standing(&scratch, home.path()).await;
    let mut carrier = Ends {
      ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
      sends: vec![],
    };

    item_names(&scratch, "deepseek", "deepseek-flash").await;
    deepseek_balance(&ground, 5.0).await;
    rests_at_deepseek_s_peak(&scratch, r#"[{"provider":"claude-code","model":"claude-opus-4-6"}]"#).await;
    scratch
      .run(
        r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = 7"#,
        vec![
          json!({ "1": { "role": null, "agent": null, "provider": null, "model": null, "begun": begun } })
            .to_string()
            .into(),
        ],
      )
      .await;

    tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &job(), &mut carrier))
      .await
      .expect("the job waits for no road")
      .unwrap()
      .expect("an end");

    assert_eq!(carrier.sends.len(), 1);
    assert_eq!(carrier.sends[0].0.provider, provider, "begun: {begun}");

    let agent = job_column(&scratch, "item_agent").await.unwrap();
    let held = agency_server::role_agents::named(&ground.db, &agent).await.unwrap().unwrap();

    assert_eq!(held.road().map(|road| road.provider), Some("deepseek".to_owned()), "begun: {begun}");
    assert_eq!(
      job_notes(&scratch).await.iter().any(|note| note.contains("fallback road claude-code")),
      !begun,
      "begun: {begun}"
    );
  }
}

// With no other road, a new stage waits out the peak and goes out once it is over.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_stage_with_no_road_off_peak_waits_and_goes_out_as_the_peak_ends() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };

  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 5.0).await;
  rests_at_deepseek_s_peak(&scratch, "[]").await;

  let over = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let held = job_column(&scratch, "held_for").await.unwrap_or_default();

    assert!(held.contains("peak hours"), "{held}");
    scratch.run(r#"DELETE FROM "rest_windows""#, vec![]).await;
    ground.events.publish(DeploymentResting::of(RestKind::Limit, "login-a", 0));
  };
  let carried_job = job();
  // Bounded whole: the wait for the hold ends with the test where the job never takes one.
  let both = async { tokio::join!(carry_job(&ground, &carried_job, &mut carrier), over) };
  let (carried, ()) = tokio::time::timeout(Duration::from_secs(60), both)
    .await
    .expect("the job goes out as the peak ends");

  carried.unwrap().expect("an end");
  assert_eq!(carrier.sends.len(), 1);
  assert_eq!(carrier.sends[0].0.provider, "deepseek");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_for_a_road_leaves_the_wait_marked_moved_when_its_agent_is_deleted() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await.with_road_wait(Duration::from_millis(20));
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };
  let agent = job_column(&scratch, "item_agent").await.expect("job 7 names its agent");

  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 0.0).await;

  let delete = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch
      .run(r#"DELETE FROM "role_agents" WHERE "name" = $1"#, vec![agent.clone().into()])
      .await;
    ground.events.publish(DeploymentResting::of(RestKind::Limit, "login-a", 0));
  };
  let carried_job = job();
  let carrying =
    tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &carried_job, &mut carrier));
  let (carried, ()) = tokio::join!(carrying, delete);

  assert!(carried.expect("the wait is left").unwrap().is_none(), "the send is handed back");
  assert!(carrier.sends.is_empty(), "no send went out");
  assert!(
    agency_server::queue::stops::job_move_reason(&ground.db, 7).await.unwrap().is_some(),
    "the job is marked moved so its stage settles on another seat"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_in_its_agent_s_line_leaves_it_marked_moved_when_the_agent_is_deleted() {
  use agency_server::order_run::dispatch;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let agent = job_column(&scratch, "item_agent").await.expect("job 7 names its agent");
  let path = home.path().join("helper").to_string_lossy().into_owned();
  let owner = crate::support::grounds::SEED_OWNER.to_string();
  let asked = dispatch::Asked {
    request_key: "job-7-1-1".to_owned(),
    owner: format!("{}7", dispatch::JOB_OWNER),
    wanted: dispatch::Wanted {
      role: "worker",
      path: Some(&path),
      fixed: None,
      agent: Some(&agent),
    },
    place_key: Some("helper"),
    account: Some(&owner),
    ..dispatch::Asked::default()
  };

  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('held-other', 'held-other', 'job-1', 'job', 'worker', '/elsewhere/', 'deepseek',
           'deepseek-flash', '', 1, 'active', 0, 'foreground', $1)"#,
      vec![agent.clone().into()],
    )
    .await;

  let delete = async {
    loop {
      let waiting = scratch
        .count(
          r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-7' AND "state" = 'waiting'"#,
          vec![],
        )
        .await;

      if waiting > 0 {
        break;
      }

      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch
      .run(r#"DELETE FROM "role_agents" WHERE "name" = $1"#, vec![agent.clone().into()])
      .await;
  };
  let asking =
    tokio::time::timeout(Duration::from_secs(30), agency_jobs::control::work::job_seat(&ground, 7, &asked));
  let (seat, ()) = tokio::join!(asking, delete);

  assert!(seat.expect("the wait is left").unwrap().is_none(), "no seat is given");
  assert!(agency_server::queue::stops::job_move_reason(&ground.db, 7).await.unwrap().is_some());
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-7' AND "state" = 'waiting'"#,
        vec![]
      )
      .await,
    0,
    "its ask is given back"
  );
}

// A job in its agent's line while another job keeps the agent names that job, and once it has waited past the
// policy's span its stage is offered to a free seat and told once; its own agent freeing first still takes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_long_for_a_busy_agent_offers_its_stage_and_still_takes_the_agent_that_frees() {
  use agency_jobs::queue::stage_waits;
  use agency_server::order_run::dispatch;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let agent = job_column(&scratch, "item_agent").await.expect("job 7 names its agent");
  let path = home.path().join("helper").to_string_lossy().into_owned();
  let owner = crate::support::grounds::SEED_OWNER.to_string();
  let asked = dispatch::Asked {
    request_key: "job-7-1-1".to_owned(),
    owner: format!("{}7", dispatch::JOB_OWNER),
    wanted: dispatch::Wanted {
      role: "worker",
      path: Some(&path),
      fixed: None,
      agent: Some(&agent),
    },
    place_key: Some("helper"),
    account: Some(&owner),
    ..dispatch::Asked::default()
  };
  let pipeline = agency_jobs::pipeline_graph::default();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(2), 3).unwrap();
  let seats = serde_json::json!({ "place": "global", "stages": { "implementation": { "agent": agent } } });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stages" = '["one","two","three"]', "review_stage" = 2, "review_nodes" = $1,
           "stage_seats" = $2 WHERE "id" = 7"#,
      vec![serde_json::to_string(&nodes).unwrap().into(), seats.to_string().into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt")
         VALUES (1, 5235, 2, 'harness', 2, 'elsewhere', 'running', 0, 'work')"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('held-other', 'held-other', 'job-1', 'job', 'worker', '/elsewhere/', 'deepseek',
           'deepseek-flash', '', 1, 'active', 0, 'foreground', $1)"#,
      vec![agent.clone().into()],
    )
    .await;

  let words = format!("worker agent {agent} is on Job#5235");
  let waiting = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(job_column(&scratch, "held_for").await.as_deref(), Some(words.as_str()));
    let told = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 7 AND "wait_unowed_at" IS NOT NULL"#;

    assert!(
      stage_waits::every(scratch.db()).await.unwrap().is_empty(),
      "nothing is offered before the span"
    );
    assert_eq!(scratch.count(told, vec![]).await, 0, "nothing is told before the span");

    let span = policy::job_review::JOB_REVIEW.busy_seat_offer_seconds * 1000;

    scratch
      .run(
        r#"UPDATE "jobs" SET "wait_since" = $1 WHERE "id" = 7"#,
        vec![(now_ms() - span - 1).into()],
      )
      .await;

    while scratch.count(told, vec![]).await == 0 {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let offered = stage_waits::read(scratch.db(), 7, "implementation").await.unwrap().expect("offered");

    assert_eq!((offered.busy.as_deref(), offered.role.as_str()), (Some(agent.as_str()), "coder"));
    assert_eq!(job_column(&scratch, "held_for").await.as_deref(), Some(words.as_str()));

    scratch
      .run(r#"DELETE FROM "role_slot_requests" WHERE "token" = 'held-other'"#, vec![])
      .await;
  };
  let asking =
    tokio::time::timeout(Duration::from_secs(30), agency_jobs::control::work::job_seat(&ground, 7, &asked));
  let watched = tokio::time::timeout(Duration::from_secs(20), waiting);
  let (seat, watched) = tokio::join!(asking, watched);

  watched.expect("the offer is seen in time");

  assert!(
    seat.expect("the freed agent is taken").unwrap().is_some(),
    "its own agent takes the job"
  );
  assert!(
    stage_waits::every(scratch.db()).await.unwrap().is_empty(),
    "the offer goes with the wait"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_its_role_s_order_or_its_repository_s_pin_says_which_chose_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let answered = || Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let mut carrier = answered();

  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("order"));

  scratch
    .run(
      r#"UPDATE "repositories" SET "pinned_provider" = 'claude-code', "pinned_model" = 'pinned-model'
         WHERE "name" = 'helper'"#,
      vec![],
    )
    .await;

  let mut carrier = answered();

  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");
  assert_eq!(carrier.sends[0].0.model, "pinned-model");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("pin"));
}

// A job of a role whose switched-on agents all name no road goes out on the road of the supervisor that asks
// it, at that supervisor's effort, and the road it went out on is kept on the job
// (docs/provider-order.md, 「Runs on another's road」; docs/role-agents.md, 「Which agent
// a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_of_a_role_whose_agents_name_no_road_goes_out_on_the_road_of_the_supervisor_that_asks_it() {
  use crate::support::supply::Consumer;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  // The asking supervisor is a person's, whose job goes out on their own key, the source their order holds.
  let consumer = Consumer::stand().await;

  consumer.register(&ground);
  consumer.answers("order", json!({ "sources": ["personal"] }));
  scratch
    .run(
      r#"INSERT INTO "personal_supply" ("owner_account", "road", "secret", "place", "added_at")
         VALUES ($1, 'deepseek', 'key', 1, 0)"#,
      vec![crate::support::rows::OWNER.into()],
    )
    .await;

  // The worker's agents are switched on and name no road.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL WHERE "role" = 'worker'"#,
      vec![],
    )
    .await;
  // The supervisor that asks stands on DeepSeek's flash model at the high effort.
  crate::support::rows::supervisor(
    scratch.db(),
    "asking",
    &[
      ("provider", "deepseek".into()),
      ("model", "deepseek-flash".into()),
      ("effort", "high".into()),
    ],
  )
  .await;
  scratch
    .run(r#"UPDATE "jobs" SET "holder_name" = 'asking' WHERE "id" = 7"#, vec![])
    .await;
  deepseek_balance(&ground, 5.0).await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let carried = Carried {
    id: 7,
    worker: "helper",
    holder: "asking",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  };
  let (state, outcome, _, _) = carry_job(&ground, &carried, &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));

  let (taken, entry, _) = &carrier.sends[0];

  assert_eq!((taken.provider.as_str(), taken.model.as_str()), ("deepseek", "deepseek-flash"));
  assert_eq!(entry.effort.as_deref(), Some("high"), "the supervisor's effort");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("order"));

  let roads: String = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "roads")
    .unwrap();
  let roads: serde_json::Value = serde_json::from_str(&roads).unwrap();

  assert_eq!(roads[0]["provider"], "deepseek");
  assert_eq!(roads[0]["model"], "deepseek-flash");
  consumer.down().await;
}

// A job on a registered model whose send answers the bench-lock 503 holds rather than ending: the provider's
// sentence stands as its `heldFor`, its item's lease is renewed while it holds, and once the answer's block
// opens it goes out again on the same road and the same session, opening on the line that it continues its
// work, and answers (docs/cache-fallback.md, 「Who receives that failure」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_registered_road_answers_503_holds_and_goes_out_again_on_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let busy = "API Error: 503 litellm.ServiceUnavailableError: DeepseekException - Service is too busy.";

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", json!({ "scope": "-400" })));
  peers.lock().unwrap().leases.insert(1);
  registered(&scratch, &home.path().join("data"), "a-registration").await;
  item_names(&scratch, "registered", "a-registration").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", busy, None), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let carried_job = job();

  let (carried, held) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let held = job_column(&scratch, "held_for").await.unwrap_or_default();

    // The item's lease is renewed while the job holds, as the pass does on its clock.
    let renewed = agency_jobs::job_leases::pass(scratch.db(), &vars, std::path::Path::new("/nonexistent"))
      .await
      .unwrap();

    assert_eq!(renewed, vec![(7, agency_jobs::job_leases::Kept::Renewed)]);
    assert!(
      peers
        .lock()
        .unwrap()
        .calls
        .iter()
        .any(|call| call.method.as_str() == "PATCH" && call.path == "/leases/1"),
      "the lease on the item stands through the wait"
    );

    // The provider answers again: the block its answer wrote is opened, and the road fact wakes the wait.
    for block in kept_blocks(scratch.db()).await.unwrap() {
      clear_block_by_id(scratch.db(), block.id).await.unwrap();
    }

    ground.events.publish(DeploymentResting::of(RestKind::Limit, "login-a", 0));
    held
  });

  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert!(held.contains("registered"), "the wait names the provider's road: {held}");
  assert!(held.contains("503"), "the wait names the provider's sentence: {held}");
  assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
  assert_eq!(report.as_deref(), Some("Done."));
  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("registered", "a-registration"), ("registered", "a-registration")],
    "the same road twice: the job never moved"
  );
  assert!(
    carrier.sends[1].2.contains("already ran on registered"),
    "the send it goes on with continues the work in the checkout: {}",
    carrier.sends[1].2
  );
  assert!(carrier.sends[1].2.ends_with(carried_job.prompt));
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_registered_road_s_block_opens_while_the_gateway_cannot_serve_holds_until_it_answers() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let status = Arc::new(AtomicU16::new(200));
  let looks = Arc::new(AtomicUsize::new(0));
  let gateway = gateway_answering(status.clone(), looks.clone()).await;
  let ground = standing_naming(&scratch, home.path(), &vars)
    .await
    .with_var("BMO_LLM_GATEWAY_URL", Some(&gateway))
    .with_road_wait(Duration::from_millis(20));
  let no_table = "API Error: 503 the gateway has no table to serve yet";

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", json!({ "scope": "-400" })));
  peers.lock().unwrap().leases.insert(1);
  registered(&scratch, &home.path().join("data"), "a-registration").await;
  item_names(&scratch, "registered", "a-registration").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", no_table, None), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let carried_job = job();

  let (carried, ()) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), async {
    let bounded = tokio::time::timeout(Duration::from_secs(30), async {
      while job_column(&scratch, "held_for").await.is_none() {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }

      // The gateway restarts with no table yet as the road's own block opens: the job stays held.
      status.store(503, Ordering::SeqCst);

      let before = looks.load(Ordering::SeqCst);

      for block in kept_blocks(scratch.db()).await.unwrap() {
        clear_block_by_id(scratch.db(), block.id).await.unwrap();
      }

      while looks.load(Ordering::SeqCst) < before + 3 {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }

      assert!(
        job_column(&scratch, "held_for").await.is_some(),
        "the job holds while the gateway cannot serve its road"
      );

      // The gateway answers again: the next look lets the job go out.
      status.store(200, Ordering::SeqCst);
    });

    bounded.await.expect("the job held and the gateway was looked at within the bound");
  });

  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
  assert_eq!(report.as_deref(), Some("Done."));
  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("registered", "a-registration"), ("registered", "a-registration")],
    "the same road twice: the job waited for the gateway and never moved"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// The registration a job's item names, with an address, so its provider offers it.
async fn registered(scratch: &Scratch, data: &Path, name: &str) {
  use agency_server::control::registry::change;

  let save = json!({
    "action": "save", "name": name, "model": "m", "contextTokens": 32_768, "answerTokens": 4_096,
  });
  let address = json!({
    "action": "set-address", "name": name, "node": "alpha",
    "url": "http://[::1]:9/v1/chat/completions", "key": null,
  });

  change(scratch.db(), data, &save).await.unwrap().unwrap();
  change(scratch.db(), data, &address).await.unwrap().unwrap();
}

#[test]
fn a_job_launched_again_is_told_it_continues_the_work_in_the_checkout() {
  let from = Road {
    provider: "deepseek".into(),
    model: "deepseek-v4-pro".into(),
    account: None,
  };
  let prompt = continued(&from, "its balance is spent", "# An item");

  assert!(prompt.contains("deepseek · deepseek-v4-pro"), "{prompt}");
  assert!(prompt.contains("its balance is spent"), "{prompt}");
  assert!(prompt.contains("checkout"), "{prompt}");
  assert!(prompt.ends_with("# An item"), "{prompt}");
}

// A repository whose base checkout stands on main and whose one support worktree is not there yet, and a job
// in that support checkout: the first road that can answer is the pane program's.
async fn support_standing(scratch: &Scratch, home: &Path) -> (Ground, PathBuf, PathBuf, String) {
  let data = home.join("data");
  let env = data.join("env");

  std::fs::create_dir_all(&env).unwrap();
  for (name, key) in [("deepseek.key", "a key\n"), ("llm-gateway.key", "a key\n")] {
    let file = env.join(name);

    std::fs::write(&file, key).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
  }

  let members = data.join("llm-gateway");

  std::fs::create_dir_all(&members).unwrap();
  std::fs::write(
    members.join("members.json"),
    r#"[{"name":"deepseek-flash","road":"deepseek","provider":"deepseek","model":"deepseek-flash","api_base":"https://api.deepseek.com/v1","key_file":"deepseek.key","context_tokens":1048576,"answer_tokens":32768,"thinking":true}]"#,
  )
  .unwrap();

  let order: Vec<OrderEntry> = ["deepseek", "claude-code", "codex", "openrouter", "registered"]
    .iter()
    .map(|name| OrderEntry {
      name: (*name).to_owned(),
      enabled: true,
    })
    .collect();
  let ground = ground_on(scratch.db().clone(), home);

  store::seed::settle(scratch.db(), &deployment(&ground.machine())).await.unwrap();
  signed_in(&machine_config_dir(&ground.machine()));
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  // The job names no account, so it walks the platform's seats alone.
  scratch
    .run(r#"UPDATE "role_agents" SET "owner_account" = NULL WHERE "role" = 'worker'"#, vec![])
    .await;
  set_provider_order(scratch.db(), &order).await.unwrap();

  let base = home.join("web");
  let cwd = home.join("web-w2");
  let mut init = Command::new("git");

  init.args(["init", "-q", "-b", "main"]).arg(&base);

  let done = init.output().unwrap();

  assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));

  std::fs::write(base.join("README.md"), "# The base\n").unwrap();
  std::fs::write(
    base.join("package.json"),
    r#"{"name":"support-test","scripts":{"worktree:setup":"touch setup-ran"}}"#,
  )
  .unwrap();
  git_in(&base, &["add", "-A"]);
  git_in(&base, &["commit", "-q", "-m", "the base"]);

  let head = git_in(&base, &["rev-parse", "HEAD"]);

  repository(scratch.db(), "web", &at(&base), &[]).await;
  supports(scratch.db(), "web", 1).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "token_count", "started_at", "prompt")
         VALUES (8, 80, 1, 'harness', 1, 'web-w2', 'running', 0, 0, '# An item')"#,
      vec![],
    )
    .await;

  (ground, base, cwd, head)
}

// A stand-in for the session: it takes the send only where the worktree already stands at the base's head.
struct Standing {
  at: PathBuf,
  head: String,
  providers: Vec<String>,
  stood: bool,
}

impl Carrier for Standing {
  async fn carry(&mut self, taken: &Road, _entry: &Entry, _prompt: &str) -> Result<SendEnd, String> {
    self.providers.push(taken.provider.clone());
    self.stood = self.at.join(".git").exists() && git_in(&self.at, &["rev-parse", "HEAD"]) == self.head;

    Ok(SendEnd::answered("job-8", "Done."))
  }
}

// A first launch on a fresh support makes its worktree from the base's main, sets it up by the
// repository's own script, and only then stands the pane program the first road goes through
// (docs/worker-slots.md, 「Names and places」); a worktree gone is made again at the next launch.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_launch_on_a_fresh_support_makes_its_worktree_before_the_pane_road_takes_the_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (ground, base, cwd, head) = support_standing(&scratch, home.path()).await;
  let job = || Carried {
    id: 8,
    worker: "web-w2",
    holder: "harness",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  };
  let mut carrier = Standing {
    at: cwd.clone(),
    head: head.clone(),
    providers: vec![],
    stood: false,
  };
  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(carrier.providers, vec!["deepseek"], "the first road is the pane program's");
  assert!(carrier.stood, "the worktree stood before the pane road's send was taken");
  assert!(cwd.join(".git").exists());
  assert!(cwd.join("setup-ran").exists(), "the repository's own setup ran in it");
  assert_eq!(git_in(&cwd, &["rev-parse", "HEAD"]), head, "detached at the base's main");

  // The worktree gone, the next launch makes it again by the same cut.
  git_in(&base, &["worktree", "remove", "--force", &at(&cwd)]);
  assert!(!cwd.exists());

  let mut again = Standing {
    at: cwd.clone(),
    head: head.clone(),
    providers: vec![],
    stood: false,
  };

  carry_job(&ground, &job(), &mut again).await.unwrap().expect("an end");

  assert!(again.stood, "a missing worktree is made again at the next launch");
  assert!(cwd.join(".git").exists());
  assert_eq!(git_in(&cwd, &["rev-parse", "HEAD"]), head);
}

// A job whose agent's own road cannot answer for a clear reason — its key file gone, read before anything goes out —
// moves onto the agent's fallback road, opening its send on the run log's handoff and keeping the road it moved
// to on its row; a job whose road refuses for no clear reason moves nowhere (docs/role-agents.md, 「An
// agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_agent_s_road_cannot_answer_for_a_clear_reason_goes_on_on_its_fallback_with_the_handoff()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "fallbacks" = '[{"provider":"claude-code","model":"claude-opus-4-6","effort":"high"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = 'deepseek', "item_model" = 'deepseek-flash'
         WHERE "id" = 7"#,
      vec![agent.clone().into()],
    )
    .await;

  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-7".to_owned(),
    chat_id: None,
    job_id: Some(7),
  });

  log
    .write(
      scratch.db(),
      agency_server::run_log::lines::Line {
        kind: "text",
        text: "Wrote the parser; the fixture still fails.".to_owned(),
        ..Default::default()
      },
    )
    .await;
  // The agent's own road has no credential on this machine now: a clear reason.
  std::fs::remove_file(home.path().join("data").join("env").join("deepseek.key")).unwrap();

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  let (taken, entry, prompt) = &carrier.sends[0];

  assert_eq!((taken.provider.as_str(), taken.model.as_str()), ("claude-code", "claude-opus-4-6"));
  assert_eq!(entry.effort.as_deref(), Some("high"), "the fallback's own effort goes with it");
  assert!(prompt.contains("## The last session's handoff"), "{prompt}");
  assert!(prompt.contains("Wrote the parser; the fixture still fails."), "{prompt}");
  assert!(prompt.contains("fallback road claude-code/claude-opus-4-6"), "{prompt}");
  assert!(prompt.ends_with(job().prompt), "{prompt}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_provider", "item_model" FROM "jobs" WHERE "id" = 7"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    (
      row.try_get::<String>("", "item_provider").unwrap(),
      row.try_get::<String>("", "item_model").unwrap()
    ),
    ("claude-code".to_owned(), "claude-opus-4-6".to_owned()),
    "the job's row names the road it stands on now"
  );
  assert!(
    cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains("claude-opus-4-6")),
    "the agent's cursor moves with the job onto the other model's road"
  );
  assert!(
    peers
      .lock()
      .unwrap()
      .notes
      .get(&70)
      .is_some_and(|notes| notes.iter().any(|note| note["labels"]["kind"] == "handoff")),
    "the handoff stands on the item"
  );
}

// Job 7 with a stage naming no agent, on two seats of the worker role: the first, by name, one its account may not
// take, the second its account's own, the first login ahead of the second.
async fn unnamed_on_two_logins(scratch: &Scratch, home: &Path) -> Arc<Ground> {
  let ground = two_logins(scratch, home).await;
  // Another person's login, signed in and open.
  let another = home.join("logins").join("another");

  std::fs::create_dir_all(&another).unwrap();
  std::fs::copy(home.join("logins").join("second").join(CREDENTIAL_FILE), another.join(CREDENTIAL_FILE))
    .unwrap();
  scratch
    .run(
      r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at",
           "owner_account")
         VALUES ('another', 'another', 3, 1, 'directory', $1, 1, $2)"#,
      vec![another.to_string_lossy().into_owned().into(), (crate::support::grounds::SEED_OWNER + 1).into()],
    )
    .await;

  crate::support::rows::seats(
    scratch.db(),
    "worker",
    &[("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL)],
  )
  .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'another', "owner_account" = $1 WHERE "name" = 'worker-01'"#,
      vec![(crate::support::grounds::SEED_OWNER + 1).into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'default',
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = 'worker-02'"#,
      vec![],
    )
    .await;
  let seats = json!({ "place": "todo", "account": crate::support::grounds::SEED_OWNER, "stages": {} });

  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = NULL, "stage_seats" = $1 WHERE "id" = 7"#,
      vec![seats.to_string().into()],
    )
    .await;

  ground
}

// The login rests at its limit for a day: a clear reason, read before anything goes out.
async fn rests(scratch: &Scratch, login: &str) {
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ($1, $2) ON CONFLICT ("key") DO UPDATE SET "value" = $2"#,
      vec![format!("rest_until:{login}").into(), until.to_string().into()],
    )
    .await;
}

// A job whose stage names no agent, its first login resting at its limit, moves on to the next road of the seats
// it may be let in on rather than waiting: the second login of its own account's seat, never the login of a seat
// its account may not take (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_stage_names_no_agent_falls_back_to_the_next_login_of_its_role_s_seats() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = unnamed_on_two_logins(&scratch, home.path()).await;

  rests(&scratch, "default").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &job(), &mut carrier))
    .await
    .expect("the job does not wait for its first login")
    .unwrap()
    .expect("an end");

  let (taken, _, prompt) = &carrier.sends[0];

  assert_eq!(taken.account.as_deref(), Some("second"), "the next login the job may walk");
  assert!(prompt.contains("fallback road claude-code/item-model"), "{prompt}");
  assert_eq!(job_column(&scratch, "held_for").await, None);

  let notes = job_notes(&scratch).await;

  assert!(
    notes.iter().any(|note| note.contains("fallback road claude-code/item-model")),
    "{notes:?}"
  );
}

// A job whose holder is no agent the store holds any more pays on the account its launch was for, which its stage
// seats keep: the supply it goes out on names that account, so the next login is walked as the owner's.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_holder_was_deleted_goes_on_to_the_next_login_on_the_account_its_launch_was_for() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = unnamed_on_two_logins(&scratch, home.path()).await;

  rests(&scratch, "default").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let deleted = Carried {
    holder: "deleted-seat",
    ..job()
  };

  tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &deleted, &mut carrier))
    .await
    .expect("the job does not wait for its first login")
    .unwrap()
    .expect("an end");

  assert_eq!(carrier.sends[0].0.account.as_deref(), Some("second"));

  let chosen = agency_server::supply::chosen_for(&ground.roots.data, &agency_server::supply::job_key(7))
    .expect("the job's supply is kept");

  assert_eq!(chosen.account, Some(crate::support::grounds::SEED_OWNER));
}

// A job held with every login of its seats resting goes out as soon as a later login reopens, the first still
// resting.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_on_every_login_goes_out_as_a_later_one_reopens() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = unnamed_on_two_logins(&scratch, home.path()).await;

  rests(&scratch, "default").await;
  rests(&scratch, "second").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch.run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:second'"#, vec![]).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "second",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::time::timeout(Duration::from_secs(60), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("the job goes out as its second login reopens");

  carried.unwrap().expect("an end");

  assert_eq!(carrier.sends[0].0.account.as_deref(), Some("second"));
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// A job whose item names a model another agent of the role holds first, on a login resting at its limit, goes out
// on its own agent's road for that model from its first send, with no line of moving and no handoff: the item's model
// is read off the role's first agent by name, whose login need not be the job's own agent's (docs/role-agents.md,
// 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_out_first_on_its_own_agent_s_road_for_its_item_s_model() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;

  // Two agents of the role on the item's model: the first, by name, on the first login, whose road the item's
  // model is read from; the job's own on the second login first, the first login behind it.
  crate::support::rows::seats(
    scratch.db(),
    "worker",
    &[("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL)],
  )
  .await;
  scratch
    .run(r#"UPDATE "role_agents" SET "account" = 'default' WHERE "name" = 'worker-01'"#, vec![])
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'second',
           "fallbacks" = '[{"provider":"claude-code","account":"default","model":"item-model"}]'
         WHERE "name" = 'worker-02'"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'worker-02' WHERE "id" = 7"#, vec![])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  let (taken, _, prompt) = &carrier.sends[0];

  assert_eq!(
    taken.account.as_deref(),
    Some("second"),
    "the job goes out on its own agent's road, which answers"
  );
  assert!(!prompt.contains("fallback road"), "no line of moving: {prompt}");
  assert!(!prompt.contains("## The last session's handoff"), "no handoff: {prompt}");
}

// A job that moved onto its agent's fallback road stands on it to its end: where the road it left is the same
// provider and model on another login, still resting at its limit, the job's next send goes out on the fallback's
// login again, with no second handoff and no second line of moving (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_its_agent_s_fallback_login_goes_out_on_it_again_on_its_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  // The agent's own road is Claude Code's model on the first login, its fallback the same model on the second.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $1 WHERE "id" = 7"#, vec![agent.clone().into()])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut first = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut first).await.unwrap().expect("an end");

  assert_eq!(
    first.sends[0].0.account.as_deref(),
    Some("second"),
    "the first send moved onto the fallback"
  );
  assert!(first.sends[0].2.contains("fallback road"), "{}", first.sends[0].2);

  let mut next = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done again.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

  let (taken, _, prompt) = &next.sends[0];

  assert_eq!(taken.account.as_deref(), Some("second"), "the job stays on the login it moved onto");
  assert!(!prompt.contains("## The last session's handoff"), "no second handoff: {prompt}");
  assert!(!prompt.contains("fallback road"), "no second line of moving: {prompt}");
}

// A send its provider refused for the credit spent — the Anthropic API's words, with no status — moves the job onto
// its agent's fallback road for the send after it, opening on the handoff, and the job goes on there to its end
// (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_send_its_provider_refused_for_spent_credit_goes_on_on_its_agent_s_fallback() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "fallbacks" = '[{"provider":"claude-code","model":"claude-opus-4-6"}]' WHERE "name" = $1"#,
      vec![agent.clone().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = 'deepseek', "item_model" = 'deepseek-flash' WHERE "id" = 7"#,
      vec![agent.clone().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([
      SendEnd::failed("job-7", "Credit balance is too low", None),
      SendEnd::answered("job-7", "Done."),
    ]),
    sends: vec![],
  };
  let ended = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 2, "the refused send, then one on the fallback");
  assert_eq!(carrier.sends[0].0.provider, "deepseek");
  assert_eq!(
    (carrier.sends[1].0.provider.as_str(), carrier.sends[1].0.model.as_str()),
    ("claude-code", "claude-opus-4-6")
  );
  assert!(carrier.sends[1].2.contains("## The last session's handoff"), "{}", carrier.sends[1].2);
  assert_eq!(ended.0, "ended", "the job ends as its send on the fallback did");
  let kept = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap();
  let roads: serde_json::Value =
    serde_json::from_str(&kept.try_get::<String>("", "roads").unwrap()).unwrap();
  assert!(
    roads[1]["reason"]
      .as_str()
      .is_some_and(|why| why.contains("fallback road claude-code/claude-opus-4-6")),
    "the road it moved to says why: {roads}"
  );
  assert!(ended.2.as_deref().is_some_and(|report| report.contains("Done.")), "{:?}", ended.2);
  assert!(
    cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains("claude-opus-4-6")),
    "the agent's cursor moves with the job onto the other model's road"
  );
}

// A job whose send on the fallback road it moved onto ends on a question nobody is coming to answer is not ended:
// it leaves that road, waits for its agent's first road held with the road wait while that road rests, and goes
// out on it once it reopens, opening on the handoff (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_its_fallback_road_cannot_carry_waits_for_its_first_road_and_goes_on_there() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $1 WHERE "id" = 7"#, vec![agent.into()])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([
      SendEnd {
        failure: Some(Failure::Person),
        ..SendEnd::of("job-7", agent_session::Outcome::Blocked)
      },
      SendEnd::answered("job-7", "Done."),
    ]),
    sends: vec![],
  };
  let reopen = async {
    while job_column(&scratch, "held_kind").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let held = (job_column(&scratch, "held_kind").await, job_column(&scratch, "state").await);

    scratch
      .run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:default'"#, vec![])
      .await;
    ground.events.publish(DeploymentResting::of(RestKind::Limit, "default", 0));
    held
  };
  let carried_job = job();
  let (carried, held) = tokio::time::timeout(Duration::from_secs(30), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("woken by the road reopening, not the clock");
  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert_eq!(held.0.as_deref(), Some("road"), "the job rests on the road wait");
  assert_ne!(held.1.as_deref(), Some("ended"), "the job did not end while it waited");
  assert_eq!(carrier.sends.len(), 2, "{:?}", carrier.sends);
  assert_eq!(
    carrier.sends[0].0.account.as_deref(),
    Some("second"),
    "the first send went out on the fallback"
  );
  assert_eq!(
    carrier.sends[1].0.account.as_deref(),
    Some("default"),
    "the job went back to its first road"
  );
  assert!(carrier.sends[1].2.contains("## The last session's handoff"), "{}", carrier.sends[1].2);
  assert_eq!(outcome, None, "the job ends on its answer, never blocked");
  assert!(report.as_deref().is_some_and(|report| report.contains("Done.")), "{report:?}");
  let kept = job_column(&scratch, "standing_road").await.expect("the road it set out on is kept");

  assert!(kept.contains(r#""account":"default""#) && kept.contains(r#""origin":true"#), "{kept}");
  assert_eq!(job_column(&scratch, "held_for").await, None);

  let mut next = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done again.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

  assert_eq!(
    next.sends[0].0.account.as_deref(),
    Some("default"),
    "the next send goes out on the road the job set out on"
  );
}

// The job's agent's first road names a key of an organisation's that the person's order keeps them off, which holds
// their own supply alone: the job leaves that road before anything goes out, for the reason the supply gives, and goes
// out on the next road of its list on the source its order holds, the seat owner's own login (docs/supply.md, 「A road
// naming a credential」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_road_names_a_credential_its_order_keeps_it_off_goes_out_on_the_next_road() {
  use crate::support::supply::Consumer;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let consumer = Consumer::stand().await;
  let key: i64 = store::one(
    scratch.db(),
    r#"INSERT INTO "personal_supply" ("owner_unit", "road", "secret", "place", "added_at")
       VALUES (4, 'deepseek', gen_random_uuid()::text, 1, 0) RETURNING "id""#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "id")
  .unwrap();

  // The job is one person's: its holder's and its seat's, whose own login the next road goes out on.
  crate::support::rows::supervisor(scratch.db(), "harness", &[]).await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = $1 WHERE "role" = 'worker' AND "provider" = 'deepseek'"#,
      vec![format!("key:{key}").into()],
    )
    .await;
  consumer.register(&ground);
  consumer.answers("order", json!({ "sources": ["personal"] }));

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(
    carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
    vec!["claude-code"],
    "nothing went out on the road naming the organisation's key"
  );
  assert!(report.unwrap_or_default().starts_with("Done."));
  consumer.down().await;
}

// A seat is let in on the login its road names, judged as the run that goes out there walks it, never on the logins
// no person owns: an agent whose own road names a person's login resting at its limit is let in on its fallback road
// naming another login of theirs that answers, while the one login no person owns waits for a person
// (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_seat_is_judged_on_the_login_its_road_names_and_falls_back_to_the_next_that_answers() {
  use agency_server::order_run::dispatch;
  use agency_server::order_run::dispatch::{Asked, Wanted, enqueue};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  // Both logins are the seat owner's own; the one login no person owns is offered to no run.
  scratch
    .run(
      r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at")
         VALUES ('spare', 'spare', 3, 1, 'directory', $1, 1)"#,
      vec![home.path().join("logins").join("spare").to_string_lossy().into_owned().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;

  // A request asks with no road or with the road its agent stands on named, as a job's launch does.
  let named = Entry {
    provider: "claude-code".to_owned(),
    account: None,
    model: ITEM_MODEL.to_owned(),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
    subagent_model: None,
  };
  let owner = crate::support::grounds::SEED_OWNER.to_string();
  let seat = async |key: &str, fixed: Option<Entry>| {
    let asked = Asked {
      request_key: format!("seat:{key}"),
      owner: format!("seat:{key}"),
      wanted: Wanted {
        role: "worker",
        path: None,
        fixed,
        agent: Some(&agent),
      },
      account: Some(&owner),
      ..Asked::default()
    };
    let held = enqueue(&ground, &asked, "job", async |_, _| Ok(())).await.unwrap();
    let role = agency_server::agent_roles::named(&ground.db, "worker").await.unwrap().unwrap();
    let seats = dispatch::seats_for(&ground, &held, &role).await.unwrap();

    dispatch::cancel_waiting(&ground.db, &ground.events, std::slice::from_ref(&held.token), "judged")
      .await
      .unwrap();
    seats.into_iter().find(|seat| seat.agent == agent).expect("the named agent's seat")
  };

  for (key, fixed) in [("answers", None), ("answers-named", Some(named.clone()))] {
    let first = seat(key, fixed).await;

    assert_eq!(
      first.road.as_ref().map(|road| road.account.as_deref()),
      Ok(Some("default")),
      "{key}: the login its own road names answers, so the seat takes it: {first:?}"
    );
  }

  // The first login rests at its limit for a day: a clear reason, so the seat takes the next road that answers.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  for (key, fixed) in [("rests", None), ("rests-named", Some(named.clone()))] {
    let moved = seat(key, fixed).await;

    assert_eq!(
      moved.road.as_ref().map(|road| road.account.as_deref()),
      Ok(Some("second")),
      "{key}: the seat falls back to the login of its next road: {moved:?}"
    );
    assert!(
      moved.fell_back.as_deref().is_some_and(|why| why.contains("(fallback 1)")),
      "{key}: {:?}",
      moved.fell_back
    );
  }
}

// 「Organisation supply」: a person who holds no Claude login of their own, under a unit that holds one and whose
// organisation supply the platform opens, has their job go out on Claude Code's road as the run's own start walks
// it, on the unit's login; with no organisation supply in their order the road carries none of it and the job goes
// out on nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_person_s_job_goes_out_on_their_organisation_s_login_where_their_own_carry_none() {
  for (sources, goes) in [(json!(["personal", "organisation"]), true), (json!(["personal"]), false)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let (address, serving) = crate::support::supply::account_service().await;
    let vars = std::collections::BTreeMap::from([
      ("WEB_ADDRESS".to_owned(), address),
      ("WEB_TOKEN".to_owned(), "chain".to_owned()),
    ]);
    let ground = standing_naming(&scratch, home.path(), &vars).await;
    let consumer = crate::support::supply::Consumer::stand().await;
    let mut carrier = Ends {
      ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
      sends: vec![],
    };

    // The job's seat is the person's, who holds no login of their own; the seeded login is the unit's on their path.
    scratch
      .run(
        r#"UPDATE "role_agents" SET "owner_account" = $1
           WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
        vec![crate::support::supply::PERSON.into()],
      )
      .await;
    scratch
      .run(
        r#"UPDATE "claude_accounts" SET "owner_account" = NULL, "owner_unit" = 4 WHERE "id" = $1"#,
        vec![agency_server::control::claude_accounts::SEED_ACCOUNT.into()],
      )
      .await;
    item_names(&scratch, "claude-code", ITEM_MODEL).await;
    seat_holds_no_road(&scratch).await;
    consumer.register(&ground);
    consumer.answers("order", json!({ "sources": sources }));
    consumer.answers(
      "reserve:organisation",
      json!({ "accepted": true, "reservation": "r-org", "amountUsd": 1.0, "expiresAt": agency_server::now_ms() + 3_600_000 }),
    );

    let ended =
      tokio::time::timeout(Duration::from_secs(20), carry_job(&ground, &job(), &mut carrier)).await;

    if goes {
      let (_, outcome, _, _) = ended.expect("the job ends rather than waits").unwrap().expect("an end");

      assert_eq!(
        carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
        ["claude-code"],
        "the unit's login carries the person's job"
      );
      assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
    } else {
      assert!(
        carrier.sends.is_empty(),
        "no login of the person's carries the job: {:?}",
        carrier.sends
      );
    }

    consumer.down().await;
    serving.abort();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_stage_was_asked_to_move_goes_out_on_no_road() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };

  agency_server::queue::stops::mark_job_moved(&ground.db, 7, "The owner moved the stage.")
    .await
    .unwrap();

  let ended = carry_job(&ground, &job(), &mut carrier).await.unwrap();

  assert!(ended.is_none(), "the job is handed back to its send's end, which hands the stage on");
  assert!(carrier.sends.is_empty(), "no send went out");
}

// The words a send ends with where agency holds no supply choice for the job: the gateway refusing a request that
// names a person's own member or registration under a key that does not answer it, which is what a send left
// without the person's key comes back with (docs/supply.md, 「Running out mid-send」).
fn own_key_refused() -> SendEnd {
  SendEnd::failed("job-7", format!("API Error: 403 {}", policy::gateway::GATEWAY.own_key_only), None)
}

// The same loss read off the account walk's own failure: no login of the provider is carried for the run, which is
// how a choice agency no longer holds reads (docs/supply.md, 「Running out mid-send」).
fn none_carried() -> SendEnd {
  SendEnd {
    failure: Some(Failure::Account {
      failure: agent_session::AccountFailure::Login,
      detail: format!("claude coder: {}", policy::roads::ROADS.reasons.none_carried),
    }),
    ..SendEnd::of("job-7", agent_session::Outcome::Failed)
  }
}

// The line the retry is said with in the job's log.
fn lost_choice_line(road: &str, stopped: &str) -> String {
  format!(
    "The job's own supply on {road} answered as though no choice were held for it, which is how a supply choice \
     agency lost reads: {stopped}. Its send goes out once more on that account."
  )
}

// The job made one person's, answering in a room of its own: its holder filed as their supervisor, so its supply
// is that person's own, and its room standing, so a supply notice would be owed were a send read as a refused
// credential (`told::order` writes nothing where the room is missing).
async fn one_persons_job(scratch: &Scratch) {
  crate::support::rows::supervisor(scratch.db(), "harness", &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "room_id" = -5 WHERE "id" = 7"#, vec![]).await;
}

// The refused-credential notices the outbox owes.
async fn refused_notices(scratch: &Scratch) -> Vec<String> {
  store::all(
    scratch.db(),
    r#"SELECT "key" FROM "notices" WHERE "key" LIKE 'supply:supply-refused:%' ORDER BY "key""#,
    vec![],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| row.try_get("", "key").unwrap())
  .collect()
}

// What the first two sends of a job whose own supply answered that no choice is held for it left: the send gone
// again on the same road with the prompt the job was asked with, nothing held, no road left, no notice owed and
// the refusal a person settles said nowhere (docs/supply.md, 「Running out mid-send」).
async fn gone_out_once_more(carrier: &Ends, scratch: &Scratch, stopped: &str) {
  assert_eq!(carrier.sends.len(), 2, "{:?}", carrier.sends);
  assert_eq!(carrier.sends[0].0, carrier.sends[1].0, "the same road, the same account");
  assert_eq!(carrier.sends[1].2, job().prompt, "the send goes out with the prompt it was asked with");
  assert_eq!(job_column(scratch, "held_for").await, None, "nothing was held for the job");
  assert!(refused_notices(scratch).await.is_empty(), "no refused-credential notice was owed");
  assert_eq!(job_notes(scratch).await, [lost_choice_line(&carrier.sends[0].0.words(), stopped)]);
}

// A job's send on the person's own Claude login that ends as though no supply choice were held for it is not that
// login refusing: agency keeps each choice in its memory alone, so one told before the job's wait for a seat is
// gone when agency restarts inside that wait. The send goes out once more on the same login and answers there
// (docs/supply.md, 「Running out mid-send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_own_claude_login_answers_it_holds_no_choice_goes_out_once_more_on_the_same_road() {
  let stopped = format!("API Error: 403 {}", policy::gateway::GATEWAY.own_key_only);
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_, vars) = crate::support::peers::stand().await;
  let ground = two_logins_naming(&scratch, home.path(), &vars).await;
  one_persons_job(&scratch).await;
  let mut carrier = Ends {
    ends: VecDeque::from([own_key_refused(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None), "the job answered on the send gone again");
  assert!(report.unwrap_or_default().starts_with("Done."));
  gone_out_once_more(&carrier, &scratch, &stopped).await;
}

// The same on a registration the person owns, whose send the gateway answers with its own refusal because the
// choice agency was told is gone and the request went out without the owner's key (docs/supply.md, 「Owned
// supply」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_own_registered_model_answers_it_holds_no_choice_goes_out_once_more_on_the_same_road() {
  let stopped = format!("API Error: 403 {}", policy::gateway::GATEWAY.own_key_only);
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;

  // The registration the job's person owns, on the registry's road.
  scratch
    .run(
      r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
            "thinking", "walked", "added_at", "keeps_research", "owner_account")
         VALUES ('flash-next', 'Flash Next', 'flash-next', 200000, 8000, 1, 0, 1, 0, $1)"#,
      vec![crate::support::grounds::SEED_OWNER.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "registered_model_addresses" ("registration", "node", "position", "url", "key_owned")
         VALUES ('flash-next', 'n1', 1, 'http://[::1]:9/v1/chat/completions', 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('provider_switch:registered', 'on')
         ON CONFLICT ("key") DO UPDATE SET "value" = 'on'"#,
      vec![],
    )
    .await;
  item_names(&scratch, "registered", "flash-next").await;
  one_persons_job(&scratch).await;
  let mut carrier = Ends {
    ends: VecDeque::from([own_key_refused(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(carrier.sends[0].0.provider, "registered", "the job went out on its own registration");
  gone_out_once_more(&carrier, &scratch, &stopped).await;
}

// The same loss read off the account walk's own words, where no login of the provider is carried for the run: the
// send goes out once more rather than the road being left and the job held on it (docs/supply.md, 「Running out
// mid-send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_own_supply_says_no_login_of_it_is_carried_goes_out_once_more_on_the_same_road() {
  let stopped = format!("claude coder: {}", policy::roads::ROADS.reasons.none_carried);
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_, vars) = crate::support::peers::stand().await;
  let ground = two_logins_naming(&scratch, home.path(), &vars).await;
  one_persons_job(&scratch).await;
  let mut carrier = Ends {
    ends: VecDeque::from([none_carried(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  gone_out_once_more(&carrier, &scratch, &stopped).await;
}

// A send that answers so twice on the same words is no longer read as a choice lost: the second goes the way a
// person's own credential refused goes, its refusal told to the job's log and its person, and the job carries on
// (docs/supply.md, 「Running out mid-send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_own_supply_answers_it_holds_no_choice_twice_runs_the_refusal_a_person_settles() {
  let stopped = format!("API Error: 403 {}", policy::gateway::GATEWAY.own_key_only);
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_, vars) = crate::support::peers::stand().await;
  let ground = two_logins_naming(&scratch, home.path(), &vars).await;
  one_persons_job(&scratch).await;
  let mut carrier = Ends {
    ends: VecDeque::from([own_key_refused(), own_key_refused(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(carrier.sends.len(), 3, "{:?}", carrier.sends);

  let notes = job_notes(&scratch).await;

  assert_eq!(
    notes
      .iter()
      .filter(|line| **line == lost_choice_line(&carrier.sends[0].0.words(), &stopped))
      .count(),
    1,
    "the retry is said once: {notes:?}"
  );
  assert!(
    notes.iter().any(|line| line.starts_with(&format!(
      "The job's own supply on {} was refused: {stopped}",
      carrier.sends[0].0.words()
    ))),
    "the second refusal is the one a person settles: {notes:?}"
  );
  assert_eq!(refused_notices(&scratch).await.len(), 1, "and its person is told of it once");
}

// A send that went out on the next login carrying the handoff of the session its refused login left, and answers
// as though no choice were held for it, is a choice lost rather than that login refusing: the retry goes out on
// the same login with the very prompt the failed send carried, its handoff and the line saying it continues the
// work among its words, and the row keeps those same words for a server that restarts (docs/supply.md,
// 「Running out mid-send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_handoff_opened_send_answers_it_holds_no_choice_goes_out_once_more_with_that_prompt() {
  let stopped = format!("claude coder: {}", policy::roads::ROADS.reasons.none_carried);
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_, vars) = crate::support::peers::stand().await;
  let ground = two_logins_naming(&scratch, home.path(), &vars).await;
  one_persons_job(&scratch).await;

  // The refused login's session logged where the work stood, so the handoff the next send opens on has words of
  // its own.
  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-7".to_owned(),
    chat_id: None,
    job_id: Some(7),
  });
  log
    .write(
      scratch.db(),
      agency_server::run_log::lines::Line {
        kind: "text",
        text: "Edited src/area.rs; its tests still fail.".to_owned(),
        ..Default::default()
      },
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([limit(), none_carried(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None), "the job answered on the send gone again");
  assert_eq!(carrier.sends.len(), 3, "{:?}", carrier.sends);

  // The send on the next login opens on the handoff, the line saying it continues the work behind it.
  let handed_off = &carrier.sends[1].2;

  assert_ne!(
    carrier.sends[1].2,
    job().prompt,
    "the failed send did not go out on the job's first prompt"
  );
  assert!(handed_off.contains("Edited src/area.rs; its tests still fail."), "{handed_off}");
  assert!(handed_off.contains("already ran on"), "{handed_off}");
  assert!(handed_off.ends_with(job().prompt), "{handed_off}");

  // The retry goes out on that same login with the prompt the failed send carried: the handoff is not dropped.
  assert_eq!(carrier.sends[2].0, carrier.sends[1].0, "the same road, the same account");
  assert_eq!(
    carrier.sends[2].2, *handed_off,
    "the send goes out again with the prompt the failed one carried"
  );

  // The words kept on the job's row for a server that restarts are those same ones, the job never waited, and
  // only the first send's real refusal told its person.
  assert_eq!(job_column(&scratch, "owed_words").await.as_deref(), Some(handed_off.as_str()));
  assert_eq!(job_column(&scratch, "held_for").await, None, "nothing was held for the job");
  assert_eq!(refused_notices(&scratch).await.len(), 1, "only the refused login is told of");

  let notes = job_notes(&scratch).await;

  assert!(
    notes.iter().any(|line| line.starts_with(&format!(
      "The job's own supply on {} was refused: the login's window is full",
      carrier.sends[0].0.words()
    ))),
    "the first send's refusal is the one a person settles: {notes:?}"
  );
  assert_eq!(
    notes
      .iter()
      .filter(|line| **line == lost_choice_line(&carrier.sends[1].0.words(), &stopped))
      .count(),
    1,
    "the retry is said once: {notes:?}"
  );
}

// The job's agent on one model with two logins, `default` first and `second` behind it, its cursor on `second`
// where `cursor_second`.
async fn agent_on_two_logins(scratch: &Scratch, cursor_second: bool) -> String {
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $1 WHERE "id" = 7"#, vec![agent.clone().into()])
    .await;
  cursor_on(scratch, &agent, cursor_second.then_some("second")).await;

  agent
}

async fn cursor_on(scratch: &Scratch, agent: &str, login: Option<&str>) {
  let mark = login
    .map(|login| json!({ "provider": "claude-code", "model": ITEM_MODEL, "account": login }).to_string());

  scratch
    .run(
      r#"UPDATE "role_agents" SET "road_in_use" = $2 WHERE "name" = $1"#,
      vec![agent.into(), mark.into()],
    )
    .await;
}

// A stand-in whose logins rest at their limit as each send goes out on them, as a refusing login's walk leaves it.
struct Tiring<'s> {
  scratch: &'s Scratch,
  ends: Ends,
}

impl Carrier for Tiring<'_> {
  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    rests(self.scratch, taken.account.as_deref().unwrap()).await;

    self.ends.carry(taken, entry, prompt).await
  }
}

// A send that would walk both logins of its role's order ends on a limit naming the first, as one picked up does:
// the job goes on to the second, which the send never tried, and where that one meets its limit too it waits for a
// login to reopen rather than ending.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_passes_only_the_login_its_limit_names_and_waits_where_every_login_rests() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;

  crate::support::rows::seats(
    scratch.db(),
    "worker",
    &[("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL)],
  )
  .await;
  for (seat, login) in [("worker-02", "default"), ("worker-03", "second")] {
    scratch
      .run(
        r#"UPDATE "role_agents" SET "account" = $1 WHERE "name" = $2"#,
        vec![login.into(), seat.into()],
      )
      .await;
  }
  // The job's seat holds no road, so the job walks its role's order, and no account pays for it: a refusal of a
  // person's own supply takes another path, which leaves no road.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL WHERE "name" = 'worker-01'"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = 'worker-01', "item_provider" = NULL, "item_model" = NULL WHERE "id" = 7"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"UPDATE "repositories" SET "pinned_provider" = NULL, "pinned_model" = NULL"#, vec![])
    .await;
  let met = |login: &str| SendEnd {
    failure: Some(Failure::Limit {
      resets_at: None,
      account: Some(login.to_owned()),
      silenced: false,
      model: None,
    }),
    ..SendEnd::failed("job-7", "You've hit your session limit · resets 6am", None)
  };
  let mut carrier = Tiring {
    scratch: &scratch,
    ends: Ends {
      ends: VecDeque::from([met("default"), met("second"), SendEnd::answered("job-7", "Done.")]),
      sends: vec![],
    },
  };
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch.run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:second'"#, vec![]).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "second",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::time::timeout(Duration::from_secs(60), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("the job waits for a login rather than ending");

  assert_eq!(carried.unwrap().expect("an end").1, None);

  let logins: Vec<_> = carrier.ends.sends.iter().map(|(road, ..)| road.account.as_deref()).collect();

  assert_eq!(logins, [Some("default"), Some("second"), Some("second")]);
}

// A stand-in whose logins rest as the limit each send ends on names them, as agency rests them.
struct Resting<'s> {
  scratch: &'s Scratch,
  ends: Ends,
}

impl Carrier for Resting<'_> {
  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    if let Some(SendEnd {
      failure: Some(Failure::Limit {
        account: Some(login),
        ..
      }),
      ..
    }) = self.ends.ends.front()
    {
      rests(self.scratch, login).await;
    }

    self.ends.carry(taken, entry, prompt).await
  }
}

// A road that names no login stays open past a limit naming one: the job goes out on the next login, and waits once
// every login rests rather than going out again at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_a_road_naming_no_login_goes_to_the_next_and_waits_where_every_login_rests() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  // The agent's one road names no login and no other road stands in, so a job with no login open waits.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "model" = $1, "fallbacks" = '[]'
         WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
      vec![ITEM_MODEL.into()],
    )
    .await;
  let met = |login: &str| SendEnd {
    failure: Some(Failure::Limit {
      resets_at: None,
      account: Some(login.to_owned()),
      silenced: false,
      model: None,
    }),
    ..SendEnd::failed("job-7", "You've hit your session limit · resets 6am", None)
  };
  let mut carrier = Resting {
    scratch: &scratch,
    ends: Ends {
      ends: VecDeque::from([met("default"), met("second"), SendEnd::answered("job-7", "Done.")]),
      sends: vec![],
    },
  };
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch.run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:second'"#, vec![]).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "second",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::time::timeout(Duration::from_secs(60), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("the job waits for a login rather than ending or going out again at once");

  assert_eq!(carried.unwrap().expect("an end").1, None);
  let sends = &carrier.ends.sends;

  assert!(sends.iter().all(|(_, entry, _)| entry.account.is_none()), "the road names no login");

  let logins: Vec<Option<&str>> = sends.iter().map(|(road, _, _)| road.account.as_deref()).collect();

  assert_eq!(logins, [Some("default"), Some("second"), Some("second")]);
}

fn blocked() -> SendEnd {
  SendEnd {
    failure: Some(Failure::Person),
    ..SendEnd::of("job-7", agent_session::Outcome::Blocked)
  }
}

// A job whose agent's cursor stands on the second login goes out on it first, with no line of moving, and the
// cursor stays where it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_out_first_on_the_login_its_agent_s_cursor_stands_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;

  let agent = agent_on_two_logins(&scratch, true).await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends[0].0.account.as_deref(), Some("second"));
  assert!(!carrier.sends[0].2.contains("fallback road"), "{}", carrier.sends[0].2);
  assert!(
    cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains("second")),
    "the cursor stays where it stood, as nothing moved the job off it"
  );
}

// The walk of a job goes round its agent's list once from the road it set out on: the cursor's login resting, it
// goes on to the one before it, and where both refuse in turn it goes out on two sends and ends, never back and forth.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_walks_its_agent_s_list_once_from_the_login_the_cursor_stood_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;

  let agent = agent_on_two_logins(&scratch, true).await;
  rests(&scratch, "second").await;

  let mut moved = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut moved).await.unwrap().expect("an end");

  assert_eq!(moved.sends[0].0.account.as_deref(), Some("default"));
  assert!(moved.sends[0].2.contains("fallback road"), "{}", moved.sends[0].2);

  scratch.run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:second'"#, vec![]).await;
  scratch.run(r#"UPDATE "jobs" SET "standing_road" = NULL WHERE "id" = 7"#, vec![]).await;
  cursor_on(&scratch, &agent, Some("second")).await;

  let mut refused = Tiring {
    scratch: &scratch,
    ends: Ends {
      ends: VecDeque::from([limit(), limit()]),
      sends: vec![],
    },
  };
  let waits = async {
    while job_column(&scratch, "held_kind").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  };

  let carried_job = job();

  tokio::select! {
    ended = carry_job(&ground, &carried_job, &mut refused) => panic!("the job ended or sent again: {ended:?}"),
    () = waits => {}
  }

  assert_eq!(
    refused
      .ends
      .sends
      .iter()
      .map(|send| send.0.account.clone().unwrap())
      .collect::<Vec<_>>(),
    ["second", "default"],
    "two sends, and the job waits where both refused"
  );
}

// The road a job set out on stays on its row, so its next send goes out on that login though its agent's cursor
// has moved on meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_keeps_the_road_it_set_out_on_when_its_agent_s_cursor_moves() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent = agent_on_two_logins(&scratch, true).await;

  let mut first = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "One.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut first).await.unwrap().expect("an end");

  let kept = job_column(&scratch, "standing_road").await.expect("the road it set out on is kept");

  assert!(kept.contains(r#""account":"second""#) && kept.contains(r#""origin":true"#), "{kept}");

  cursor_on(&scratch, &agent, Some("default")).await;

  let mut next = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Two.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

  assert_eq!(next.sends[0].0.account.as_deref(), Some("second"));
  assert!(!next.sends[0].2.contains("fallback road"), "{}", next.sends[0].2);
}

// A job started again on a fallback it moved onto has a road to go back to: its send blocked on a question there, it
// goes on on the list's next road rather than ending. So does one whose cursor's second login rests, which came round
// to the list's first and stands there as a fallback.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_standing_on_a_fallback_login_goes_on_past_it_when_its_send_is_blocked_there() {
  for (case, cursor_on_second, resting, taken, gone_on) in [
    ("moved onto the second login", false, "default", "second", ["second", "default"]),
    ("came round to the first login", true, "second", "default", ["default", "second"]),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let ground = two_logins(&scratch, home.path()).await;

    agent_on_two_logins(&scratch, cursor_on_second).await;
    rests(&scratch, resting).await;

    let mut first = Ends {
      ends: VecDeque::from([SendEnd::answered("job-7", "One.")]),
      sends: vec![],
    };
    carry_job(&ground, &job(), &mut first).await.unwrap().expect("an end");

    assert_eq!(first.sends[0].0.account.as_deref(), Some(taken), "{case}");

    scratch
      .run(
        r#"DELETE FROM "settings" WHERE "key" = $1"#,
        vec![format!("rest_until:{resting}").into()],
      )
      .await;

    let mut next = Ends {
      ends: VecDeque::from([blocked(), SendEnd::answered("job-7", "Two.")]),
      sends: vec![],
    };
    let (_, outcome, _, _) = carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

    assert_eq!(
      next.sends.iter().map(|send| send.0.account.clone().unwrap()).collect::<Vec<_>>(),
      gone_on,
      "{case}"
    );
    assert_eq!(outcome, None, "{case}: the job did not end blocked");
  }
}

async fn cursor_of(scratch: &Scratch, agent: &str) -> Option<String> {
  store::one(
    scratch.db(),
    r#"SELECT "road_in_use" FROM "role_agents" WHERE "name" = $1"#,
    vec![agent.into()],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "road_in_use")
  .unwrap()
}

// The login the cursor stands on rests: the job goes to the other one and its agent's cursor goes with it.
#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_moves_with_the_job_when_it_leaves_the_login_the_cursor_stood_on() {
  for (case, cursor_on_second, resting, taken) in [
    ("from the first login", false, "default", "second"),
    ("back from the second", true, "second", "default"),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let ground = two_logins(&scratch, home.path()).await;
    let agent = agent_on_two_logins(&scratch, cursor_on_second).await;

    rests(&scratch, resting).await;

    let mut carrier = Ends {
      ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
      sends: vec![],
    };
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

    assert_eq!(carrier.sends[0].0.account.as_deref(), Some(taken), "{case}");
    assert!(cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains(taken)), "{case}");
  }
}

// A job that left a road for a question nobody answers leaves the cursor where it stands while that road is open.
#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_stays_when_the_job_left_an_open_road_for_a_question() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent = agent_on_two_logins(&scratch, false).await;

  rests(&scratch, "default").await;

  let mut first = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "One.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut first).await.unwrap().expect("an end");
  scratch
    .run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:default'"#, vec![])
    .await;

  let mut next = Ends {
    ends: VecDeque::from([blocked(), SendEnd::answered("job-7", "Two.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

  assert_eq!(
    next.sends.iter().map(|send| send.0.account.clone().unwrap()).collect::<Vec<_>>(),
    ["second", "default"]
  );
  assert!(
    cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains("second")),
    "the road it left is open, so the cursor stays"
  );
}

// A job that goes out on another road than its cursor's only because its model asks for it moves nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_stays_when_the_job_starts_on_another_road_for_its_model() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent = agent_on_two_logins(&scratch, true).await;

  scratch
    .run(
      r#"UPDATE "role_agents" SET
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"other-model"}]',
           "road_in_use" = '{"provider":"claude-code","account":"second","model":"other-model"}'
         WHERE "name" = $1"#,
      vec![agent.clone().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends[0].0.account.as_deref(), Some("default"));
  assert!(cursor_of(&scratch, &agent).await.is_some_and(|mark| mark.contains("other-model")));
}
