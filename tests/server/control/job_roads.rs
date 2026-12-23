//! A job carried across its roads (docs/cache-fallback.md, 「The road judgement」; docs/api.md, 「assignments
//! and jobs」).

mod cursors;
mod fallbacks;
mod item_model;
mod launches;
mod moving;
mod own_supply;
mod waiting;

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
