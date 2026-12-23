//! The road a launch chooses and says, the line a relaunched job is told, and a first launch on a fresh support
//! checkout.

use super::*;

fn ground_on(db: DatabaseConnection, home: &std::path::Path) -> Ground {
  ground_naming(db, home, &std::collections::BTreeMap::new())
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
