//! A send whose road stopped answering carried again on the next road: the same job, its prompt opened with the line
//! saying it continues the work and its report saying where it ran; at most once on each provider; a failure of the
//! work itself moving nothing.

use super::*;

// What the resident program left where the API's firewall refused its request, as the jobs it ended wrote it.
const CLOUDFLARE: &str = "Please run /login · API Error: 403 Attention Required! | Cloudflare";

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
