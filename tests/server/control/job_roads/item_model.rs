//! A job whose item names its model, carried on that model alone, over the repository's pin, waiting for it rather
//! than falling back; and a job going out first on the model its item names on its own agent's road.

use super::*;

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
