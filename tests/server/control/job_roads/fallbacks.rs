//! A job going on on a fallback road or login.

use super::*;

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
