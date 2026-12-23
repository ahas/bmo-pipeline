//! A job's send on Claude Code carried by the account walk over its agent's login list, waiting where every login
//! rests, and the agent's cursor on that list.

use super::*;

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
