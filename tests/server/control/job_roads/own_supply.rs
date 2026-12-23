//! A job on a person's own supply, and a move asked of a stage.

use super::*;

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
