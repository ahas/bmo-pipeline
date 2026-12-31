//! The seat each stage takes.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_job_under_review_keeps_its_agent_from_a_waiting_job_and_its_next_stage_runs_on_its_own_seat() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  deepseek_balance(&ground, 5.0).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();
  let active = async |token: &str| dispatch::request(db, token).await.unwrap().unwrap().state == "active";

  // The first job's first stage is let in on the agent its item names.
  running(&scratch, "worker-first", 31, 71, &["Implement", "Verify"]).await;

  let first = let_in_seat(work::job_seat(&ground, 31, &send_ask(31, 1, agent))).await;

  assert_eq!(first.seat.as_deref(), Some(agent));

  // A second job naming the same agent waits for it.
  let second = dispatch::enqueue(&ground, &send_ask(32, 1, agent), dispatch::JOB, async |_, _| Ok(()))
    .await
    .unwrap();

  assert!(dispatch::acquire(&ground, &second).await.unwrap().is_none());

  // The first stage's send runs, its run seen standing by the line's pass, then ends with its report: the pass
  // reads that run gone, and agency restarts while the job stands under review.
  let mut standing = std::collections::HashSet::new();

  standing.insert("job-31".to_owned());

  for seen in [standing, std::collections::HashSet::new()] {
    let leases = dispatch::bound_leases(db).await.unwrap();

    dispatch::release_ended(db, &ground.events, &leases, &seen).await.unwrap();
  }

  agency_jobs::job_review::reported(&ground, 31, "Stage 1 is implemented.", None, true).await;
  dispatch::release_every_session(db, &ground.events).await.unwrap();
  work::paused_seats_given_back(&ground).await;

  assert!(active(&first.token).await, "the first job keeps its seat under review");

  let asked_again = dispatch::request(db, &second.token).await.unwrap().unwrap();

  assert!(
    dispatch::acquire(&ground, &asked_again).await.unwrap().is_none(),
    "the waiting job is not let in on the agent of a job under review (docs/role-agents.md, 「When an agent is busy」)"
  );

  // The first job's next stage goes out on the seat it holds, asking nothing.
  let next = let_in_seat(work::job_seat(&ground, 31, &send_ask(31, 2, agent))).await;

  assert_eq!(next.token, first.token, "the next stage runs on the seat its first stage held");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-31'"#, vec![])
      .await,
    1,
    "the next stage asks for no slot of its own"
  );
  assert!(active(&first.token).await, "the first job holds the agent's seat");
}

// A stage that names its own agent runs on that agent, on the road that agent runs on now (its cursor's), and the
// job's row moves to it before its send goes out (docs/repositories.md, 「An agent an item names」, docs/role-agents.md,
// 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_another_agent_moves_the_job_onto_it_and_its_road() {
  for (case, agents, model) in [
    (
      "the agent's own road",
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('stage-one', 'worker', 'registered', 'example-one'),
                ('stage-two', 'worker', 'registered', 'example-two')"#,
      "example-two",
    ),
    (
      "the road the agent's cursor stands on",
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "fallbacks", "road_in_use")
         VALUES ('stage-one', 'worker', 'registered', 'example-one', '[]', NULL),
                ('stage-two', 'worker', 'registered', 'example-two',
                 '[{"provider":"registered","model":"example-three"}]',
                 '{"provider":"registered","model":"example-three"}')"#,
      "example-three",
    ),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    scratch.run(agents, vec![]).await;
    running(&scratch, "worker-s", 51, 111, &["one", "two", "three"]).await;
    let seats = json!({
      "place": "todo",
      "account": null,
      "stages": {
        "investigation": { "agent": "stage-one", "model": null, "role": "worker" },
        "implementation": { "agent": "stage-two", "model": null, "role": "worker" },
        "verification": { "agent": "stage-one", "model": null, "role": "worker" }
      }
    });

    scratch
      .run(
        r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
             "stage_seats" = $2, "stage_taken" = $3, "item_agent" = 'stage-one', "role" = 'worker',
             "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 51"#,
        vec![
          json!(fixed_plan()).to_string().into(),
          seats.to_string().into(),
          json!({
            "1": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" }
          })
          .to_string()
          .into(),
        ],
      )
      .await;

    let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

    work::carry_review_send(
      ground,
      Some(sessions),
      51,
      agency_jobs::job_review::ReviewSend {
        words: "Do this stage now.".into(),
        resume: None,
        fresh: false,
      },
    )
    .await;

    let row = store::one(
      scratch.db(),
      r#"SELECT "item_agent", "role", "item_provider", "item_model" FROM "jobs" WHERE "id" = 51"#,
      vec![51.into()],
    )
    .await
    .unwrap()
    .unwrap();
    let of_row = |column: &str| row.try_get::<Option<String>>("", column).unwrap();

    assert_eq!(of_row("item_agent").as_deref(), Some("stage-two"), "{case}");
    assert_eq!(of_row("role").as_deref(), Some("worker"), "{case}");
    assert_eq!(of_row("item_provider").as_deref(), Some("registered"), "{case}");
    assert_eq!(of_row("item_model").as_deref(), Some(model), "{case}");
    assert_eq!(
      taken(&scratch, 51).await,
      json!({
        "1": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" },
        "2": { "role": "worker", "agent": "stage-two", "provider": "registered", "model": model },
      }),
      "{case}: the stage keeps its own seat beside the first stage's, rather than over it"
    );
  }
}

// A stage naming an agent the register no longer holds, or one switched off since the line lets nothing in on it,
// goes to a free seat of its role instead of ending the job (docs/role-agents.md, 「Which agent a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_an_agent_that_cannot_take_it_moves_to_another_seat_of_its_role() {
  type Case = (&'static str, i64, i64, &'static str, &'static [(&'static str, bool)]);

  let cases: [Case; 2] = [
    ("a deleted agent", 58, 118, "coder-deleted", &[("coder-spare", true)]),
    (
      "a switched-off agent",
      59,
      119,
      "coder-off",
      &[("coder-off", false), ("coder-spare", true)],
    ),
  ];

  for (case, job, item, named, seats) in cases {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    seated_at_implementation(&scratch, job, item, named, seats).await;
    carried_once(ground, job).await;

    let spare = Some("coder-spare");

    assert_eq!(stage_agent(&scratch, job, "implementation").await.as_deref(), spare, "{case}");
    assert_eq!(item_agent(&scratch, job).await.as_deref(), spare, "{case}");
    assert_eq!(
      stage_agent(&scratch, job, "verification").await,
      None,
      "{case}: the stages after it are left as they were"
    );
  }
}

// A seat is gone and the seats of its role that stand are all busy: the stage names none and waits for its supervisor, as one naming
// none does, and the job does not end.
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_whose_seat_is_gone_and_whose_role_has_no_free_seat_waits_for_its_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  seated_at_implementation(&scratch, 60, 120, "coder-deleted", &[("coder-busy", true)]).await;
  running(&scratch, "worker-busy", 62, 122, &["one", "two", "three"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'coder-busy' WHERE "id" = 62"#, vec![])
    .await;

  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(StandIn::holding()),
    60,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 60, "implementation").await;

  assert_eq!(wait["role"], "coder", "{wait}");
  assert_eq!(stage_agent(&scratch, 60, "implementation").await, None, "the gone seat is cleared");
  assert_eq!(item_agent(&scratch, 60).await, None);
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 60 AND "state" = 'failed'"#, vec![])
      .await,
    0,
    "the job does not fail"
  );

  carried.abort();
  let _ = carried.await;
}

// The seat a stage ran on is switched off: its stage goes to a free seat of the model it ran on, and where the only
// free seats rest or run another model it is left naming that model alone, and waits for its supervisor.
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_whose_seat_is_gone_keeps_the_model_it_ran_on() {
  for (case, spare) in [("no seat of its model is free", false), ("a seat of its model is free", true)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let (_peers, vars) = crate::support::peers::stand().await;
    let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

    deepseek_balance(&ground, 5.0).await;
    seated_at_implementation(&scratch, 64, 124, "coder-off", &[("coder-off", false), ("coder-busy", true)])
      .await;
    registered(&scratch, "example-two").await;
    scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "rest")
           VALUES ('coder-a-rests', 'coder', 'registered', 'example-one', 1),
                  ('coder-b-other', 'coder', 'registered', 'example-two', 0)"#,
        vec![],
      )
      .await;

    if spare {
      scratch
        .run(
          r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "rest")
             VALUES ('coder-spare', 'coder', 'registered', 'example-one', 0)"#,
          vec![],
        )
        .await;
    }

    running(&scratch, "worker-busy", 62, 122, &["one", "two", "three"]).await;
    scratch
      .run(r#"UPDATE "jobs" SET "item_agent" = 'coder-busy' WHERE "id" = 62"#, vec![])
      .await;
    scratch
      .run(
        r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = 64"#,
        vec![
          json!({ "2": { "role": "coder", "agent": "coder-off", "provider": "registered",
                         "model": "example-one", "begun": true } })
          .to_string()
          .into(),
        ],
      )
      .await;

    let carried = tokio::spawn(work::carry_review_send(
      ground.clone(),
      Some(StandIn::holding()),
      64,
      agency_jobs::job_review::ReviewSend {
        words: "Do this stage now.".into(),
        resume: None,
        fresh: false,
      },
    ));

    if spare {
      until_counted(
        &scratch,
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "item_agent" = 'coder-spare'"#,
        64,
        case,
      )
      .await;
      assert_eq!(
        stage_agent(&scratch, 64, "implementation").await.as_deref(),
        Some("coder-spare"),
        "{case}"
      );
    } else {
      let wait = wait_written(&scratch, 64, "implementation").await;

      assert_eq!(wait["model"], "example-one", "{case}: {wait}");
      assert_eq!(stage_agent(&scratch, 64, "implementation").await, None, "{case}");
    }

    carried.abort();
    let _ = carried.await;
  }
}

// A job waiting in the line of the agent its stage names, whose agent is deleted meanwhile, leaves the line and its
// stage goes out once on another seat of the role (docs/role-agents.md, 「When an agent is busy」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_in_a_deleted_agent_s_line_goes_out_on_another_seat_of_its_role() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::stage_roles(scratch.db()).await;
  scratch
    .run(
      r#"UPDATE "roles" SET "provider_order" = (SELECT "provider_order" FROM "roles" WHERE "name" = 'worker'),
           "line" = (SELECT "line" FROM "roles" WHERE "name" = 'worker') WHERE "name" = 'coder'"#,
      vec![],
    )
    .await;

  let seat = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap().remove(0);

  for name in ["coder-line", "coder-spare"] {
    agency_server::role_agents::write(
      &ground.db,
      &agency_server::role_agents::RoleAgent {
        name: name.into(),
        role: "coder".into(),
        label: None,
        ..seat.clone()
      },
    )
    .await
    .unwrap();
  }

  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('busy-line', 'busy-line', 'job-999999', 'job', 'coder', '/checkouts/busy', 'deepseek',
           'deepseek-flash', '', 1, 'active', 0, 'foreground', 'coder-line')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-a", 63, 123, &["one", "two", "three"]).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": "coder-line", "model": null, "role": "coder" },
      "verification": { "agent": null, "model": null, "role": "verifier" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'coder-line', "role" = 'coder', "item_provider" = 'deepseek',
           "item_model" = 'deepseek-flash' WHERE "id" = 63"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
  let carried = tokio::spawn(work::carry_review_send(
    ground,
    Some(sessions.clone()),
    63,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));

  tokio::time::timeout(Duration::from_secs(30), async {
    while scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-63' AND "state" = 'waiting'"#,
        vec![],
      )
      .await
      == 0
    {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the job waits in the agent's line");
  scratch.run(r#"DELETE FROM "role_agents" WHERE "name" = 'coder-line'"#, vec![]).await;
  tokio::time::timeout(Duration::from_secs(30), carried)
    .await
    .expect("the send ends")
    .unwrap();

  assert_eq!(stage_agent(&scratch, 63, "implementation").await.as_deref(), Some("coder-spare"));
  assert_eq!(item_agent(&scratch, 63).await.as_deref(), Some("coder-spare"));
  assert_eq!(sessions.sends().len(), 1, "the stage's send went out once");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 63 AND "state" = 'failed'"#, vec![])
      .await,
    0,
    "the job does not fail"
  );
}

// A send that settles no stage, the final report, whose row names a gone agent goes to a seat of the model it ran
// on that can work, passing one at rest, and waits saying the model while every such seat is at work.
#[tokio::test(flavor = "multi_thread")]
async fn a_final_report_whose_row_names_a_gone_agent_waits_for_a_seat_that_can_work() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  seated_at_implementation(&scratch, 61, 121, "coder-spare", &[("coder-busy", true)]).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "rest")
         VALUES ('coder-a-rests', 'coder', 'registered', 'example-one', 1)"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-busy", 62, 122, &["one", "two", "three"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'coder-busy' WHERE "id" = 62"#, vec![])
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "item_agent" = 'coder-deleted', "role" = 'coder'
         WHERE "id" = 61"#,
      vec![],
    )
    .await;

  let carried = tokio::spawn(carried_once(ground, 61));

  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs"
         WHERE "id" = $1 AND "held_kind" = 'seat' AND "held_for" LIKE '%on the model example-one%'"#,
    61,
    "the final report waits for a seat of its model",
  )
  .await;
  assert_eq!(item_agent(&scratch, 61).await.as_deref(), Some("coder-deleted"));
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "rest")
         VALUES ('coder-spare', 'coder', 'registered', 'example-one', 0)"#,
      vec![],
    )
    .await;
  tokio::time::timeout(Duration::from_secs(30), carried)
    .await
    .expect("the send ends")
    .unwrap();

  assert_eq!(item_agent(&scratch, 61).await.as_deref(), Some("coder-spare"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_at_no_stage_stopped_while_it_waits_for_a_seat_ends_its_wait() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  seated_at_implementation(&scratch, 61, 121, "coder-busy", &[("coder-busy", true)]).await;
  running(&scratch, "worker-busy", 62, 122, &["one", "two", "three"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'coder-busy' WHERE "id" = 62"#, vec![])
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "item_agent" = 'coder-deleted', "role" = 'coder'
         WHERE "id" = 61"#,
      vec![],
    )
    .await;

  let carried = tokio::spawn(carried_once(ground, 61));

  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_kind" = 'seat'"#,
    61,
    "the send waits for a seat",
  )
  .await;
  scratch.run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" = 61"#, vec![]).await;
  tokio::time::timeout(Duration::from_secs(30), carried)
    .await
    .expect("the send ends")
    .unwrap();

  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_kind" IS NULL"#,
    61,
    "the wait is cleared",
  )
  .await;
  assert_eq!(item_agent(&scratch, 61).await.as_deref(), Some("coder-deleted"));
}

// A stage that names a model alone asks the line for no seat by that model: it waits for its supervisor to name
// its agent, with the model it names kept in its wait (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_a_model_waits_for_its_supervisor_to_name_its_agent() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  running(&scratch, "worker-m", 52, 112, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": "deepseek-flash", "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'scout-01', "role" = 'worker',
           "item_provider" = 'deepseek', "item_model" = 'example-one' WHERE "id" = 52"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    52,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 52, "implementation").await;

  assert_eq!(wait["job"], 52, "{wait}");
  assert_eq!(wait["key"], "implementation", "{wait}");
  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], "deepseek-flash", "{wait}");
  assert_eq!(wait["place"], "todo", "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-52'"#, vec![])
      .await,
    0,
    "no slot is asked for a model alone"
  );

  let row = store::one(scratch.db(), r#"SELECT "item_agent" FROM "jobs" WHERE "id" = 52"#, vec![52.into()])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "item_agent").unwrap(),
    None,
    "the stage before's agent is given up while the stage waits"
  );

  carried.abort();
  let _ = carried.await;
}

// A stage naming a model whose seats of its role are all switched off, and a job whose row keeps such a model from
// before that seat was switched off, let the model go and wait for their supervisor to name an agent, then go out on
// that agent's own road rather than on the model for good (docs/repositories.md, 「A model no seat runs」,
// docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_model_no_seat_runs_waits_for_the_supervisor_and_goes_out_on_the_named_agent_s_road() {
  let cases = [
    (
      "a stage naming the model",
      57,
      117,
      json!("model-no-seat-runs"),
      (Some("scout-01"), "scout", "deepseek", "example-one"),
    ),
    (
      "a send kept on the model",
      58,
      118,
      Value::Null,
      (None, "worker", "registered", "model-no-seat-runs"),
    ),
  ];

  for (case, job, item, stage_model, (held_agent, held_role, held_provider, held_model)) in cases {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let (_peers, vars) = crate::support::peers::stand().await;
    let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

    deepseek_balance(&ground, 5.0).await;
    scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled")
           VALUES ('switched-off', 'worker', 'registered', 'model-no-seat-runs', 0)"#,
        vec![],
      )
      .await;
    running(&scratch, "worker-m", job, item, &["one", "two", "three"]).await;
    let seats = json!({
      "place": "todo",
      "account": null,
      "stages": {
        "investigation": { "agent": null, "model": null, "role": "worker" },
        "implementation": { "agent": null, "model": stage_model, "role": "worker" },
        "verification": { "agent": null, "model": null, "role": "worker" }
      }
    });

    scratch
      .run(
        r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
             "stage_seats" = $2, "item_agent" = $3, "role" = $4, "item_provider" = $5, "item_model" = $6
           WHERE "id" = $7"#,
        vec![
          json!(fixed_plan()).to_string().into(),
          seats.to_string().into(),
          held_agent.map(str::to_owned).into(),
          held_role.into(),
          held_provider.into(),
          held_model.into(),
          job.into(),
        ],
      )
      .await;

    let named: String = store::one(
      scratch.db(),
      r#"SELECT "name" FROM "role_agents"
         WHERE "role" = 'worker' AND "enabled" = 1 AND "rest" = 0 AND "declared" = 0
           AND "model" = 'deepseek-flash'
         ORDER BY "name" LIMIT 1"#,
      vec![],
    )
    .await
    .unwrap()
    .unwrap()
    .try_get("", "name")
    .unwrap();

    let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
    let carried = tokio::spawn(work::carry_review_send(
      ground.clone(),
      Some(sessions),
      job,
      agency_jobs::job_review::ReviewSend {
        words: "Do this stage now.".into(),
        resume: None,
        fresh: false,
      },
    ));
    let wait = wait_written(&scratch, job, "implementation").await;

    assert_eq!(wait["role"], "worker", "{case}: {wait}");
    assert_eq!(wait["model"], Value::Null, "{case}: the model no seat runs is let go: {wait}");
    assert_eq!(
      scratch
        .count(
          r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = $1"#,
          vec![format!("job-{job}").into()],
        )
        .await,
      0,
      "{case}: no slot is asked while the stage waits"
    );

    name_stage(&scratch, job, "implementation", &named).await;
    tokio::time::timeout(Duration::from_secs(30), carried)
      .await
      .expect("the stage goes out once its supervisor names its agent")
      .unwrap();

    let row = store::one(
      scratch.db(),
      r#"SELECT "item_agent", "item_model" FROM "jobs" WHERE "id" = $1"#,
      vec![job.into()],
    )
    .await
    .unwrap()
    .unwrap();
    let agent = row.try_get::<Option<String>>("", "item_agent").unwrap();
    let model = row.try_get::<Option<String>>("", "item_model").unwrap();

    assert_eq!(agent.as_deref(), Some(named.as_str()), "{case}: the named agent runs the stage");
    assert!(
      model.as_deref().is_some_and(|model| model != "model-no-seat-runs"),
      "{case}: it goes out on the agent's own road, not the model no seat runs: {model:?}"
    );

    // The stage's next send reads the let-go model as a stage naming an agent does: it keeps the road it went out
    // on.
    work::carry_review_send(
      ground,
      Some(StandIn::answering(&[("The stage is done again.", "s-2")])),
      job,
      agency_jobs::job_review::ReviewSend {
        words: "Do this stage again.".into(),
        resume: None,
        fresh: false,
      },
    )
    .await;

    let again =
      store::one(scratch.db(), r#"SELECT "item_model" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
        .await
        .unwrap()
        .unwrap()
        .try_get::<Option<String>>("", "item_model")
        .unwrap();

    assert_eq!(again, model, "{case}: the next send keeps the road its first send went out on");
  }
}

// A stage that names no agent waits for its supervisor to name one rather than taking the first seat of its role
// standing free at its send's start, and gives up the seat its row carried from the stage before
// (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_no_agent_waits_for_its_supervisor_rather_than_taking_a_free_seat_of_its_role() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  let agents = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap();
  let busy = agents[0].name.clone();

  kept_busy(&scratch, "busy-seat", &busy).await;
  running(&scratch, "worker-a", 53, 113, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = $3, "role" = 'worker', "item_provider" = 'deepseek',
           "item_model" = 'deepseek-flash' WHERE "id" = 53"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into(), busy.clone().into()],
    )
    .await;

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    53,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 53, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-53'"#, vec![])
      .await,
    0,
    "the stage asks no slot of its role, though a seat of its role stands free"
  );

  let row = store::one(scratch.db(), r#"SELECT "item_agent" FROM "jobs" WHERE "id" = 53"#, vec![53.into()])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "item_agent").unwrap(),
    None,
    "the seat the row carried from the stage before is given up"
  );

  carried.abort();
  let _ = carried.await;
}

// A running job whose next stage runs as a role its project's queue holds no seat of waits there, as the queue's
// item does: it gives back the seat of the stage before, names the role and the queue as its wait though a global
// seat of the role stands free, waits for its supervisor once the project seats one, and goes on once the
// supervisor names that seat (docs/role-slots.md, 「A stage with no seat」, docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_whose_role_has_no_seat_in_its_project_waits_there_until_one_stands_and_then_for_its_supervisor()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  running(&scratch, "worker-a", 59, 119, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "project-3",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = NULL, "role" = 'scout' WHERE "id" = 59"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;
  // The seat the stage before held.
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('before', 'before', $1, 'job', 'scout', '/checkouts/worker-a', 'deepseek', 'deepseek-flash', '', 1,
           'active', 0, 'foreground', 'scout-p3')"#,
      vec![format!("{}59", dispatch::JOB_OWNER).into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    59,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let port = front(ground.clone()).await;
  let waiting = tokio::time::timeout(std::time::Duration::from_secs(30), async {
    loop {
      let member = read(port, 59).await;

      // The two stand on one row and are read one after the other, so both are waited for.
      if member["jobWaiting"]["for"] == "seat" && member["heldFor"].is_string() {
        return member;
      }

      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the job holds at its stage");

  assert_eq!(
    (&waiting["jobWaiting"]["seat"], &waiting["jobWaiting"]["place"], &waiting["heldFor"]),
    (
      &json!("worker"),
      &json!("project-3"),
      &json!("the queue project-3 holds no worker seat that could take it")
    ),
    "{waiting}"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "state" IN ('waiting', 'active')"#,
        vec![],
      )
      .await,
    0,
    "the seat of the stage before is given back, and no global seat is asked"
  );

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "place")
         VALUES ('worker-p3', 'worker', 'deepseek', 'deepseek-flash', 'project-3')"#,
      vec![],
    )
    .await;
  let wait = wait_written(&scratch, 59, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["place"], "project-3", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "state" IN ('waiting', 'active')"#,
        vec![],
      )
      .await,
    0,
    "no seat is asked once one stands: the stage waits for its supervisor"
  );

  name_stage(&scratch, 59, "implementation", "worker-p3").await;
  tokio::time::timeout(std::time::Duration::from_secs(30), carried)
    .await
    .expect("the job goes on once its supervisor names the seat")
    .unwrap();

  let let_in = store::one(
    scratch.db(),
    r#"SELECT "seat" FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "token" <> 'before'"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(let_in.try_get::<Option<String>>("", "seat").unwrap().as_deref(), Some("worker-p3"));
  assert_eq!(read(port, 59).await["heldFor"], Value::Null);
  assert_eq!(stage_wait(&scratch, 59, "implementation").await, None);
}

// A stage that names no agent waits while every seat of its role is busy and is let in on the first to free, no seat
// pinned while another stands empty (docs/role-slots.md, 「The line」); one that names its agent waits for that agent
// alone, however many other seats of its role stand free (docs/role-agents.md, 「Which agent a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_waits_for_the_seat_it_names_or_the_first_of_its_role_to_free() {
  for (case, job, names_seat) in [("naming no agent", 61, false), ("naming a seat", 62, true)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let ground = seeded(scratch.db(), home.path()).await;

    deepseek_balance(&ground, 5.0).await;
    let agents = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap();
    let first = agents[0].name.as_str();
    // The seat the ask waits on is the first kept busy.
    let busy = if names_seat { &agents[..1] } else { &agents[..] };

    for (at, agent) in busy.iter().enumerate() {
      kept_busy(&scratch, &format!("busy-{at}"), &agent.name).await;
    }

    let asked = stage_ask(job, names_seat.then_some(first));
    let request = dispatch::enqueue(&ground, &asked, dispatch::JOB, async |_, _| Ok(())).await.unwrap();

    assert!(dispatch::acquire(&ground, &request).await.unwrap().is_none(), "{case}: it waits");

    scratch
      .run(
        r#"UPDATE "role_slot_requests" SET "state" = 'released' WHERE "token" = 'busy-0'"#,
        vec![],
      )
      .await;

    let waiting = dispatch::request(&ground.db, &request.token).await.unwrap().unwrap();
    let let_in = dispatch::acquire(&ground, &waiting).await.unwrap().unwrap();

    assert_eq!(let_in.seat.as_deref(), Some(first), "{case}");
  }
}

// A stage that settles on the seat the job already holds is kept under its own number all the same, so a plan
// whose stages run on one agent still answers each stage with its own seat (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_keeps_the_seat_it_holds_records_it_as_its_own() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('stage-one', 'worker', 'registered', 'example-one')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-k", 53, 113, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": "stage-one", "model": null, "role": "worker" },
      "implementation": { "agent": "stage-one", "model": null, "role": "worker" },
      "verification": { "agent": "stage-one", "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'stage-one', "role" = 'worker',
           "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 53"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    53,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  assert_eq!(
    taken(&scratch, 53).await,
    json!({
      "2": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" }
    }),
    "the stage moved onto no new agent, yet its own seat stands kept under its own number"
  );
}

// A read of the job answers each stage of the plan, in its order, with the seat its own send took; the stage
// under way, which settled its seat before the job kept them one by one, is answered from the seat its row
// still holds (docs/job-review.md, 「Stages」, `docs/api.md`, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_answers_each_stage_with_the_seat_its_own_send_took() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-r", 54, 114, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = 'verifier-a', "role" = 'verifier', "item_provider" = 'registered',
           "item_model" = 'check-model', "stage_taken" = $1 WHERE "id" = 54"#,
      vec![
        json!({
          "1": { "role": "scout", "agent": "scout-a", "provider": "registered", "model": "find-model" },
          "2": { "role": "coder", "agent": "coder-a", "provider": "registered", "model": "work-model" },
        })
        .to_string()
        .into(),
      ],
    )
    .await;

  assert_eq!(
    read(port, 54).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": "scout-a", "provider": "registered",
        "model": "find-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "implementation", "role": "coder", "agent": "coder-a", "provider": "registered",
        "model": "work-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "verification", "role": "verifier", "agent": "verifier-a", "provider": "registered",
        "model": "check-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
    ]),
    "each stage answers with the seat its own send took, and the stage under way with the seat its row holds"
  );
}

// A stage the job has not reached is answered too: the role its plan names, no seat, and `taken` false
// (`docs/api.md`, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_the_job_has_not_reached_answers_with_its_role_alone() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-u", 55, 115, &fixed_plan(), 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = 'scout-a', "role" = 'scout', "item_provider" = 'registered',
           "item_model" = 'find-model' WHERE "id" = 55"#,
      vec![],
    )
    .await;

  assert_eq!(
    read(port, 55).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": "scout-a", "provider": "registered",
        "model": "find-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "implementation", "role": "coder", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "verification", "role": "verifier", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": null
      },
    ]),
    "the stages behind the one under way name no seat yet"
  );
}

// Where the investigation divided the work, every stage of the plan says how many parts there are, and each
// implementation names the part it works and its place among them; the investigation divided the work and the
// verification checks the whole, so neither works a part (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_names_the_part_each_stage_works() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let parts = ["The road in", "The road out"];
  let review = &policy::job_review::JOB_REVIEW;
  let mut stages: Vec<String> = vec![review.pipeline.node[0].instruction.clone()];

  for (at, part) in parts.iter().enumerate() {
    let index = (at + 1).to_string();
    let count = parts.len().to_string();
    let fills = [("index", index.as_str()), ("count", count.as_str()), ("part", part)];

    stages.push(policy::fill_marks(&review.part_work, &fills));
  }

  stages.push(review.pipeline.node[2].instruction.clone());

  running_at(&scratch, "worker-p", 56, 116, &stages.iter().map(String::as_str).collect::<Vec<_>>(), 2)
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $1, "item_agent" = 'coder-a', "role" = 'coder',
           "item_provider" = 'registered', "item_model" = 'work-model' WHERE "id" = 56"#,
      vec![json!(parts).to_string().into()],
    )
    .await;

  assert_eq!(
    read(port, 56).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": 2
      },
      {
        "key": "implementation", "role": "coder", "agent": "coder-a", "provider": "registered",
        "model": "work-model", "taken": true, "part": "The road in", "partIndex": 1, "parts": 2
      },
      {
        "key": "implementation", "role": "coder", "agent": null, "provider": null, "model": null,
        "taken": false, "part": "The road out", "partIndex": 2, "parts": 2
      },
      {
        "key": "verification", "role": "verifier", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": 2
      },
    ]),
    "each stage names the part it works, and the stage under way the seat its row holds"
  );
}

// A plan whose parts take turns with their reviews names, for each stage, the role of the node whose seat its sends
// run on and the part its place in the line is, not a part counted from the plan's length
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_names_the_seat_and_the_part_of_each_stage_of_an_interleaved_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  interleaved_job(&scratch, "worker-il", 57, 117, 3).await;
  scratch.run(r#"UPDATE "jobs" SET "role" = 'coder' WHERE "id" = 57"#, vec![]).await;

  let seats = read(port, 57).await["review"]["stageSeats"].clone();
  let stages: Vec<Value> = seats
    .as_array()
    .unwrap()
    .iter()
    .map(|seat| json!([seat["key"], seat["role"], seat["part"], seat["partIndex"], seat["parts"]]))
    .collect();

  assert_eq!(
    stages,
    vec![
      json!(["investigation", "scout", null, null, 2]),
      json!(["implementation", "coder", "The road in", 1, 2]),
      json!(["part_review", "coder", "The road in", 1, 2]),
      json!(["implementation", "coder", "The road out", 2, 2]),
      json!(["part_review", "coder", "The road out", 2, 2]),
      json!(["verification", "verifier", null, null, 2]),
    ],
    "{seats}"
  );
}

// The stage of a review runs on the seat of the node it examines: its sends take the implementation's seat and
// keep it under the review's own number (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_review_stage_settles_the_seat_of_the_node_it_examines() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('coder-seat', 'worker', 'registered', 'example-one')"#,
      vec![],
    )
    .await;
  interleaved_job(&scratch, "worker-is", 58, 118, 3).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": { "implementation": { "agent": "coder-seat", "model": null, "role": "worker" } }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'work', "stage_seats" = $1, "item_agent" = 'coder-seat',
           "role" = 'worker', "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 58"#,
      vec![seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    58,
    agency_jobs::job_review::ReviewSend {
      words: "Review the part.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  assert_eq!(
    taken(&scratch, 58).await,
    json!({
      "3": { "role": "worker", "agent": "coder-seat", "provider": "registered", "model": "example-one" }
    }),
    "the review took the seat of the implementation it examines, which its own node names none of"
  );
}

// The plan's three stages run as the scout, the coder and the verifier: the investigation and the implementation
// name no examiner and run on, and the verifier alone rules on the change the coder made
// (docs/job-review.md, 「Stages」).
#[test]
fn the_policy_runs_its_three_stages_as_scout_coder_and_verifier() {
  use policy::job_review::Examiner;

  let nodes = &agency_jobs::pipeline_graph::default().node;

  assert_eq!(
    nodes
      .iter()
      .map(|node| (node.key.as_str(), node.agent.as_str(), node.examiner()))
      .collect::<Vec<_>>(),
    vec![
      ("investigation", "scout", Examiner::None),
      ("implementation", "coder", Examiner::None),
      ("verification", "verifier", Examiner::Verifier),
    ]
  );
}

// A stage naming nothing runs as its role; the item's own `agent` and `model` name the first stage alone, and a
// stage's own labels stand over them (docs/repositories.md, 「An agent an item names」).
#[test]
fn each_stage_takes_its_role_and_the_first_stage_takes_the_item_s_own_agent() {
  use agency_server::repositories::stage_seat;

  let none = json!({});
  let first = stage_seat(&none, "investigation", "scout", true);
  let second = stage_seat(&none, "implementation", "coder", false);
  let last = stage_seat(&none, "verification", "verifier", false);

  assert_eq!((first.role.as_deref(), first.agent, first.model), (Some("scout"), None, None));
  assert_eq!((second.role.as_deref(), second.agent, second.model), (Some("coder"), None, None));
  assert_eq!((last.role.as_deref(), last.agent, last.model), (Some("verifier"), None, None));

  let labels = json!({
    "agent": "first",
    "model": "item-model",
    "agent-implementation": "implementer",
    "model-verification": "checking-model",
  });

  assert_eq!(stage_seat(&labels, "investigation", "scout", true).agent.as_deref(), Some("first"));
  assert_eq!(
    stage_seat(&labels, "implementation", "coder", false).agent.as_deref(),
    Some("implementer")
  );
  assert_eq!(
    stage_seat(&labels, "verification", "verifier", false).model.as_deref(),
    Some("checking-model")
  );
  // The item's own model reaches the first stage alone.
  assert!(stage_seat(&labels, "implementation", "coder", false).model.is_none());
  assert!(stage_seat(&labels, "verification", "verifier", false).agent.is_none());
}

// The queue offers an item naming nothing to the investigation's role, the scout, and a later stage's label to
// that stage's seat alone (docs/repositories.md, 「An agent an item names」).
#[test]
fn the_queue_offers_an_unlabelled_item_to_the_scout() {
  use agency_jobs::watches::queue_idle::open_of;

  let item = json!({ "id": 1, "title": "A change", "queueName": "todo", "labels": {} });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.role.as_deref(), Some("scout"));
  assert_eq!((open.agent, open.model), (None, None));

  let item = json!({ "id": 2, "title": "A change", "queueName": "todo",
    "labels": { "agent-implementation": "implementer" } });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.role.as_deref(), Some("scout"), "a later stage's label does not move the first");
  assert_eq!((open.agent, open.model), (None, None));

  let item = json!({ "id": 3, "title": "A change", "queueName": "todo",
    "labels": { "agent": "first" } });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.agent.as_deref(), Some("first"));
}

// A job of the coder role parked on its owner's question at the implementation stage, which names `coder-line`: its
// checkout and seat given up, and the send its review owes kept with the session it goes on in.
async fn parked_on_a_question(scratch: &Scratch, job: i64) {
  running(scratch, &format!("worker-{job}"), job, job + 100, &["one", "two", "three"]).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": "coder-line", "model": null, "role": "coder" },
      "verification": { "agent": null, "model": null, "role": "verifier" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_parked" = true, "review_stage" = 2,
           "review_step" = 'work', "review_stages" = $1, "stage_seats" = $2, "item_agent" = 'coder-line',
           "role" = 'coder', "item_provider" = 'deepseek', "item_model" = 'deepseek-flash',
           "owed_words" = 'Go on with the answer.',
           "review_session" = '{"provider":"deepseek","model":"deepseek-flash","session":"left-1"}'
         WHERE "id" = $3"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into(), job.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "assignments" SET "state" = 'released' WHERE "id" = $1"#, vec![job.into()])
    .await;
}

// Another live job at work on `agent`, in a checkout of its own.
async fn at_other_work(scratch: &Scratch, job: i64, agent: &str) {
  running(scratch, &format!("worker-{job}"), job, job + 100, &["one", "two", "three"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $2 WHERE "id" = $1"#, vec![job.into(), agent.into()])
    .await;
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('at-' || $1::text, 'at-' || $1::text, 'job-' || $1::text, 'job', 'coder', '/checkouts/', 'deepseek',
           'deepseek-flash', '', 1, 'active', 0, 'foreground', $2)"#,
      vec![job.into(), agent.into()],
    )
    .await;
}

// The job ended, and its slot given back with it.
async fn work_ended(scratch: &Scratch, job: i64) {
  scratch
    .run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = $1"#, vec![job.into()])
    .await;
  scratch
    .run(
      r#"DELETE FROM "role_slot_requests" WHERE "owner" = 'job-' || $1::text"#,
      vec![job.into()],
    )
    .await;
}

// The coder role with its two agents, `coder-line` and `coder-spare`, on a ground whose sends go out.
async fn two_coders(scratch: &Scratch, home: &std::path::Path) -> (Arc<Ground>, Peers) {
  crate::support::grounds::standalone(&home.join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = Arc::new(seeded_with(scratch.db(), home, &vars).await);

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::stage_roles(scratch.db()).await;
  scratch
    .run(
      r#"UPDATE "roles" SET "provider_order" = (SELECT "provider_order" FROM "roles" WHERE "name" = 'worker'),
           "line" = (SELECT "line" FROM "roles" WHERE "name" = 'worker') WHERE "name" = 'coder'"#,
      vec![],
    )
    .await;

  agents_of(&ground, "coder", &["coder-line", "coder-spare"]).await;

  (ground, peers)
}

// Agents of `role` on the road the seeded worker runs on.
async fn agents_of(ground: &Ground, role: &str, names: &[&str]) {
  let seat = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap().remove(0);

  for name in names {
    let agent = agency_server::role_agents::RoleAgent {
      name: (*name).into(),
      role: role.into(),
      label: None,
      ..seat.clone()
    };

    agency_server::role_agents::write(&ground.db, &agent).await.unwrap();
  }
}

async fn until_counted(scratch: &Scratch, sql: &str, job: i64, what: &str) {
  tokio::time::timeout(Duration::from_secs(30), async {
    while scratch.count(sql, vec![job.into()]).await == 0 {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  })
  .await
  .unwrap_or_else(|_| panic!("{what}"));
}

// The session each send went out on, once the job's send is out.
async fn gone_out_on(sessions: &StandIn) -> Option<String> {
  crate::server::control::job_branches::sent(sessions, 1).await;

  sessions.sends()[0].1.clone()
}

// The answer to a parked job's question sends it on with the agent it ran on where that one is free, else with a free
// agent of its role, in the session it left (docs/job-review.md, 「The owner's word」).
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_goes_on_with_its_own_agent_or_a_free_one_of_its_role() {
  for (case, job, busy, takes) in [
    ("its agent is free", 5891, None, "coder-line"),
    ("its agent is at other work", 5897, Some("coder-line"), "coder-spare"),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers) = two_coders(&scratch, home.path()).await;

    parked_on_a_question(&scratch, job).await;

    if let Some(agent) = busy {
      at_other_work(&scratch, 5892, agent).await;
    }

    let sessions = StandIn::holding();

    assert_eq!(work::resume_launches(&ground, Some(sessions.clone())).await, 1, "{case}");
    assert_eq!(gone_out_on(&sessions).await.as_deref(), Some("left-1"), "{case}");
    assert_eq!(stage_agent(&scratch, job, "implementation").await.as_deref(), Some(takes), "{case}");
    assert_eq!(item_agent(&scratch, job).await.as_deref(), Some(takes), "{case}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_with_no_free_agent_stays_parked_and_takes_the_first_that_frees() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  parked_on_a_question(&scratch, 5896).await;
  scratch
    .run(r#"UPDATE "jobs" SET "run_name" = 'job-5896' WHERE "id" = 5896"#, vec![])
    .await;
  at_other_work(&scratch, 5892, "coder-line").await;
  at_other_work(&scratch, 5893, "coder-spare").await;

  let sessions = StandIn::holding();

  work::resume_launches(&ground, Some(sessions.clone())).await;
  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_kind" = 'seat' AND "review_parked""#,
    5896,
    "the parked job waits for a seat",
  )
  .await;
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "assignments" WHERE "id" = 5896 AND "state" = 'released'"#,
        vec![]
      )
      .await,
    1,
    "no checkout is held while it waits"
  );
  // A move of the stage asked while the job waits sends it to the new seat, not away.
  let stops = agency_jobs::agency::RunStops::of_ground(&ground);

  assert!(work::move_send(&ground, &stops, 5896, "The owner moved the stage.").await.unwrap());
  work_ended(&scratch, 5893).await;

  assert_eq!(gone_out_on(&sessions).await.as_deref(), Some("left-1"));
  assert_eq!(stage_agent(&scratch, 5896, "implementation").await.as_deref(), Some("coder-spare"));
  assert_eq!(sessions.sends().len(), 1);
  assert_eq!(agency_server::queue::stops::job_move_reason(scratch.db(), 5896).await.unwrap(), None);
  assert!(!agency_server::queue::cancels::standing_named(scratch.db(), "job-5896").await.unwrap());
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 5896 AND "held_for" IS NULL"#, vec![])
      .await,
    1
  );
}

// A seat the supervisor moved the stage to while the job was parked is kept, busy as it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_waits_for_the_agent_its_supervisor_moved_it_to() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  parked_on_a_question(&scratch, 5894).await;
  name_stage(&scratch, 5894, "implementation", "coder-spare").await;
  at_other_work(&scratch, 5892, "coder-spare").await;
  work::resume_launches(&ground, Some(StandIn::holding())).await;
  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "role_slot_requests"
         WHERE "owner" = 'job-' || $1::text AND "state" = 'waiting' AND "agent_wanted" = 'coder-spare'"#,
    5894,
    "the job waits in the line of the agent its supervisor named",
  )
  .await;

  assert_eq!(stage_agent(&scratch, 5894, "implementation").await.as_deref(), Some("coder-spare"));
}

// A stage whose agent was chosen keeps it while that agent is at other work, though another of its role is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_waits_for_the_agent_chosen_for_its_stage() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  parked_on_a_question(&scratch, 5905).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" =
           jsonb_set("stage_seats"::jsonb, '{named}', '["implementation"]')::text WHERE "id" = 5905"#,
      vec![],
    )
    .await;
  at_other_work(&scratch, 5892, "coder-line").await;
  work::resume_launches(&ground, Some(StandIn::holding())).await;
  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "role_slot_requests"
         WHERE "owner" = 'job-' || $1::text AND "state" = 'waiting' AND "agent_wanted" = 'coder-line'"#,
    5905,
    "the job waits in the line of the agent chosen for its stage",
  )
  .await;

  assert_eq!(stage_agent(&scratch, 5905, "implementation").await.as_deref(), Some("coder-line"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_at_no_stage_asks_for_a_free_agent_of_its_role_where_its_own_is_busy() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  parked_on_a_question(&scratch, 5895).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_stage" = NULL WHERE "id" = 5895"#, vec![])
    .await;
  at_other_work(&scratch, 5892, "coder-line").await;
  scratch
    .run(r#"UPDATE "role_agents" SET "rest" = 1 WHERE "name" = 'coder-spare'"#, vec![])
    .await;

  let sessions = StandIn::holding();

  work::resume_launches(&ground, Some(sessions.clone())).await;
  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs"
         WHERE "id" = $1 AND "held_kind" = 'seat' AND "held_for" LIKE '%on the model deepseek-flash%'"#,
    5895,
    "the job waits rather than take a seat at rest",
  )
  .await;
  assert_eq!(item_agent(&scratch, 5895).await.as_deref(), Some("coder-line"));
  scratch
    .run(r#"UPDATE "role_agents" SET "rest" = 0 WHERE "name" = 'coder-spare'"#, vec![])
    .await;
  gone_out_on(&sessions).await;

  assert_eq!(item_agent(&scratch, 5895).await.as_deref(), Some("coder-spare"));
}

// The stage it moved while it waited for its checkout moves again where that agent is taken before the checkout frees.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_waiting_for_its_checkout_moves_again_where_the_agent_it_moved_to_is_taken() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  parked_on_a_question(&scratch, 5898).await;
  at_other_work(&scratch, 5892, "coder-line").await;
  running(&scratch, "worker-5893", 5893, 5993, &["one", "two", "three"]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "worker_name" = 'worker-5898' WHERE "id" = 5893"#, vec![])
    .await;

  let sessions = StandIn::holding();

  work::resume_launches(&ground, Some(sessions.clone())).await;
  until_counted(
    &scratch,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_kind" = 'checkout'"#,
    5898,
    "the job waits for its checkout",
  )
  .await;
  assert_eq!(stage_agent(&scratch, 5898, "implementation").await.as_deref(), Some("coder-spare"));
  work_ended(&scratch, 5892).await;
  at_other_work(&scratch, 5894, "coder-spare").await;
  work_ended(&scratch, 5893).await;

  assert_eq!(gone_out_on(&sessions).await.as_deref(), Some("left-1"));
  assert_eq!(stage_agent(&scratch, 5898, "implementation").await.as_deref(), Some("coder-line"));
}

// A seat of the coder role laid beside the two of `two_coders`, a copy of one of them.
async fn another_coder(ground: &Ground, name: &str, rest: bool, model: Option<&str>) {
  let mut seat = agency_server::role_agents::of_role(&ground.db, "coder").await.unwrap().remove(0);

  seat.name = name.into();
  seat.rest = rest;

  if let Some(model) = model {
    seat.model = Some(model.into());
  }

  agency_server::role_agents::write(&ground.db, &seat).await.unwrap();
}

// The answer to a parked job's question, its own agent busy: the stage goes to no seat that rests, by its switch or
// for peak hours, or runs another model, and waits saying which model it waits for until such a seat can work.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_waits_for_a_seat_of_its_model_that_can_work() {
  for (case, job, unfit, fit) in [
    ("the free seat rests", 5871, r#""rest" = 1"#, r#""rest" = 0"#),
    (
      "the free seat runs another model",
      5872,
      r#""model" = 'example-other'"#,
      r#""model" = 'deepseek-flash'"#,
    ),
    ("the free seat rests for peak hours", 5873, r#""peak_rest" = 1"#, r#""peak_rest" = 0"#),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers) = two_coders(&scratch, home.path()).await;
    let spare = async |set: &str| {
      let sql = format!(r#"UPDATE "role_agents" SET {set} WHERE "name" = 'coder-spare'"#);

      scratch.run(&sql, vec![]).await;
    };

    scratch
      .run(
        r#"WITH "added" AS (
             INSERT INTO "rest_windows" ("days", "starts", "ends", "timezone", "updated_at")
               VALUES ('[1,2,3,4,5,6,7]', '00:00', '00:00', 'UTC', 0) RETURNING "id")
           INSERT INTO "rest_window_providers" ("window_id", "provider") SELECT "id", 'deepseek' FROM "added""#,
        vec![],
      )
      .await;
    spare(unfit).await;
    parked_on_a_question(&scratch, job).await;
    at_other_work(&scratch, 5892, "coder-line").await;

    let sessions = StandIn::holding();

    work::resume_launches(&ground, Some(sessions.clone())).await;
    until_counted(
      &scratch,
      r#"SELECT COUNT(*) FROM "jobs"
           WHERE "id" = $1 AND "held_kind" = 'seat' AND "held_for" LIKE '%on the model deepseek-flash%'"#,
      job,
      case,
    )
    .await;
    assert_eq!(
      stage_agent(&scratch, job, "implementation").await.as_deref(),
      Some("coder-line"),
      "{case}"
    );

    spare(fit).await;

    assert_eq!(gone_out_on(&sessions).await.as_deref(), Some("left-1"), "{case}");
    assert_eq!(
      stage_agent(&scratch, job, "implementation").await.as_deref(),
      Some("coder-spare"),
      "{case}"
    );
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_job_passes_resting_and_other_models_seats_for_one_of_its_model() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;

  another_coder(&ground, "coder-a-rests", true, None).await;
  another_coder(&ground, "coder-b-other", false, Some("example-other")).await;
  parked_on_a_question(&scratch, 5874).await;
  at_other_work(&scratch, 5892, "coder-line").await;

  let sessions = StandIn::holding();

  work::resume_launches(&ground, Some(sessions.clone())).await;
  gone_out_on(&sessions).await;

  assert_eq!(stage_agent(&scratch, 5874, "implementation").await.as_deref(), Some("coder-spare"));
}

// The stage a job's send goes out for, whose seat names `agent`, which last ran it on deepseek-flash at stage `ran`.
struct Again<'a> {
  job: i64,
  plan: &'a [&'a str],
  stage: i64,
  ran: i64,
  stage_key: &'a str,
  role: &'a str,
  agent: &'a str,
}

// The implementation sent back to it, which `coder-line` ran before the verification.
fn sent_back_to_coder_line(job: i64) -> Again<'static> {
  Again {
    job,
    plan: &["one", "two", "three"],
    stage: 2,
    ran: 2,
    stage_key: "implementation",
    role: "coder",
    agent: "coder-line",
  }
}

async fn about_to_go_again(scratch: &Scratch, again: &Again<'_>, chosen: bool) {
  let job = again.job;

  running(scratch, &format!("worker-{job}"), job, job + 100, again.plan).await;

  let named = if chosen { vec![again.stage_key] } else { Vec::new() };
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": { again.stage_key: { "agent": again.agent, "model": null, "role": again.role } },
    "named": named,
  });
  let ran = json!({
    again.ran.to_string(): {
      "role": again.role, "agent": again.agent, "provider": "deepseek", "model": "deepseek-flash", "begun": true,
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = $1, "review_step" = 'work', "review_stages" = $2, "stage_seats" = $3,
           "stage_taken" = $4, "role" = 'coder', "item_agent" = 'coder-line', "item_provider" = 'deepseek',
           "item_model" = 'deepseek-flash' WHERE "id" = $5"#,
      vec![
        again.stage.into(),
        json!(again.plan).to_string().into(),
        seats.to_string().into(),
        ran.to_string().into(),
        job.into(),
      ],
    )
    .await;
}

fn carried_send(ground: &Arc<Ground>, sessions: &Arc<StandIn>, job: i64) -> tokio::task::JoinHandle<()> {
  let send = work::carry_review_send(
    ground.clone(),
    Some(sessions.clone()),
    job,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  );

  tokio::spawn(async move {
    send.await;
  })
}

// The job held in the line of the agent its stage names, which it is only after it looked whether to move.
async fn held_in_line(scratch: &Scratch, job: i64) {
  until_counted(
    scratch,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_kind" = 'seat' AND "held_of" = 'coder-line'"#,
    job,
    "the job waits in its agent's line",
  )
  .await;
}

// A stage sent back goes out on the agent that ran it where that one is free, at once on a free one of its model
// where another job keeps it, and waits for it all the same where it was chosen for the stage.
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_sent_back_leaves_a_busy_agent_nobody_chose_and_no_other() {
  for (case, busy, chosen, takes) in [
    ("its agent is free", false, false, Some("coder-line")),
    ("its agent is at other work", true, false, Some("coder-spare")),
    ("its chosen agent is at other work", true, true, None),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers) = two_coders(&scratch, home.path()).await;
    let sessions = StandIn::holding();

    about_to_go_again(&scratch, &sent_back_to_coder_line(5901), chosen).await;

    if busy {
      at_other_work(&scratch, 5892, "coder-line").await;
    }

    let carried = carried_send(&ground, &sessions, 5901);

    match takes {
      Some(takes) => {
        crate::server::control::job_branches::sent(&sessions, 1).await;
        assert_eq!(item_agent(&scratch, 5901).await.as_deref(), Some(takes), "{case}");
        assert_eq!(stage_agent(&scratch, 5901, "implementation").await.as_deref(), Some(takes), "{case}");
      }
      None => {
        held_in_line(&scratch, 5901).await;
        assert_eq!(
          stage_agent(&scratch, 5901, "implementation").await.as_deref(),
          Some("coder-line"),
          "{case}"
        );
        assert!(sessions.sends().is_empty(), "{case}");
      }
    }

    carried.abort();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_waits_past_a_free_agent_of_another_model_for_the_first_of_its_own() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = two_coders(&scratch, home.path()).await;
  let sessions = StandIn::holding();

  agents_of(&ground, "coder", &["coder-other"]).await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "model" = 'deepseek-pro' WHERE "name" = 'coder-other'"#,
      vec![],
    )
    .await;
  about_to_go_again(&scratch, &sent_back_to_coder_line(5902), false).await;
  at_other_work(&scratch, 5892, "coder-line").await;
  at_other_work(&scratch, 5893, "coder-spare").await;

  let carried = carried_send(&ground, &sessions, 5902);

  held_in_line(&scratch, 5902).await;
  assert!(sessions.sends().is_empty(), "the other model's agent is not taken");
  work_ended(&scratch, 5893).await;
  crate::server::control::job_branches::sent(&sessions, 1).await;
  assert_eq!(item_agent(&scratch, 5902).await.as_deref(), Some("coder-spare"));
  carried.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_next_part_and_a_verification_opened_again_leave_a_busy_agent_too() {
  let next_part = Again {
    plan: &["one", "two", "three", "four"],
    stage: 3,
    ..sent_back_to_coder_line(5903)
  };
  let verification = Again {
    stage: 3,
    ran: 3,
    stage_key: "verification",
    role: "verifier",
    agent: "verifier-line",
    ..sent_back_to_coder_line(5904)
  };

  for (case, again, spare) in [
    ("the next part", next_part, "coder-spare"),
    ("the verification opened again", verification, "verifier-spare"),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, _peers) = two_coders(&scratch, home.path()).await;
    let sessions = StandIn::holding();

    scratch
      .run(
        r#"UPDATE "roles" SET "provider_order" = (SELECT "provider_order" FROM "roles" WHERE "name" = 'worker'),
             "line" = (SELECT "line" FROM "roles" WHERE "name" = 'worker') WHERE "name" = 'verifier'"#,
        vec![],
      )
      .await;
    agents_of(&ground, "verifier", &["verifier-line", "verifier-spare"]).await;
    about_to_go_again(&scratch, &again, false).await;
    at_other_work(&scratch, 5892, again.agent).await;
    // The other work runs as the role of the agent it keeps, whose line it fills.
    scratch
      .run(
        r#"UPDATE "role_slot_requests" SET "role" = $1 WHERE "owner" = 'job-5892'"#,
        vec![again.role.into()],
      )
      .await;

    let carried = carried_send(&ground, &sessions, again.job);

    crate::server::control::job_branches::sent(&sessions, 1).await;
    assert_eq!(
      stage_agent(&scratch, again.job, again.stage_key).await.as_deref(),
      Some(spare),
      "{case}"
    );
    assert_eq!(item_agent(&scratch, again.job).await.as_deref(), Some(spare), "{case}");
    carried.abort();
  }
}
