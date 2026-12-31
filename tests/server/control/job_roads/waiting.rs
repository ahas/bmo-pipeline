//! A job waiting for a road or for its agent.

use super::*;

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
  let seats = serde_json::json!({
    "place": "global",
    "stages": { "implementation": { "agent": agent } },
    "named": ["implementation"],
  });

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
