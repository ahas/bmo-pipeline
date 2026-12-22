//! Checks and waits of a review.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn the_owner_s_word_holds_the_review_gives_the_checkout_up_past_its_wait_and_comes_back_as_a_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "escalating-chat-agent";
  let vars = std::collections::BTreeMap::new();

  running(&scratch, "worker-v", 25, 65, &[]).await;
  seated(&scratch, 25).await;
  agency_jobs::job_review::reported(&ground, 25, "Done, but one matter is the owner's.", None, true).await;

  // Past the ceiling the work may be put to the owner: refused here only because this ground names no job
  // service to ask the question in, never as too early.
  scratch.run(r#"UPDATE "jobs" SET "rejections" = 10 WHERE "id" = 25"#, vec![]).await;

  let (status, refused) = review(port, agent, 25, "escalate", Some("Is the colour his call?")).await;

  assert_eq!((status, refused["code"].as_str()), (502, Some("upstream-failed")), "{refused}");

  // While the owner's question waits, nothing of the review moves.
  scratch.run(r#"UPDATE "jobs" SET "review_question" = 77 WHERE "id" = 25"#, vec![]).await;

  let (status, refused) = review(port, agent, 25, "pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("awaits-owner")), "{refused}");

  // Past its due time the job gives its checkout up, its item still its own.
  agency_jobs::job_review::question_due(scratch.db(), &vars, 77).await.unwrap();

  let member = read(port, 25).await;

  assert_eq!(
    (&member["state"], &member["review"]["parked"]),
    (&json!("reviewing"), &json!(true)),
    "{member}"
  );
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/25", None).await.1["state"], "released");

  // Paused so, it answers for its agent no longer: the seat is given back for a job waiting on that agent.
  assert_eq!(seat_state(&scratch, 25).await, 1);
  agency_jobs::control::work::paused_seats_given_back(&ground).await;
  assert_eq!(seat_state(&scratch, 25).await, 0);

  // The owner's answer comes back as the check due, and the review moves again.
  agency_jobs::job_review::ruled(
    scratch.db(),
    &vars,
    &json!({ "questionId": 77, "choice": "Send the work back", "text": "Settle the colour yourself." }),
  )
  .await;

  assert_eq!(read(port, 25).await["review"]["question"], Value::Null);

  // Sent back, the job takes its checkout again before its send goes out.
  let (status, member) =
    review(port, agent, 25, "reject", Some("The owner says: settle the colour yourself.")).await;

  assert_eq!(status, 200, "{member}");

  let member = until_state(port, 25, "stopped").await;

  assert_eq!(member["review"]["parked"], false, "{member}");
}

// A review that stands with no send running past its park span holds no seat (docs/job-review.md, 「The checks」):
// the minute pass gives its checkout up and parks it, its agent's seat is given back for a job waiting on it, and
// its next send takes the checkout again and leaves the parked state.
#[tokio::test(flavor = "multi_thread")]
async fn a_review_waiting_past_its_park_span_gives_its_seat_back_and_takes_its_checkout_again() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parked-review-agent";

  peers.lock().unwrap().items.insert(66, item(66, "leased", json!({ "scope": "-660" })));
  running(&scratch, "worker-p", 26, 66, &[]).await;
  seated(&scratch, 26).await;
  agency_jobs::job_review::reported(&ground, 26, "Done.", None, true).await;

  // Past the park span, the minute pass gives the checkout up and parks the review.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_since" = $1 WHERE "id" = 26"#,
      vec![(now_ms() - 70 * 60_000).into()],
    )
    .await;

  assert_eq!(agency_jobs::job_notices::long_reviews(scratch.db(), &vars).await.unwrap(), 1);

  let member = read(port, 26).await;

  assert_eq!(
    (&member["state"], &member["review"]["parked"]),
    (&json!("reviewing"), &json!(true)),
    "{member}"
  );
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/26", None).await.1["state"], "released");

  // Parked so, it answers for its agent no longer: the seat is given back for a job waiting on that agent.
  assert_eq!(seat_state(&scratch, 26).await, 1);
  agency_jobs::control::work::paused_seats_given_back(&ground).await;
  assert_eq!(seat_state(&scratch, 26).await, 0);

  // Its next send takes the checkout again before it goes out and leaves the parked state.
  let (status, member) = review(port, agent, 26, "reject", Some("Do it again.")).await;

  assert_eq!(status, 200, "{member}");

  let member = until_state(port, 26, "stopped").await;

  assert_eq!(member["review"]["parked"], false, "{member}");
}

// One question is one row told once (docs/job-review.md, 「The owner's word」): an escalation made again after its
// question landed but its answer was lost takes the question that waits; with no reply it stays open and the job
// waits on it; a settling reply alone lets the review move; and a question already answered is never taken again.
#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_made_again_asks_the_owner_once_and_waits_until_a_reply_settles_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "asking-once-agent";
  let words = Some("Is the colour his call?");
  let first = format!("{QUESTION_OWED}1");

  peers.lock().unwrap().items.insert(67, item(67, "leased", json!({ "scope": "-670" })));
  settings::set(db, CURSOR_KEY, "0").await.unwrap();
  running(&scratch, "worker-q", 27, 67, &[]).await;
  agency_jobs::job_review::reported(&ground, 27, "Done, but one matter is the owner's.", None, true).await;
  scratch.run(r#"UPDATE "jobs" SET "rejections" = 10 WHERE "id" = 27"#, vec![]).await;

  // The question lands, but its answer is lost on the way back.
  peers.lock().unwrap().lost.insert("POST /questions".to_owned());

  let (status, refused) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, refused["code"].as_str()), (502, Some("upstream-failed")), "{refused}");
  peers.lock().unwrap().lost.clear();

  // Made again, the escalation takes the question that waits rather than asking the owner a second time.
  let (status, member) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, &member["review"]["question"]), (200, &json!(1)), "{member}");
  assert_eq!(peers.lock().unwrap().questions.len(), 1, "one question, one row");

  // The escalation goes to the supervisor, which settles it or puts it to the owner in its own words, with the
  // choice the work needs as its recommendation.
  {
    let held = peers.lock().unwrap();
    let asked = held
      .calls
      .iter()
      .find(|call| call.method.as_str() == "POST" && call.path == "/questions")
      .expect("the question asked");

    assert_eq!(asked.body["addressee"], "supervisor");
    assert_eq!(asked.body["choices"].as_array().map(Vec::len), Some(2), "a choice is offered");
    assert_eq!(
      asked.body["recommendation"]["answer"], asked.body["choices"][1],
      "taking it moves the work"
    );
    assert_eq!(asked.bearer.as_deref(), Some("supervisors-token"));
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();
  let questions_told: Vec<_> = told
    .iter()
    .filter(|said| said["kind"].as_str().is_some_and(|kind| kind.starts_with(QUESTION_OWED)))
    .collect();

  assert_eq!(questions_told.len(), 1, "told once: {questions_told:?}");

  // With no reply the question stays open: nothing here moves its state, and the job waits on it.
  {
    let held = peers.lock().unwrap();

    assert_eq!(held.questions[0]["state"], "open");
    assert!(
      !held
        .calls
        .iter()
        .any(|call| call.method.as_str() == "PATCH" && call.path.starts_with("/questions"))
    );
  }
  assert_eq!(read(port, 27).await["review"]["question"], json!(1));
  assert!(!owed(db, &first).await.unwrap().is_empty(), "its instruction still owed");

  // A settling reply answers it: the instruction is let go and the owner's word comes back as the check due.
  peers.lock().unwrap().settle(1, "Send the work back");
  pass(db, &vars).await.unwrap();

  assert!(owed(db, &first).await.unwrap().is_empty(), "its instruction let go");

  let member = read(port, 27).await;

  assert_eq!(
    (&member["state"], &member["review"]["question"]),
    (&json!("reviewing"), &Value::Null),
    "{member}"
  );

  // The same words put to the owner again once he answered are a new question: an answered one is never taken.
  let (status, member) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, &member["review"]["question"]), (200, &json!(2)), "{member}");
  assert_eq!(peers.lock().unwrap().questions.len(), 2);
}

// A check told while the receiver is cut — nothing listening at its address — stays owed with its line whole, and
// once the receiver stands again and agency starts again the line is told: one line naming the item, the job, the
// stage, the round and the check (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_check_owed_across_a_cut_receiver_and_a_restart_is_told_as_its_one_line() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, live) = stand().await;
  // The receiver cut: its address holds nothing that listens, so the first try is refused at the connection.
  let cut = {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();

    format!("http://{}", listener.local_addr().unwrap())
  };
  let mut vars = live.clone();

  vars.insert("BMO_RECEIVER_URL".to_owned(), cut);

  let machine = Machine::with_env(
    vars.iter().map(|(name, value)| (name.clone(), value.clone())).chain([
      ("HOME".to_owned(), home.path().to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
    ]),
    home.path().join("data"),
  );
  let service = Service::new(
    scratch.db().clone(),
    Config::read(|name| HashMap::<String, String>::new().get(name).cloned()).unwrap(),
  );
  let ground = Ground::new(&service, &machine, None);

  peers.lock().unwrap().items.insert(67, item(67, "leased", json!({ "roomId": -5 })));
  scratch
    .run(
      r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
            "thinking", "walked", "added_at", "keeps_research", "languages")
         VALUES ('narrow', 'Narrow', 'served', 200000, 8000, 1, 1, 1, 0, '["English"]')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-l", 27, 67, &[]).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = '{"provider":"registered","model":"narrow","session":"s-27"}'
         WHERE "id" = 27"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 27, "The work is done, reported in English.", None, true)
    .await;

  assert!(peers.lock().unwrap().instructed().is_empty(), "nothing reached a receiver that was cut");
  assert_eq!(owed(scratch.db(), "job-review:67").await.unwrap().len(), 1, "the check stays owed");

  // The receiver stands again and agency starts again: the owed check is told then, its line whole.
  restarted(scratch.db()).await.unwrap();
  assert_eq!(send_due(scratch.db(), &live).await.unwrap(), 1);

  let told = peers.lock().unwrap().instructed();
  let last = told.last().unwrap();

  assert_eq!(last["kind"], "job-review:67");
  assert_eq!(last["said"]["order"], "Job#67 review: job 27, stage 2/3, round 1, check promises");
}
