//! Work sent back.

use super::seats::{agents_of, at_other_work, carried_send, two_coders};
use super::*;

// The verifier's fail is the stage's ruling too: the implementation is handed the work again with the verifier's
// grounds (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_fails_the_change_and_hands_the_implementation_the_work() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(121, item(121, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vf", 81, 121, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-vf", false, false).await;

  agency_jobs::job_review::reported(&ground, 81, "The guard still refuses a good command.", None, true)
    .await;

  assert_eq!(
    stands(&scratch, 81).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  let send = owed_send(&scratch, 81).await;
  let words = send[1].as_str().unwrap_or_default();
  let review = &policy::job_review::JOB_REVIEW;

  assert!(words.contains("The verifier checked the change and it does not pass"), "{words}");
  assert!(words.contains("The guard still refuses a good command."), "{words}");
  assert!(
    words.contains(review.run_on_ask.trim()) && !words.contains(review.done_ask.trim()),
    "the rework works a stage that is not examined, so it is asked for the word that runs it on: {words}"
  );
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 81"#, vec![]).await,
    1,
    "the verifier's fail is counted"
  );

  let entries = peers.lock().unwrap().reviews[&121].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(kinds.ends_with(&["report", "rejection"]), "{kinds:?}");

  // The work going back is a send its job carries, not a review waiting: the row says running at once, and the
  // log keeps the move with its code.
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 81 AND "state" = 'running'"#, vec![])
      .await,
    1,
    "a verifier's fail is the job's next send, not a review"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "agent_log" WHERE "job_id" = 81 AND "kind" = 'note'
             AND "metadata" LIKE '%"code":"verifier-rejected"%'"#,
        vec![],
      )
      .await,
    1,
    "the verifier's fail is one note in the job's log, carrying its code"
  );
}

// The rework a failed verification hands back works a stage that is not examined, so it is closed with that stage's
// own word: the send saying it runs the change on to the verification again, with the rework's report and the diff
// beside it, and nothing told to the orderer (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_after_a_failed_verification_runs_on_to_the_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;

  peers.lock().unwrap().items.insert(125, item(125, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vw", 85, 125, &fixed_plan(), 3).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-vw", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-vw", "work/125");

  agency_jobs::job_review::reported(&ground, 85, "The guard still refuses a good command.", None, true)
    .await;

  assert_eq!(
    stands(&scratch, 85).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  // The rework's send went out, which is what stands the job running again as the send is carried.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 85"#, vec![]).await;
  std::fs::write(std::path::Path::new(&base).join("rework.txt"), "mended\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "rework.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "mend the guard"]);
  said_done(&ground, 85, &[]).await;

  let handed =
    agency_jobs::job_review::reported(&ground, 85, "The guard now takes a good command.", None, true)
      .await
      .expect("the rework ran on to the verification");

  assert!(
    handed.words.contains("stage 3 of 3"),
    "the verification is handed over again: {}",
    handed.words
  );
  assert!(
    handed.words.contains(review.verifier_ask.trim()),
    "the verifier is asked to rule on the change: {}",
    handed.words
  );
  assert!(
    handed.words.contains("The guard now takes a good command."),
    "the rework's own report goes with it: {}",
    handed.words
  );
  assert!(
    handed.words.contains("+++ b/rework.txt") && !handed.words.contains("+++ b/guard.txt"),
    "the change since the failed verdict goes with it, and not the change before: {}",
    handed.words
  );
  assert!(
    !handed.words.contains("The review passed"),
    "nothing examined the rework, so the verifier is told of no passing: {}",
    handed.words
  );

  assert_eq!(
    stands(&scratch, 85).await,
    json!({ "stage": 3, "waits": null, "step": "work" }),
    "the rework ran on, with its send going out"
  );
  assert_eq!(waits(&scratch, 85).await, Value::Null, "no wait is written where a stage ran on");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&125].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(
    kinds,
    ["report", "rejection", "report"],
    "the rework's report stands with no verdict: {kinds:?}"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A verification handed back to its implementation and run on again writes the change's files anew from what the
// branches hold then: a repository whose diff is mended has the new content in its file, and one whose change is
// gone leaves no file in the folder and no name in the instruction, the rest still passing the bound
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_after_a_failed_verification_hands_the_change_over_again_as_files_written_anew() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(133, item(133, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-rw", 86, 133, &fixed_plan()).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 86"#, vec![]).await;

  let kept = changed_repository(&scratch, home.path(), "worker-rw", 133, 3_000).await;
  let gone = changed_repository(&scratch, home.path(), "other-rw", 133, 3_000).await;
  let folder = change_files(&ground, "worker-rw", 133);

  said_done(&ground, 86, &[]).await;

  let first = agency_jobs::job_review::reported(&ground, 86, "The change is made.", None, true)
    .await
    .expect("the implementation ran on to the verification");

  assert!(first.words.contains("stage 3 of 3"), "{}", first.words);
  assert!(folder.join("worker-rw.diff").exists() && folder.join("other-rw.diff").exists());
  assert!(first.words.contains("other-rw.diff"), "{}", first.words);

  // The verifier's report fails the change: it goes back to the implementation.
  agency_jobs::job_review::reported(&ground, 86, "The change does not hold.", None, true).await;

  assert_eq!(
    stands(&scratch, 86).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  // The rework mends one repository and takes the other's change away.
  let at = crate::support::git::at(std::path::Path::new(&kept));

  std::fs::OpenOptions::new()
    .append(true)
    .open(std::path::Path::new(&kept).join("big.txt"))
    .and_then(|mut file| std::io::Write::write_all(&mut file, b"mended line\n"))
    .unwrap();
  crate::support::git::git(&["-C", &at, "commit", "-q", "-a", "-m", "mend"]);
  crate::support::git::git(&["-C", &gone, "checkout", "-q", "main"]);
  crate::support::git::git(&["-C", &gone, "branch", "-q", "-D", "work/133"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  said_done(&ground, 86, &[]).await;

  let again = agency_jobs::job_review::reported(&ground, 86, "The change is mended.", None, true)
    .await
    .expect("the rework ran on to the verification again");

  assert!(again.words.contains("stage 3 of 3"), "{}", again.words);

  let mended = std::fs::read_to_string(folder.join("worker-rw.diff")).unwrap();

  assert!(mended.contains("+mended line"), "the file holds the new content");
  assert!(
    mended.len() > policy::job_review::JOB_REVIEW.stage_diff_most,
    "the rest still passes the bound"
  );
  assert!(again.words.contains("worker-rw.diff"), "{}", again.words);
  assert!(!folder.join("other-rw.diff").exists(), "a repository with no change leaves no file");
  assert!(
    !again.words.contains("other-rw"),
    "its name stands nowhere in the instruction: {}",
    again.words
  );
}

// Where a stage that is not examined could not run on and its report reached the orderer, the rework the orderer
// sends back is closed with that stage's own word as well, so the mended work runs on to the stage behind it instead
// of coming back for a second examination of a report nobody is asked to read
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_of_a_stage_that_is_not_examined_is_asked_for_the_word_that_runs_it_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "reworking-chat-agent";
  let asked = &policy::job_review::JOB_REVIEW;

  // The implementation's send did not say its step is done, so its report is told with what was found.
  running(&scratch, "worker-rw", 86, 126, &[]).await;
  agency_jobs::job_review::reported(
    &ground,
    86,
    "The guard is cut, though its test still fails.",
    None,
    true,
  )
  .await;

  let (status, member) = review(port, agent, 86, "reject", Some("Mend its test before you end.")).await;

  assert_eq!(status, 200, "{member}");

  let words = owed_send(&scratch, 86).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("Mend its test before you end."), "{words}");
  assert!(
    words.contains(asked.run_on_ask.trim()) && !words.contains(asked.done_ask.trim()),
    "the rework works a stage that is not examined, so it is asked for the word that runs it on: {words}"
  );

  // The rework goes out as a send of the job; this ground stands no places, so it fails as it goes out.
  until_state(port, 86, "stopped").await;
}

// Once the verifier has sent the work back as often as the review's ceiling, its failed report goes to the orderer
// as an examined one, with the ceiling reached, so the orderer may put it to the owner (docs/job-review.md,
// 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_loop_taken_its_most_stops_at_a_question_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let rejection = review.verifier_rejection.split('{').next().unwrap_or_default().trim();

  peers.lock().unwrap().items.insert(122, item(122, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vc", 82, 122, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-vc", false, false).await;

  commit_ahead(&base, home.path(), "worker-vc", "work/122");

  let looped = dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 8)).to_string();

  // The job-wide count bounds no loop.
  scratch
    .run(
      r#"UPDATE "jobs" SET "rejections" = 20, "review_nodes" = $1 WHERE "id" = 82"#,
      vec![looped.into()],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 82, "The guard still refuses a good command.", None, true)
    .await;

  let words = owed_send(&scratch, 82).await[1].as_str().unwrap_or_default().to_owned();

  assert!(
    words.contains(rejection) && words.contains("The guard still refuses a good command."),
    "{words}"
  );
  assert_eq!(
    nodes(&scratch, 82).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("failed", 1, 9))
  );

  said_done(&ground, 82, &[]).await;
  agency_jobs::job_review::reported(&ground, 82, "The guard is mended.", None, true)
    .await
    .expect("the rework ran on to the verification");
  agency_jobs::job_review::reported(&ground, 82, "The guard still bites.", None, true).await;

  assert_eq!(stands(&scratch, 82).await, json!({ "stage": 3, "waits": null, "step": null }));

  let row =
    store::one(scratch.db(), r#"SELECT "state", "review_question" FROM "jobs" WHERE "id" = 82"#, vec![])
      .await
      .unwrap()
      .unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(row.try_get::<Option<i64>>("", "review_question").unwrap(), Some(1));
  assert_eq!(
    review_moves(&scratch, 82).await,
    [
      json!(["verifier-rejected", 3, "verifier"]),
      json!(["ran-on", 2, "agency"]),
      json!(["verifier-handed", 3, "verifier"]),
      json!(["escalated", 3, "agency"]),
    ]
  );

  let held = peers.lock().unwrap();
  let asked: Vec<_> = held
    .calls
    .iter()
    .filter(|call| call.method.as_str() == "POST" && call.path == "/questions")
    .collect();

  assert_eq!(asked.len(), 1);
  assert_eq!(asked[0].body["addressee"], "supervisor");

  let text = asked[0].body["text"].as_str().unwrap_or_default();

  assert!(text.contains("The guard still bites."), "{text}");
  assert!(held.instructed().is_empty(), "the question is the one telling: {:?}", held.instructed());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spent_loop_whose_question_cannot_be_put_is_told_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(123, item(123, "leased", json!({ "roomId": -5 })));
    held.failing.insert("/questions".to_owned());
  }

  running_at(&scratch, "worker-vq", 83, 123, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-vq", false, false).await;

  let looped = dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 9)).to_string();

  scratch
    .run(r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 83"#, vec![looped.into()])
    .await;

  agency_jobs::job_review::reported(&ground, 83, "The guard still bites.", None, true).await;

  let order = peers
    .lock()
    .unwrap()
    .instructed()
    .into_iter()
    .find(|body| body["kind"] == "job-review:123")
    .expect("the orderer was told")["said"]["order"]
    .as_str()
    .unwrap_or_default()
    .to_owned();

  assert!(order.ends_with("check promises"), "{order}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loop_s_count_holds_across_a_restart_and_a_resumed_job() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(124, item(124, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vr", 84, 124, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-vr", false, false).await;

  commit_ahead(&base, home.path(), "worker-vr", "work/124");

  for _ in 0..4 {
    failed_and_reworked(&ground, 84).await;
  }

  drop(ground);

  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(124, item(124, "leased", json!({ "roomId": -5 })));

  for loops in 5..=9 {
    failed_and_reworked(&ground, 84).await;
    assert_eq!(nodes(&scratch, 84).await["nodes"]["verification"]["loops"], json!(loops));
  }

  assert!(peers.lock().unwrap().questions.is_empty());

  agency_jobs::job_review::reported(&ground, 84, "The guard still bites.", None, true).await;

  assert_eq!(peers.lock().unwrap().questions.len(), 1);
  assert_eq!(stands(&scratch, 84).await, json!({ "stage": 3, "waits": null, "step": null }));

  scratch.run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" = 84"#, vec![]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (86, 124, 0, 'harness', 86, 'worker-vr', 'starting', $1, '# Mend the guard', 'worker-01', 84)"#,
      vec![now_ms().into()],
    )
    .await;

  agency_jobs::job_review::opened(&ground, 86)
    .await
    .expect("the review opens on the verification");

  assert_eq!(nodes(&scratch, 86).await, dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 9)));
}

const GROUNDS: &str = "The guard still refuses a good command.";

// A job of the fixed plan at `stage`, its implementation seated on `coder-line` and its verification on
// `verifier-line`, on a checkout holding one commit.
async fn verified_job(
  scratch: &Scratch,
  home: &std::path::Path,
  job: i64,
  stage: i64,
) -> (Arc<Ground>, crate::support::peers::Peers) {
  let (ground, peers) = two_coders(scratch, home).await;
  let worker = format!("worker-{job}");

  scratch
    .run(
      r#"UPDATE "roles" SET "provider_order" = (SELECT "provider_order" FROM "roles" WHERE "name" = 'worker'),
           "line" = (SELECT "line" FROM "roles" WHERE "name" = 'worker') WHERE "name" = 'verifier'"#,
      vec![],
    )
    .await;
  agents_of(&ground, "verifier", &["verifier-line"]).await;
  peers
    .lock()
    .unwrap()
    .items
    .insert(job + 100, item(job + 100, "leased", json!({ "roomId": -5 })));
  running_at(scratch, &worker, job, job + 100, &fixed_plan(), stage).await;
  checkout_of(scratch, home, &worker, true, false).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "implementation": { "agent": "coder-line", "model": null, "role": "coder" },
      "verification": { "agent": "verifier-line", "model": null, "role": "verifier" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" = $2, "review_finding" = 'The finding is the guard.',
           "prompt" = '# The job prompt line', "role" = 'coder' WHERE "id" = $1"#,
      vec![job.into(), seats.to_string().into()],
    )
    .await;

  (ground, peers)
}

// The implementation's session stays on its stage while the verification runs in one of its own, and work the
// verification sends back goes on in it (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn work_a_failed_verification_sends_back_goes_on_in_the_implementation_s_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = verified_job(&scratch, home.path(), 5911, 2).await;
  let sessions = StandIn::answering(&[("Implemented.", "impl-1"), (GROUNDS, "verify-1")]);

  said_done(&ground, 5911, &[]).await;

  let carried = carried_send(&ground, &sessions, 5911);

  crate::server::control::job_branches::sent(&sessions, 3).await;

  let sends = sessions.sends();

  assert_eq!((sends[1].1.as_deref(), sends[2].1.as_deref()), (None, Some("impl-1")), "{sends:?}");

  let taken = taken(&scratch, 5911).await;

  assert_eq!(
    (&taken["2"]["session"]["session"], &taken["3"]["session"]["session"]),
    (&json!("impl-1"), &json!("verify-1")),
    "{taken}"
  );
  carried.abort();
}

// Where another job keeps the coder that implemented it, the work goes to a free one in a new session, opened on
// the job's words, its plan, the grounds and the commits so far.
#[tokio::test(flavor = "multi_thread")]
async fn work_sent_back_from_a_busy_coder_opens_a_new_session_given_all_it_needs() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = verified_job(&scratch, home.path(), 5912, 3).await;
  let ran = json!({
    "2": {
      "role": "coder", "agent": "coder-line", "provider": "deepseek", "model": "deepseek-flash", "begun": true,
      "session": { "provider": "deepseek", "model": "deepseek-flash", "session": "impl-1" },
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_taken" = $1, "item_agent" = 'verifier-line' WHERE "id" = 5912"#,
      vec![ran.to_string().into()],
    )
    .await;
  at_other_work(&scratch, 5892, "coder-line").await;

  let handed = agency_jobs::job_review::reported(&ground, 5912, GROUNDS, None, true)
    .await
    .expect("the failed work went back");

  assert_eq!(
    (handed.fresh, handed.session.as_ref().map(|session| session.session.as_str())),
    (false, Some("impl-1"))
  );

  let sessions = StandIn::holding();
  let send = agency_jobs::job_review::ReviewSend {
    words: handed.words,
    resume: handed.session,
    fresh: handed.fresh,
  };
  let carried = tokio::spawn(work::carry_review_send(ground, Some(sessions.clone()), 5912, send));

  crate::server::control::job_branches::sent(&sessions, 1).await;

  let (_, resumed, prompt) = sessions.sends().remove(0);

  assert_eq!(resumed, None, "{prompt}");

  for told in [
    "# The job prompt line",
    "The finding is the guard.",
    GROUNDS,
    "## The commits so far",
    " work",
  ] {
    assert!(prompt.contains(told), "{told}: {prompt}");
  }

  carried.abort();
}

// Work sent back to a stage that kept no session is still given the job's words and plan after agency's restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_before_work_with_no_session_went_back_still_gives_it_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = verified_job(&scratch, home.path(), 5913, 2).await;

  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'Mend what failed.', "report" = 'Implemented.', "review_round" = 2
         WHERE "id" = 5913"#,
      vec![],
    )
    .await;

  let sessions = StandIn::holding();

  assert_eq!(work::resume_launches(&ground, Some(sessions.clone())).await, 1);
  crate::server::control::job_branches::sent(&sessions, 1).await;

  let (_, _, prompt) = sessions.sends().remove(0);

  for told in ["# The job prompt line", "The finding is the guard.", "Mend what failed."] {
    assert!(prompt.contains(told), "{told}: {prompt}");
  }
}

// An implementation opened without its session is told every commit outside main, however many; a verification is
// told none of them.
#[tokio::test(flavor = "multi_thread")]
async fn an_implementation_is_told_every_commit_so_far_and_a_verification_none() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = verified_job(&scratch, home.path(), 5914, 2).await;
  let checkout = crate::support::git::at(&home.path().join("worker-5914"));
  let subjects: Vec<String> = (1..=9).map(|number| format!("step number {number}")).collect();

  for subject in &subjects {
    crate::support::git::git(&["-C", &checkout, "commit", "-q", "--allow-empty", "-m", subject]);
  }

  for (stage, told) in [(2, true), (3, false)] {
    scratch
      .run(r#"UPDATE "jobs" SET "review_stage" = $1 WHERE "id" = 5914"#, vec![stage.into()])
      .await;

    let member = json!({ "id": 5914, "itemId": 6014, "review": { "stage": stage } });
    let carried = agency_jobs::job_review::carried(&ground, &member, "# The job prompt line", "Mend it.")
      .await
      .unwrap();

    for subject in &subjects {
      assert_eq!(carried.contains(subject.as_str()), told, "stage {stage}: {carried}");
    }
  }
}
