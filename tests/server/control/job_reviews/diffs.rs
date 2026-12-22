//! The change and the verdicts a verification is given.

use super::*;

// A change whose diffs together pass the line one request to the agent may hold, one of them past the console's
// bound too, is handed to the verification as a file for each repository: the instruction stays small, names every
// file with its size, and each file holds its diff from the first changed line to the last
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_change_past_the_line_s_bound_is_handed_to_the_verification_as_whole_files() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  running(&scratch, "worker-big", 80, 130, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 80"#, vec![]).await;

  for (name, lines) in [("worker-big", 7_500), ("other-one", 3_500), ("other-two", 1_800)] {
    changed_repository(&scratch, home.path(), name, 130, lines).await;
  }

  said_done(&ground, 80, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 80, "The change is made.", None, true)
    .await
    .expect("the implementation ran on to the verification");
  let folder = change_files(&ground, "worker-big", 130);
  let mut total = 0;

  for name in ["worker-big", "other-one", "other-two"] {
    let path = folder.join(format!("{name}.diff"));
    let diff = std::fs::read_to_string(&path).unwrap_or_else(|why| panic!("{}: {why}", path.display()));

    total += diff.len();
    assert!(
      handed.words.contains(&path.to_string_lossy().into_owned()),
      "{name}: {}",
      handed.words.len()
    );
    assert!(
      diff.contains(&format!("+first {name} ")),
      "{name}: the first changed line stands in its file"
    );
    assert!(
      diff.contains(&format!("+last {name} ")),
      "{name}: the last changed line stands in its file"
    );
    assert!(
      handed.words.contains(&format!("{} lines, {} bytes", diff.lines().count(), diff.len())),
      "{name}: its size is told: {}",
      handed.words
    );
  }

  assert!(total > herdr::LINE_CAP_BYTES, "the change is past the line's bound: {total}");
  assert!(
    std::fs::read_to_string(folder.join("worker-big.diff")).unwrap().chars().count()
      > policy::workers::WORKERS.workspace_patch_most,
    "one diff is past the console's bound too"
  );

  let said = serde_json::to_string(&handed.words).unwrap();

  assert!(
    said.len() < herdr::LINE_CAP_BYTES,
    "the instruction stays within the line: {}",
    said.len()
  );
  assert!(!handed.words.contains("+first worker-big"), "no diff stands in the instruction");

  let sent = owed_send(&scratch, 80).await[1].as_str().unwrap_or_default().to_owned();

  assert!(serde_json::to_string(&sent).unwrap().len() < herdr::LINE_CAP_BYTES, "{}", sent.len());
}

// A verification taken up again writes the change of each repository into the new job's checkout, clearing what a
// job before it left there.
#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_verification_writes_the_change_files_and_clears_what_a_job_before_left() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 74, 75, 131, 3).await;
  changed_repository(&scratch, home.path(), "worker-r", 131, 6_000).await;

  changed_repository(&scratch, home.path(), "other-r", 131, 3_000).await;
  let folder = change_files(&ground, "worker-r", 131);

  std::fs::create_dir_all(&folder).unwrap();
  std::fs::write(folder.join("gone.diff"), "left by a job before\n").unwrap();

  let opening = agency_jobs::job_review::opened(&ground, 75)
    .await
    .expect("the review opens on the verification");

  assert!(opening.contains("worker-r.diff") && opening.contains("other-r.diff"), "{opening}");
  assert!(folder.join("worker-r.diff").exists() && folder.join("other-r.diff").exists());
  assert!(!folder.join("gone.diff").exists(), "what a job before left is cleared");
}

// A repository whose branch shares no commit with its main cannot be read as a change: the stage does not open on
// less of it, and the error names the repository.
#[tokio::test]
async fn a_branch_no_commit_joins_to_its_main_opens_no_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 76, 77, 132, 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-r", false, false).await;

  crate::support::git::git(&["-C", &base, "checkout", "-q", "--orphan", "work/132"]);
  crate::support::git::git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "lost"]);

  let why = agency_jobs::job_review::opened(&ground, 77).await.expect_err("the stage does not open");

  assert!(why.contains("worker-r") && why.contains("item 132"), "{why}");
}

// A first verification, with no verdict in the stage's record, is given the whole diff as it always was, and is told
// no verdict (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_first_verification_is_given_the_whole_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, _judged) = judged_work(&scratch, home.path(), 90, 91, 140).await;

  commit_file(&base, "later.txt", "more\n");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains("+++ b/work.txt") && opening.contains("+++ b/later.txt"), "{opening}");
  assert!(!opening.contains(&last_verdict_heading()), "{opening}");
}

// A re-verification is given the stage's last verdict and only what changed after it; the whole diff stands as a file
// and not in the instruction.
#[tokio::test(flavor = "multi_thread")]
async fn a_re_verification_is_given_the_last_verdict_and_the_change_after_it_not_the_whole_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, judged) = judged_work(&scratch, home.path(), 90, 91, 141).await;

  verdict_on(&peers, 141, 90, 3, &judged, "Step 2 does not hold: the guard test is missing.");
  commit_file(&base, "later.txt", "more\n");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains(&last_verdict_heading()), "{opening}");
  assert!(opening.contains("Step 2 does not hold: the guard test is missing."), "{opening}");
  assert!(opening.contains(&format!("judged at {judged}")), "the judged commit is told: {opening}");
  assert!(opening.contains("+++ b/later.txt"), "the change after the verdict is given: {opening}");
  assert!(
    !opening.contains("+++ b/work.txt"),
    "the whole diff is not in the instruction: {opening}"
  );

  let whole =
    std::fs::read_to_string(change_files(&ground, "worker-r", 141).join("worker-r.diff")).unwrap();

  assert!(whole.contains("+++ b/work.txt") && whole.contains("+++ b/later.txt"), "{whole}");
  assert!(opening.contains("worker-r.diff"), "the whole diff is named as a file: {opening}");
}

// A verdict whose judged commit git cannot read leaves nothing to be told since, so the stage is given the whole
// change as a first verification is.
#[tokio::test(flavor = "multi_thread")]
async fn a_verdict_on_a_commit_git_cannot_read_gives_the_whole_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  judged_work(&scratch, home.path(), 90, 91, 142).await;
  verdict_on(&peers, 142, 90, 3, &"0".repeat(40), "The guard test is missing.");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains("+++ b/work.txt"), "{opening}");
  assert!(!opening.contains(&last_verdict_heading()), "{opening}");
}

// The verdict is looked for along every job the resumed job took up: a job resumed twice is given the verdict the
// first job's verifier wrote.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_resumed_twice_is_given_the_verdict_the_first_job_s_verifier_wrote() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, judged) = judged_work(&scratch, home.path(), 90, 91, 143).await;

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'stopped', "review_stages" = (SELECT "review_stages" FROM "jobs" WHERE "id" = 90),
           "review_stage" = 3 WHERE "id" = 91"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (92, 143, 0, 'harness', 92, 'worker-r', 'starting', $1, '# Mend the guard', 'worker-01', 91)"#,
      vec![now_ms().into()],
    )
    .await;
  verdict_on(&peers, 143, 90, 3, &judged, "The first job's verdict.");
  commit_file(&base, "later.txt", "more\n");

  let opening = agency_jobs::job_review::opened(&ground, 92).await.expect("the review opens");

  assert!(opening.contains("The first job's verdict."), "{opening}");
  assert!(opening.contains("+++ b/later.txt") && !opening.contains("+++ b/work.txt"), "{opening}");
}

// A verdict is the stage's own: one written under another stage number is not read, so each verification stage of a
// plan is told its own.
#[tokio::test(flavor = "multi_thread")]
async fn each_verification_stage_is_given_the_verdict_of_its_own_stage_number() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, judged) = judged_work(&scratch, home.path(), 90, 91, 144).await;

  commit_file(&base, "later.txt", "more\n");

  let other = crate::support::git::git(&["-C", &base, "rev-parse", "HEAD"]);

  verdict_on(&peers, 144, 90, 3, &judged, "The verdict of the third stage.");
  verdict_on(&peers, 144, 90, 5, &other, "The verdict of the fifth stage.");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains("The verdict of the third stage."), "{opening}");
  assert!(!opening.contains("The verdict of the fifth stage."), "{opening}");
  assert!(opening.contains(&format!("judged at {judged}")), "{opening}");
}

// A change since the verdict past the line's bound is given as a file of its own and not in the instruction.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_since_the_verdict_past_the_bound_is_given_as_a_file() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, judged) = judged_work(&scratch, home.path(), 90, 91, 145).await;
  let pad = "y".repeat(90);
  let big: String = (0..2_000).map(|at| format!("line {at:05} {pad}\n")).collect();

  verdict_on(&peers, 145, 90, 3, &judged, "The guard test is missing.");
  commit_file(&base, "big.txt", &big);

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");
  let file = change_files(&ground, "worker-r", 145).join("since").join("worker-r.diff");
  let diff = std::fs::read_to_string(&file).unwrap_or_else(|why| panic!("{}: {why}", file.display()));

  assert!(
    diff.contains("+line 00000 ") && diff.contains("+line 01999 "),
    "the file holds the whole change since"
  );
  assert!(!diff.contains("+++ b/work.txt"), "the file holds nothing from before the verdict");
  assert!(opening.contains(&file.to_string_lossy().into_owned()), "{opening}");
  assert!(!opening.contains("+line 00000 "), "no diff stands in the instruction");
}

// Where the work has not changed since the verdict, the stage is told so.
#[tokio::test(flavor = "multi_thread")]
async fn a_re_verification_of_work_that_has_not_changed_is_told_so() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (_base, judged) = judged_work(&scratch, home.path(), 90, 91, 146).await;

  verdict_on(&peers, 146, 90, 3, &judged, "The guard test is missing.");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains("The work has not changed since the verdict."), "{opening}");
  assert!(!opening.contains("+++ b/work.txt"), "{opening}");
}

// What the supervisor said after the verdict is marked as such; what came before it is told as it was.
#[tokio::test(flavor = "multi_thread")]
async fn the_supervisor_s_words_after_the_verdict_are_marked() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let (base, judged) = judged_work(&scratch, home.path(), 90, 91, 147).await;

  push_review(&peers, 147, 90, "rejection", 2, "supervisor", json!({}), "Keep the old field readable.");
  verdict_on(&peers, 147, 90, 3, &judged, "The guard test is missing.");
  push_review(&peers, 147, 90, "correction", 2, "supervisor", json!({}), "Also cover the empty guard.");
  commit_file(&base, "later.txt", "more\n");

  let opening = agency_jobs::job_review::opened(&ground, 91).await.expect("the review opens");

  assert!(opening.contains("Keep the old field readable."), "{opening}");
  assert!(opening.contains("2. (after the last verdict) Also cover the empty guard."), "{opening}");
  assert!(!opening.contains("(after the last verdict) Keep the old field readable."), "{opening}");
}
