//! The close and what rides the final report.

use super::*;

// The close's send reads a job's checkouts by the job's own name, never by the seat holding it (docs/job-review.md,
// 「The close's send」). On the live system a seat carries several jobs at once and the checkouts lent to one stand
// under `job:<id>`, so reading them by the seat's holder would let one job's last pass permit another job's checkout
// and miss its own loans. The rows stand as they were read live: the own checkout under the seat, running;
// the loan under `job:<id>`, held; another job of the same seat on its own item, running.
#[tokio::test(flavor = "multi_thread")]
async fn the_close_reads_a_seat_s_two_jobs_apart_and_each_job_s_loans_as_its_own() {
  let scratch = Scratch::new().await;
  let now = now_ms();

  for (worker, path) in [
    ("agency-a", "/checkouts/agency-a"),
    ("job-a", "/checkouts/job-a"),
    ("mail-b", "/checkouts/mail-b"),
  ] {
    repository(scratch.db(), worker, path, &[]).await;
  }

  let assign = |id: i64, item: i64, holder: &str, worker: &str, state: &str| {
    vec![id.into(), item.into(), holder.into(), worker.into(), state.into(), now.into()]
  };

  for row in [
    assign(3003, 4531, "example-01", "agency-a", "running"), // job 908544's own checkout
    assign(3004, 4531, "job:908544", "job-a", "held"),       // job 908544's one lent checkout
    assign(3007, 4537, "example-01", "mail-b", "running"),   // job 908546's own checkout
  ] {
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
             "changed_at")
           VALUES ($1, $2, $3, $4, $5, $6, $6)"#,
        row,
      )
      .await;
  }

  // Job 908544's own two repositories — its own checkout and the one lent to it — and nothing of the other job the
  // same seat holds.
  let first = agency_jobs::job_review::checkout_names(scratch.db(), 908544, 3003).await;

  assert!(first.contains(&"agency-a".to_owned()), "its own checkout is read: {first:?}");
  assert!(first.contains(&"job-a".to_owned()), "its own loan is read: {first:?}");
  assert!(
    !first.contains(&"mail-b".to_owned()),
    "the seat's other job is no part of it: {first:?}"
  );

  // The other job reads only its own checkout: neither the first job's seat checkout nor its loan is its holder.
  let second = agency_jobs::job_review::checkout_names(scratch.db(), 908546, 3007).await;

  assert_eq!(second, vec!["mail-b".to_owned()], "{second:?}");
}

// A job's close reads the merge permission by the name of the repository, never by the name of the support
// checkout the job stands in: the checkout `<repository>-w2` is held under `<repository>` unless its testbed
// declaration gives another name.
#[tokio::test(flavor = "multi_thread")]
async fn a_support_checkout_without_a_declaration_is_held_under_its_repository_s_name() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let base = home.path().join("tool-repo");
  let support = home.path().join("tool-repo-w2");

  std::fs::create_dir_all(&base).unwrap();
  std::fs::create_dir_all(&support).unwrap();
  repository(scratch.db(), "tool-repo", base.to_str().unwrap(), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "support_checkouts" ("repository", "slot", "made_at") VALUES ('tool-repo', 2, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (3101, 4600, 'example-01', 'tool-repo-w2', 'running', $1, $1)"#,
      vec![now_ms().into()],
    )
    .await;

  let held = agency_jobs::job_review::held_checkouts(scratch.db(), 908600, 3101).await;

  assert_eq!(held, vec![("tool-repo".to_owned(), support.clone())], "{held:?}");

  std::fs::write(support.join("testbed.toml"), "name = \"declared-name\"\n").unwrap();

  let held = agency_jobs::job_review::held_checkouts(scratch.db(), 908600, 3101).await;

  assert_eq!(held, vec![("declared-name".to_owned(), support)], "{held:?}");
}

// The close's send says that its close merged naming no check: the checks owed once the change is live were named as
// the work ended, so a check the close names is refused rather than handed to the orderer a second time
// (docs/job-review.md, 「The worker's word that the work is done」).
#[tokio::test]
async fn the_close_s_send_says_it_merged_and_names_no_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running(&scratch, "worker-49", 49, 89, &[]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_step" = 'close' WHERE "id" = 49"#, vec![])
    .await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    49,
    None,
    vec!["Read the live column.".to_owned()],
    Vec::new(),
    Vec::new(),
    None,
    None,
    None,
  )
  .await
  .expect_err("a check named in the close's send is refused");

  assert_eq!(refused.code.as_deref(), Some("close-names-no-check"), "{}", refused.error);
  said_done(&ground, 49, &[]).await;
}

// The verifier's pass is the stage's ruling: the close is owed, not a rework (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_passes_the_change_and_the_close_is_owed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(120, item(120, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vp", 80, 120, &fixed_plan(), 3).await;
  let base = checkout_of(&scratch, home.path(), "worker-vp", false, false).await;
  commit_ahead(&base, home.path(), "worker-vp", "work/120");
  said_done(&ground, 80, &[]).await;

  agency_jobs::job_review::reported(&ground, 80, "The change passes every check.", None, true).await;

  assert_eq!(
    stands(&scratch, 80).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "the verifier passed, so the close is owed and no rework went back"
  );

  let entries = peers.lock().unwrap().reviews[&120].clone();

  assert_eq!(entries.last().unwrap()["kind"], "report", "{entries:?}");
}

// A commit a word named that the checkout has left is still owed: the checkout is fast-forwarded to it where its
// head stands behind it, and it is permitted by name where main has moved past (docs/job-review.md, 「The close's
// send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_the_checkout_left_is_still_owed_to_the_close() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  for (job, item_id, worker, main_moved) in [(81, 121, "worker-lb", false), (82, 122, "worker-ld", true)] {
    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5, "closeRecord": [] })));
    running_at(&scratch, worker, job, item_id, &fixed_plan(), 3).await;
    seated(&scratch, job).await;

    let base = checkout_of(&scratch, home.path(), worker, false, false).await;
    let checkout = at(std::path::Path::new(&base));

    commit_ahead(&base, home.path(), worker, &format!("work/{item_id}"));

    let commit = git(&["-C", &checkout, "rev-parse", "HEAD"]);

    said_done(&ground, job, &[]).await;
    git(&["-C", &checkout, "checkout", "-q", "--detach", "main"]);

    if main_moved {
      git(&["-C", &checkout, "commit", "-q", "--allow-empty", "-m", "another merge"]);
      git(&["-C", &checkout, "push", "-q", "origin", "HEAD:main"]);
    }

    let left_at = git(&["-C", &checkout, "rev-parse", "HEAD"]);

    said_done(&ground, job, &[]).await;
    agency_jobs::job_review::reported(&ground, job, "The change passes every check.", None, true).await;

    assert_eq!(stands(&scratch, job).await, json!({ "stage": null, "waits": "close", "step": null }));

    let head = git(&["-C", &checkout, "rev-parse", "HEAD"]);

    assert_eq!(head, if main_moved { left_at } else { commit.clone() });
    sends_held(&scratch, job, worker).await;
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    assert_eq!(peers.lock().unwrap().items[&item_id]["closeRecord"][0]["commit"], json!(commit));
  }
}

// A commit rewritten in place takes the kept one's place, and once the close is handed it, the rebase the close
// merges it by owes nothing again; the job's end lets the kept heads go (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_rewritten_by_its_job_or_its_close_is_not_owed_under_its_old_name() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(128, item(128, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-rw", 88, 128, &fixed_plan(), 3).await;
  seated(&scratch, 88).await;

  let base = checkout_of(&scratch, home.path(), "worker-rw", false, false).await;
  let checkout = at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-rw", "work/128");
  sends_held(&scratch, 88, "worker-rw").await;
  said_done(&ground, 88, &[]).await;
  git(&["-C", &checkout, "commit", "-q", "--amend", "-m", "cut the guard again"]);

  let amended = git(&["-C", &checkout, "rev-parse", "HEAD"]);

  said_done(&ground, 88, &[]).await;
  agency_jobs::job_review::reported(&ground, 88, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(peers.lock().unwrap().items[&128]["closeRecord"][0]["commit"], json!(amended));

  // The close rebases onto a main another merge moved, and pushes.
  let other = at(&home.path().join("other"));

  git(&["clone", "-q", &at(&home.path().join("worker-rw.git")), &other]);
  git(&["-C", &other, "commit", "-q", "--allow-empty", "-m", "another merge"]);
  git(&["-C", &other, "push", "-q", "origin", "HEAD:main"]);
  git(&["-C", &checkout, "fetch", "-q", "origin"]);
  git(&["-C", &checkout, "rebase", "-q", "origin/main"]);
  git(&["-C", &checkout, "push", "-q", "origin", "HEAD:main"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 88"#, vec![]).await;
  said_done(&ground, 88, &[]).await;
  agency_jobs::job_review::reported(&ground, 88, "The close merged its commit.", None, true).await;

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/88/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(read(port, 88).await["state"], "ended");
  assert_eq!(owed_send(&scratch, 88).await[0], Value::Null, "no close send is owed again");
  assert_eq!(settings::get(scratch.db(), "job_heads:88").await.unwrap(), None);
}

// What the close merged is told by its content where main holds it under another name: a commit kept before the
// last rebase is owed to nobody, whether a nearby line or later the same line moved on (docs/job-review.md, 「The
// close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_commit_whose_content_main_holds_is_not_owed() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  for (job, item_id, worker, same_line_again) in
    [(96, 142, "worker-nl", false), (97, 143, "worker-sl", true)]
  {
    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5, "closeRecord": [] })));
    running_at(&scratch, worker, job, item_id, &fixed_plan(), 3).await;
    seated(&scratch, job).await;

    let base = checkout_of(&scratch, home.path(), worker, false, false).await;
    let checkout = at(std::path::Path::new(&base));
    let guard = home.path().join(worker).join("guard.txt");

    std::fs::write(&guard, "a\nb\nc\nd\ne\n").unwrap();
    git(&["-C", &checkout, "add", "guard.txt"]);
    git(&["-C", &checkout, "commit", "-q", "-m", "add the guard"]);
    git(&["-C", &checkout, "push", "-q", "origin", "HEAD:main"]);
    git(&["-C", &checkout, "checkout", "-q", "-b", &format!("work/{item_id}")]);
    std::fs::write(&guard, "a\ncut\nc\nd\ne\n").unwrap();
    git(&["-C", &checkout, "commit", "-q", "-am", "cut the guard"]);
    sends_held(&scratch, job, worker).await;
    said_done(&ground, job, &[]).await;
    agency_jobs::job_review::reported(&ground, job, "The change passes every check.", None, true).await;
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;

    let other = at(&home.path().join(format!("{worker}-other")));

    git(&["clone", "-q", &at(&home.path().join(format!("{worker}.git"))), &other]);

    let move_main = |from: &str, to: &str| {
      git(&["-C", &other, "pull", "-q", "--rebase"]);

      let file = std::path::Path::new(&other).join("guard.txt");
      let text = std::fs::read_to_string(&file).unwrap().replace(from, to);

      std::fs::write(&file, text).unwrap();
      git(&["-C", &other, "commit", "-q", "--allow-empty", "-am", "another merge"]);
      git(&["-C", &other, "push", "-q", "origin", "HEAD:main"]);
    };
    let rebased = || {
      git(&["-C", &checkout, "fetch", "-q", "origin"]);
      git(&["-C", &checkout, "rebase", "-q", "origin/main"]);
    };

    move_main("a", "a");
    scratch
      .run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = $1"#, vec![job.into()])
      .await;
    rebased();

    let kept = git(&["-C", &checkout, "rev-parse", "HEAD"]);

    said_done(&ground, job, &[]).await;

    // Two lines below the cut: inside its patch's context, yet no conflict for the rebase.
    move_main("d\n", if same_line_again { "d\n" } else { "moved\n" });
    rebased();
    git(&["-C", &checkout, "push", "-q", "origin", "HEAD:main"]);

    if same_line_again {
      move_main("cut", "again");
    }

    said_done(&ground, job, &[]).await;

    if same_line_again {
      // A job already held up keeps the old name, which the reading of what is owed passes over too.
      let stuck = json!(std::collections::BTreeMap::from([(worker, &kept)])).to_string();

      settings::set(scratch.db(), &format!("job_heads:{job}"), &stuck).await.unwrap();
    }

    agency_jobs::job_review::reported(&ground, job, "The close merged its commit.", None, true).await;

    let (status, member) =
      call(port, reqwest::Method::POST, &format!("/jobs/{job}/owner-pass"), None).await;

    assert_eq!(status, 200, "{member}");
    assert_eq!(read(port, job).await["state"], "ended", "{worker}");
    assert_eq!(owed_send(&scratch, job).await[0], Value::Null, "{worker}: no close send is owed again");
  }
}

// A kept head main holds only a part of is still owed whole, though the checkout has left it.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_commit_main_holds_only_a_part_of_is_still_owed() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(144, item(144, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-pt", 98, 144, &fixed_plan(), 3).await;
  seated(&scratch, 98).await;

  let base = checkout_of(&scratch, home.path(), "worker-pt", false, false).await;
  let checkout = at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-pt", "work/144");

  let first = git(&["-C", &checkout, "rev-parse", "HEAD"]);

  commit_file(&base, "more.txt", "more\n");

  let both = git(&["-C", &checkout, "rev-parse", "HEAD"]);

  sends_held(&scratch, 98, "worker-pt").await;
  said_done(&ground, 98, &[]).await;
  git(&["-C", &checkout, "checkout", "-q", "--detach", "main"]);
  git(&["-C", &checkout, "commit", "-q", "--allow-empty", "-m", "another merge"]);
  git(&["-C", &checkout, "cherry-pick", &first]);
  git(&["-C", &checkout, "push", "-q", "origin", "HEAD:main"]);
  said_done(&ground, 98, &[]).await;
  agency_jobs::job_review::reported(&ground, 98, "The change passes every check.", None, true).await;

  assert_eq!(stands(&scratch, 98).await, json!({ "stage": null, "waits": "close", "step": null }));

  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(peers.lock().unwrap().items[&144]["closeRecord"][0]["commit"], json!(both));
}

// A close whose commit still reads outside main, with no work since it was handed, is not handed again: the
// supervisor is asked once. Taking the work ends the job; going on hands the work its send and then the close once
// more (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_close_is_not_handed_twice_without_work_between() {
  use crate::support::git::{at, git};

  for (job, item_id, worker, choice) in [
    (99, 145, "worker-tk", &JOB_REVIEW.take_it),
    (100, 146, "worker-go", &JOB_REVIEW.blocked_go_on),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
    let port = front(ground.clone()).await;
    let pass = format!("/jobs/{job}/owner-pass");

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5, "closeRecord": [] })));
    running_at(&scratch, worker, job, item_id, &fixed_plan(), 3).await;
    seated(&scratch, job).await;

    let base = checkout_of(&scratch, home.path(), worker, false, false).await;

    commit_ahead(&base, home.path(), worker, &format!("work/{item_id}"));

    let commit = git(&["-C", &at(std::path::Path::new(&base)), "rev-parse", "HEAD"]);
    let running = r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = $1"#;

    sends_held(&scratch, job, worker).await;
    said_done(&ground, job, &[]).await;
    agency_jobs::job_review::reported(&ground, job, "The change passes every check.", None, true).await;
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    assert_eq!(owed_send(&scratch, job).await[0], json!("close"));

    scratch.run(running, vec![job.into()]).await;
    said_done(&ground, job, &[]).await;
    agency_jobs::job_review::reported(&ground, job, "The close merged nothing.", None, true).await;

    let told = told_checks(&peers);
    let (status, member) = call(port, reqwest::Method::POST, &pass, None).await;

    assert_eq!(status, 200, "{member}");
    assert_eq!(member["review"]["question"], 1, "{member}");
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    one_blocked_question(&scratch, &peers, job, item_id, &[&commit, "The close merged nothing."]).await;
    assert_eq!(told_checks(&peers), told, "the orderer is told of nothing more");

    let reply = json!({ "questionId": 1, "choice": choice });
    let answered =
      agency_jobs::job_review::answered_blocked(ground.clone(), None::<Arc<StandIn>>, &reply).await;

    if choice == &JOB_REVIEW.take_it {
      assert!(!answered, "taking the work sends nothing on");
      agency_jobs::job_review::ruled(scratch.db(), &vars, &reply).await;

      let (status, member) = call(port, reqwest::Method::POST, &pass, None).await;

      assert_eq!(status, 200, "{member}");
      assert_eq!(read(port, job).await["state"], "ended");
      assert_eq!(owed_send(&scratch, job).await[0], Value::Null, "no close send is owed again");
      assert_eq!(settings::get(scratch.db(), &format!("job_close:{job}")).await.unwrap(), None);
    } else {
      assert!(answered, "the answer goes on to the job");
      assert_eq!(owed_send(&scratch, job).await[0], json!("work"));

      scratch.run(running, vec![job.into()]).await;
      said_done(&ground, job, &[]).await;
      agency_jobs::job_review::reported(&ground, job, "The answer is worked in.", None, true).await;

      let (status, member) = call(port, reqwest::Method::POST, &pass, None).await;

      assert_eq!(status, 200, "{member}");
      assert_eq!(
        owed_send(&scratch, job).await[0],
        json!("close"),
        "the work between opens the close again"
      );
    }

    let held = peers.lock().unwrap();
    let asked = held
      .calls
      .iter()
      .filter(|call| call.method.as_str() == "POST" && call.path == "/questions")
      .count();

    assert_eq!(asked, 1, "no further question is put");
  }
}

// A verifier's pass over a checkout holding nothing its main does not leaves nothing to merge, so no close send can
// bring a report: the verifier's own is the final report, told to the orderer as the close's would be, and the job
// ends with the orderer's pass, giving its seat back (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_s_report_is_the_final_one_where_there_is_nothing_to_merge() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(123, item(123, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-nm", 83, 123, &fixed_plan(), 3).await;
  seated(&scratch, 83).await;
  checkout_of(&scratch, home.path(), "worker-nm", false, false).await;
  said_done(&ground, 83, &[]).await;

  agency_jobs::job_review::reported(&ground, 83, "The change passes every check.", None, true).await;

  let member = read(port, 83).await;

  assert_eq!(member["state"], "reviewing", "the final report waits for its examination: {member}");
  assert_eq!(member["review"]["waits"], Value::Null, "no close is owed: {member}");
  assert_eq!(member["review"]["check"], "promises", "{member}");
  assert_eq!(seat_state(&scratch, 83).await, 1, "the job holds its seat until the orderer passed");

  let order = last_order(&peers).expect("the orderer was told the final report");

  assert_eq!(order, "Job#123 review: job 83, stage final, round 1, check promises");
  assert_eq!(
    last_report(&peers, 123).as_deref(),
    Some("The change passes every check."),
    "the report stands in the record, and no check was named"
  );

  // Nothing is left for the close's pass to wait on, so the pass that reads the waiting reviews ends nothing.
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(read(port, 83).await["state"], "reviewing");

  let (status, ended) = call(port, reqwest::Method::POST, "/jobs/83/owner-pass", None).await;

  assert_eq!(status, 200, "{ended}");

  let member = read(port, 83).await;

  assert_eq!(member["state"], "ended", "{member}");
  assert_eq!(member["report"], "The change passes every check.", "the end keeps the report: {member}");
  assert_eq!(seat_state(&scratch, 83).await, 0, "the seat is given back with the end");
  assert_eq!(
    call(port, reqwest::Method::GET, "/assignments/83", None).await.1["state"],
    "released",
    "the assignment is released with the end"
  );
}

// Where nothing is left to merge, the checks the implementation named ride the verifier's final report to the
// orderer, under their heading, as they ride the close's report (docs/job-review.md, 「The worker's word that the work
// is done」).
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_a_running_stage_named_ride_the_final_report_where_nothing_is_left_to_merge() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Read the new column on the live console.";

  peers.lock().unwrap().items.insert(141, item(141, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pb", 95, 141, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-pb", false, false).await;

  said_done(&ground, 95, &[check]).await;
  agency_jobs::job_review::reported(&ground, 95, "Nothing in the repository needed to change.", None, true)
    .await;
  said_done(&ground, 95, &[]).await;
  agency_jobs::job_review::reported(&ground, 95, "The result passes.", None, true).await;

  let order = last_order(&peers).expect("the orderer was told the final report");

  assert_eq!(
    order,
    format!(
      "Job#141 review: job 95, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 141).as_deref(),
    Some(format!("The result passes.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the final report in the record"
  );
}

// A permit of `job` with its calls, each `(cost_at, cost in millionths)`; one not granted spends nothing.
async fn permit(scratch: &Scratch, id: i64, job: i64, granted: bool, calls: &[(Option<i64>, Option<i64>)]) {
  scratch
    .run(
      r#"INSERT INTO "paid_call_permits" ("id", "run", "job", "item", "account", "key_file", "model", "purpose",
           "calls", "usd_micros", "asked_at", "granted_at")
         VALUES ($1, 'run', $2, 143, 1, 'paid-api-key', 'paid-model', 'a test', 5, $3, 1, $4)"#,
      vec![id.into(), job.into(), (id == 1).then_some(500_000_i64).into(), granted.then_some(2_i64).into()],
    )
    .await;

  for (cost_at, cost) in calls {
    scratch
      .run(
        r#"INSERT INTO "paid_calls" ("permit", "sent_at", "status", "cost_at", "cost_micros")
           VALUES ($1, 2, 200, $2, $3)"#,
        vec![id.into(), (*cost_at).into(), (*cost).into()],
      )
      .await;
  }
}

// The final report carries the granted permits of its job and of the job it was resumed from, once, above the
// checks owed, with the calls of no known cost said; a report that ran on carries none, and the section an earlier
// report held is not merged into the account (agency's docs/paid-calls.md, 「In the report」).
#[tokio::test(flavor = "multi_thread")]
async fn the_final_report_carries_the_paid_calls_once() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Read the new column on the live console.";

  peers.lock().unwrap().items.insert(143, item(143, "leased", json!({ "roomId": -5 })));
  peers.lock().unwrap().reviews.entry(143).or_default().push(json!({
    "id": 1, "kind": "report", "stage": 2, "ref": "job:90", "actorName": "worker", "labels": {},
    "body": "The work before the stop.\n\n## Time by stage\n\n- an earlier time\n\n## Paid calls\n\n- Permit 2: an earlier count",
  }));
  running_at(&scratch, "worker-pd", 97, 143, &fixed_plan(), 2).await;
  scratch.run(r#"UPDATE "jobs" SET "resumed_from" = 90 WHERE "id" = 97"#, vec![]).await;
  checkout_of(&scratch, home.path(), "worker-pd", false, false).await;
  permit(&scratch, 1, 97, true, &[(Some(3), Some(12_300)), (None, None)]).await;
  permit(&scratch, 2, 90, true, &[(Some(3), None)]).await;
  permit(&scratch, 3, 97, false, &[]).await;

  said_done(&ground, 97, &[check]).await;
  agency_jobs::job_review::reported(&ground, 97, "Nothing in the repository needed to change.", None, true)
    .await;

  let ran_on = last_report(&peers, 143).unwrap();
  assert!(
    !ran_on.contains("## Paid calls"),
    "a stage that runs on is not the final report: {ran_on}"
  );
  let kept: String = store::one(scratch.db(), r#"SELECT "report" FROM "jobs" WHERE "id" = 97"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "report")
    .unwrap();
  assert!(!kept.contains("## Paid calls"), "the earlier section is not carried on: {kept}");
  assert!(!kept.contains("## Time by stage"), "the earlier section is not carried on: {kept}");

  said_done(&ground, 97, &[]).await;
  agency_jobs::job_review::reported(&ground, 97, "The result passes.", None, true).await;

  assert_eq!(
    last_report(&peers, 143).unwrap(),
    format!(
      "The result passes.\n\n## Paid calls\n\n\
       - Permit 1: paid-model on `paid-api-key`, 2 of 5 calls, about $0.0123 of at most $0.5; the cost of 1 of \
       the calls is not known, so the sum leaves them out\n\
       - Permit 2: paid-model on `paid-api-key`, 1 of 5 calls, about $0.0000; the cost of 1 of the calls is not \
       known, so the sum leaves them out\n\n\
       ## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}"
    )
  );
}

// A close's report is written by the report's own path, and carries the paid calls as the verifier's does.
#[tokio::test(flavor = "multi_thread")]
async fn the_close_s_report_carries_the_paid_calls() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(144, item(144, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pe", 98, 144, &fixed_plan(), 3).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_step" = 'close' WHERE "id" = 98"#, vec![])
    .await;
  permit(&scratch, 1, 98, true, &[]).await;

  said_done(&ground, 98, &[]).await;
  agency_jobs::job_review::reported(&ground, 98, "The close merged its commit.", None, true).await;

  assert_eq!(
    last_report(&peers, 144).unwrap(),
    "The close merged its commit.\n\n## Paid calls\n\n\
     - Permit 1: paid-model on `paid-api-key`, 0 of 5 calls, about $0.0000 of at most $0.5"
  );
}

// The checks the verifier's own word names are kept with those named before and ride its final report in the record.
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_the_verifier_names_are_kept_on_the_final_record() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let earlier = "Read the new column on the live console.";
  let verified = "Open the job page at a phone's width.";

  peers.lock().unwrap().items.insert(142, item(142, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pc", 96, 142, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-pc", false, false).await;

  said_done(&ground, 96, &[earlier]).await;
  agency_jobs::job_review::reported(&ground, 96, "Nothing in the repository needed to change.", None, true)
    .await;
  said_done(&ground, 96, &[verified]).await;
  agency_jobs::job_review::reported(&ground, 96, "The result passes.", None, true).await;

  assert_eq!(kept_checks(&scratch, 96).await, json!({ "2": [earlier], "3": [verified] }));
  assert_eq!(
    last_report(&peers, 142).as_deref(),
    Some(format!("The result passes.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {earlier}\n- {verified}").as_str())
  );
}

// Under agency's own review, a final report that names checks owed once live is passed as one that names none is,
// the checks riding under it in the record (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn agency_s_own_review_ends_a_job_whose_final_report_names_checks_with_no_check_told() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let check = "Open the console's job page on the live system and read the new column.";

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(140, item(140, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pa", 94, 140, &fixed_plan(), 2).await;

  let base = checkout_of(&scratch, home.path(), "worker-pa", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-pa", "work/140");

  said_done(&ground, 94, &[check]).await;
  agency_jobs::job_review::reported(&ground, 94, "The guard is cut and its test passes.", None, true).await;
  said_done(&ground, 94, &[]).await;
  agency_jobs::job_review::reported(&ground, 94, "The change passes every check.", None, true).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'close', "state" = 'running' WHERE "id" = 94"#,
      vec![],
    )
    .await;
  crate::support::git::git(&["-C", &at, "push", "-q", "origin", "HEAD:main"]);
  said_done(&ground, 94, &[]).await;
  agency_jobs::job_review::reported(&ground, 94, "The close merged its commit.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_eq!(
    last_report(&peers, 140).as_deref(),
    Some(format!("The close merged its commit.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the close's report in the record"
  );
  assert_eq!(read(port, 94).await["state"], "ended", "agency passed the report that named a check");

  told_of_no_check(&peers);
}

// A close the merge refused leaves its send's word unsaid and the work goes back. The rework's pass comes after the
// verifier's, when no stage is kept, and hands the close again over the new commit rather than ending the job
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_that_passes_after_a_refused_close_is_handed_the_close_again() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "refused-close-chat-agent";

  peers
    .lock()
    .unwrap()
    .items
    .insert(126, item(126, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-rc", 86, 126, &fixed_plan(), 3).await;
  seated(&scratch, 86).await;

  let base = checkout_of(&scratch, home.path(), "worker-rc", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-rc", "work/126");
  sends_held(&scratch, 86, "worker-rc").await;
  said_done(&ground, 86, &[]).await;
  agency_jobs::job_review::reported(&ground, 86, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(owed_send(&scratch, 86).await[0], json!("close"));

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  agency_jobs::job_review::reported(&ground, 86, "The close was refused.", None, true).await;

  let (status, member) = review(port, agent, 86, "reject", Some("Rebase on main and commit again.")).await;

  assert_eq!(status, 200, "{member}");

  crate::support::git::git(&["-C", &at, "commit", "-q", "--allow-empty", "-m", "rebased"]);

  let head = crate::support::git::git(&["-C", &at, "rev-parse", "HEAD"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  said_done(&ground, 86, &[]).await;
  agency_jobs::job_review::reported(&ground, 86, "The commit stands on main again.", None, true).await;

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/86/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(owed_send(&scratch, 86).await[0], json!("close"), "the close is handed again");
  assert_ne!(read(port, 86).await["state"], "ended");

  let held = peers.lock().unwrap();
  let record = &held.items[&126]["closeRecord"];

  assert_eq!((&record[0]["phase"], &record[0]["commit"]), (&json!("open"), &json!(head)), "{record}");
  assert!(
    held.reviews[&126].iter().all(|one| one["kind"] != "accepted"),
    "{:?}",
    held.reviews[&126]
  );
}

// Another merge may move main past a close before its report is examined: the checkout does not hold that main, so
// it is fetched before anything counts as unmerged, and the close that merged is not handed again
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_passed_close_report_ends_the_job_even_where_main_moved_on() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(127, item(127, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-mm", 87, 127, &fixed_plan(), 3).await;
  seated(&scratch, 87).await;

  let base = checkout_of(&scratch, home.path(), "worker-mm", false, false).await;

  commit_ahead(&base, home.path(), "worker-mm", "work/127");
  sends_held(&scratch, 87, "worker-mm").await;
  said_done(&ground, 87, &[]).await;
  agency_jobs::job_review::reported(&ground, 87, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  // The close merges, and another merge lands on main from elsewhere.
  git(&["-C", &at(std::path::Path::new(&base)), "push", "-q", "origin", "HEAD:main"]);

  let other = at(&home.path().join("other"));

  git(&["clone", "-q", &at(&home.path().join("worker-mm.git")), &other]);
  git(&["-C", &other, "commit", "-q", "--allow-empty", "-m", "another merge"]);
  git(&["-C", &other, "push", "-q", "origin", "HEAD:main"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 87"#, vec![]).await;
  said_done(&ground, 87, &[]).await;
  agency_jobs::job_review::reported(&ground, 87, "The close merged its commit.", None, true).await;

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/87/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(read(port, 87).await["state"], "ended");
  assert_eq!(owed_send(&scratch, 87).await[0], Value::Null, "no close send is owed");

  let held = peers.lock().unwrap();
  let accepted = held.reviews[&127].iter().filter(|one| one["kind"] == "accepted").count();

  assert_eq!(accepted, 1, "{:?}", held.reviews[&127]);
  assert!(held.items[&127]["labels"]["change-merged"].is_string(), "{:?}", held.items[&127]);
}

// A stop that lands while the review writes the permission of its close ends the job and reads the item's record
// before the entry stands, so the review takes the entry back once it finds the job no longer under review
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_landing_as_the_close_is_permitted_has_the_permission_taken_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(124, item(124, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-sp", 84, 124, &fixed_plan(), 3).await;
  seated(&scratch, 84).await;
  checkout_of(&scratch, home.path(), "worker-sp", true, false).await;
  said_done(&ground, 84, &[]).await;
  agency_jobs::job_review::reported(&ground, 84, "The change passes every check.", None, true).await;

  let reached = Arc::new(tokio::sync::Notify::new());
  let release = Arc::new(tokio::sync::Notify::new());

  peers.lock().unwrap().pausing = Some((reached.clone(), release.clone()));

  let send = tokio::spawn({
    let ground = ground.clone();

    async move { agency_jobs::job_review::owed_sends(ground, None).await }
  });

  tokio::time::timeout(Duration::from_secs(30), reached.notified())
    .await
    .expect("the permission was written");
  assert_eq!(
    peers.lock().unwrap().items[&124]["closeRecord"][0]["phase"],
    "open",
    "the entry stands while the stop lands"
  );

  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 84"#, vec![]).await;
  release.notify_one();
  tokio::time::timeout(Duration::from_secs(30), send)
    .await
    .expect("the pass ended")
    .unwrap();

  assert_eq!(
    peers.lock().unwrap().items[&124]["closeRecord"],
    json!([]),
    "the permission no job can use is taken back"
  );
  assert_eq!(
    owed_send(&scratch, 84).await[0],
    Value::Null,
    "no close send went out for a job that is no longer reviewing"
  );
}

// A job raised again on an item whose record still holds a permission its earlier job left opens its review by
// taking the open and the testing entry back, so only its own review's close permits a commit; an entry waiting
// for its deployment stays, and a review already opened leaves the record alone (docs/job-review.md, 「The close's
// send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_review_opening_takes_back_the_permission_an_earlier_job_left() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let record = json!([
    { "repository": "web", "phase": "open", "commit": "0a8e69ab539a" },
    { "repository": "api", "phase": "testing", "commit": "1b9f7ac640be" },
    { "repository": "docs", "phase": "waiting-batch", "commit": "2c0a8bd751cf" },
  ]);

  peers
    .lock()
    .unwrap()
    .items
    .insert(125, item(125, "leased", json!({ "roomId": -5, "closeRecord": record })));
  running_at(&scratch, "worker-ro", 85, 125, &fixed_plan(), 1).await;

  // The review of the job is opened already: its send stands, so the record is not touched.
  agency_jobs::job_review::opened(&ground, 85)
    .await
    .expect("the opened review answers its words");

  assert_eq!(
    peers.lock().unwrap().items[&125]["closeRecord"],
    record,
    "an opened review leaves the record"
  );

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_step" = NULL, "review_stages" = NULL WHERE "id" = 85"#,
      vec![],
    )
    .await;
  agency_jobs::job_review::opened(&ground, 85).await.expect("the review opens");

  assert_eq!(
    peers.lock().unwrap().items[&125]["closeRecord"],
    json!([{ "repository": "docs", "phase": "waiting-batch", "commit": "2c0a8bd751cf" }]),
    "only the entry waiting for its deployment stays"
  );
}

// A permission the review writes under the repository's declared name moves the entry the item's record kept
// under the old name in place: one repository stands as one entry, whichever name wrote it
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_permission_under_the_declared_name_keeps_the_old_entry_as_one() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(
    128,
    item(
      128,
      "leased",
      json!({
        "roomId": -5,
        "closeRecord": [{ "repository": "worker-cn", "phase": "waiting-batch", "commit": "oldcommit" }],
      }),
    ),
  );
  running_at(&scratch, "worker-cn", 88, 128, &fixed_plan(), 3).await;
  seated(&scratch, 88).await;

  let base = checkout_of(&scratch, home.path(), "worker-cn", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  // The checkout declares the repository under its `bmo-` name; the record still holds the name before it.
  std::fs::write(std::path::Path::new(&base).join("testbed.toml"), "name = \"bmo-worker-cn\"\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "testbed.toml"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "declare the repository"]);
  commit_ahead(&base, home.path(), "worker-cn", "work/128");

  let head = crate::support::git::git(&["-C", &at, "rev-parse", "HEAD"]);

  sends_held(&scratch, 88, "worker-cn").await;
  said_done(&ground, 88, &[]).await;
  agency_jobs::job_review::reported(&ground, 88, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  let held = peers.lock().unwrap();
  let record = &held.items[&128]["closeRecord"];

  assert_eq!(
    record,
    &json!([{ "repository": "bmo-worker-cn", "phase": "open", "commit": head }]),
    "the permission under the declared name moves the old entry in place, not beside it: {record}"
  );
}

// The checks owed once the change is live that the word running the implementation on named are kept on the job
// and ride its final report to the orderer: the implementation is asked for them with the word that runs it on,
// the verifier's own word keeps what stood before, and the close's report carries them under their heading
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_a_running_stage_named_ride_the_final_report_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Open the console's job page on the live system and read the new column.";

  peers.lock().unwrap().items.insert(130, item(130, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-lc", 90, 130, &fixed_plan(), 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 90)
    .await
    .expect("the review keeps the stage the job stands at");

  assert!(
    opening.contains("--live-check"),
    "the step that runs on is asked for the checks owed once the change is live: {opening}"
  );

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-lc", false, false).await;

  commit_ahead(&base, home.path(), "worker-lc", "work/130");

  // The implementation's send says its step is done, naming the check owed once the change is live.
  said_done(&ground, 90, &[check]).await;
  agency_jobs::job_review::reported(&ground, 90, "The guard is cut and its test passes.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 90).await,
    json!({ "2": [check] }),
    "the run-on keeps its stage's check on the job"
  );

  // The verifier's send rules the change passed, naming no check of its own.
  said_done(&ground, 90, &[]).await;
  agency_jobs::job_review::reported(&ground, 90, "The change passes every check.", None, true).await;

  assert_eq!(
    stands(&scratch, 90).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "the verifier passed, so the close is owed"
  );
  assert_eq!(
    kept_checks(&scratch, 90).await,
    json!({ "2": [check] }),
    "the verifier's word names no checks and clears none of the implementation's"
  );

  // The close's send merges and ends, naming no check.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'close', "state" = 'running' WHERE "id" = 90"#,
      vec![],
    )
    .await;
  said_done(&ground, 90, &[]).await;
  agency_jobs::job_review::reported(&ground, 90, "The close merged its commit.", None, true).await;

  let order = last_order(&peers).expect("the orderer told the close's report");

  assert_eq!(
    order,
    format!(
      "Job#130 review: job 90, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 130).as_deref(),
    Some(format!("The close merged its commit.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the close's report in the record"
  );
}

// The word that runs a stage on is the latest word of its checks owed once the change is live: a rework's own
// word stands in place of what the stage's first send named (docs/job-review.md, 「A stage that is not examined
// runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn the_latest_running_word_keeps_the_checks_owed_once_live() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let first = "Read the new column on the live console.";
  let later = "Watch the mail go out on the live system.";

  running_at(&scratch, "worker-lw", 91, 131, &fixed_plan(), 2).await;

  said_done(&ground, 91, &[first]).await;
  agency_jobs::job_review::reported(&ground, 91, "The guard is cut.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 91).await,
    json!({ "2": [first] }),
    "the run-on keeps its own word"
  );

  // The verifier fails the change, and the rework's word names a different check.
  agency_jobs::job_review::reported(&ground, 91, "The guard still refuses a good command.", None, true)
    .await;
  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 91"#, vec![]).await;
  said_done(&ground, 91, &[later]).await;
  agency_jobs::job_review::reported(&ground, 91, "The guard now takes a good command.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 91).await,
    json!({ "2": [later] }),
    "the latest whole word of the stage stands"
  );
}

// A job of item `item` whose verification runs over its own checkout `worker` and a checkout of `lent` lent to
// it, each with a commit of its own on the item's branch where `own` says so for the former.
async fn lent_and_own(
  scratch: &Scratch,
  home: &std::path::Path,
  worker: &str,
  job: i64,
  item: i64,
  own: bool,
) -> (String, String) {
  let lent = format!("{worker}-lent");

  running_at(scratch, worker, job, item, &fixed_plan(), 3).await;
  seated(scratch, job).await;

  let own_base = checkout_of(scratch, home, worker, false, false).await;

  if own {
    commit_ahead(&own_base, home, worker, &format!("work/{item}"));
  }

  repository(scratch.db(), &lent, home.join(&lent).to_str().unwrap(), &[]).await;

  let lent_base = checkout_of(scratch, home, &lent, false, false).await;

  commit_ahead(&lent_base, home, &lent, &format!("work/{item}"));
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, $3, $4, 'held', 0, 0)"#,
      vec![(job + 2000).into(), item.into(), format!("job:{job}").into(), lent.into()],
    )
    .await;

  (own_base, lent_base)
}

// The job's loan given back and its own checkout given up, as they stand while a question waits.
async fn checkouts_given_up(scratch: &Scratch, job: i64, worker: &str) {
  scratch
    .run(
      r#"UPDATE "assignments" SET "state" = 'released', "returning_at" = 1 WHERE "id" = $1"#,
      vec![(job + 2000).into()],
    )
    .await;
  sends_held(scratch, job, worker).await;
}

// The repositories and commits the item's close record permits.
fn permitted(peers: &Peers, item: i64) -> BTreeMap<String, String> {
  let held = peers.lock().unwrap();

  held.items[&item]["closeRecord"]
    .as_array()
    .unwrap()
    .iter()
    .map(|entry| {
      (
        entry["repository"].as_str().unwrap().to_owned(),
        entry["commit"].as_str().unwrap().to_owned(),
      )
    })
    .collect()
}

// Checkouts given up while a question waited are read on the job's branch, whatever another job has since put in
// their folders, so one pass permits every repository's commit (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn one_pass_permits_every_repository_of_a_job_that_gave_its_checkouts_up() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(150, item(150, "leased", json!({ "roomId": -5, "closeRecord": [] })));

  let (own, lent) = lent_and_own(&scratch, home.path(), "worker-gu", 105, 150, true).await;
  commit_file(&lent, "more.txt", "more\n");

  let tip = |base: &str| git(&["-C", base, "rev-parse", "work/150"]);
  let expected =
    BTreeMap::from([("worker-gu".to_owned(), tip(&own)), ("worker-gu-lent".to_owned(), tip(&lent))]);

  said_done(&ground, 105, &[]).await;
  agency_jobs::job_review::reported(&ground, 105, "The change passes every check.", None, true).await;
  checkouts_given_up(&scratch, 105, "worker-gu").await;
  // Another job works in the lent folder now, on its own branch.
  git(&["-C", &lent, "checkout", "-q", "-b", "work/999", "main"]);
  commit_file(&lent, "other.txt", "another job's\n");

  let other = git(&["-C", &lent, "rev-parse", "HEAD"]);

  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  assert_eq!(permitted(&peers, 150), expected);
  assert_eq!(git(&["-C", &lent, "symbolic-ref", "--short", "HEAD"]), "work/999");
  assert_eq!(git(&["-C", &lent, "rev-parse", "HEAD"]), other);
}

// A commit only a loan being given back holds keeps the job from ending, and the files another job holds open in the
// checkout this job gave up send nothing back (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_given_back_loan_s_commit_is_owed_and_another_job_s_open_files_are_not_this_job_s() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(151, item(151, "leased", json!({ "roomId": -5, "closeRecord": [] })));

  let (own, lent) = lent_and_own(&scratch, home.path(), "worker-gl", 106, 151, false).await;
  let commit = git(&["-C", &lent, "rev-parse", "work/151"]);

  said_done(&ground, 106, &[]).await;
  agency_jobs::job_review::reported(&ground, 106, "The change passes every check.", None, true).await;
  checkouts_given_up(&scratch, 106, "worker-gl").await;
  // The loan is still held while its give-back runs, which puts the folder back on main.
  scratch
    .run(r#"UPDATE "assignments" SET "state" = 'held' WHERE "id" = 2106"#, vec![])
    .await;
  git(&["-C", &lent, "checkout", "-q", "main"]);

  let main = git(&["-C", &lent, "rev-parse", "main"]);

  git(&["-C", &own, "checkout", "-q", "-b", "work/999"]);
  std::fs::write(std::path::Path::new(&own).join("open.txt"), "another job's\n").unwrap();

  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  assert_eq!(permitted(&peers, 151), BTreeMap::from([("worker-gl-lent".to_owned(), commit)]));
  assert_eq!(owed_send(&scratch, 106).await[0], json!("close"));
  assert_eq!(read(port, 106).await["state"], "reviewing");
  assert_eq!(git(&["-C", &lent, "rev-parse", "main"]), main);
}

// A pass over the job's last stage is not sent back for the files another job holds open in the checkout this job
// gave up.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_checkout_another_job_works_in_is_not_sent_back() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(152, item(152, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-op", 107, 152, &fixed_plan(), 3).await;
  seated(&scratch, 107).await;

  let own = checkout_of(&scratch, home.path(), "worker-op", false, false).await;

  commit_ahead(&own, home.path(), "worker-op", "work/152");

  let commit = git(&["-C", &own, "rev-parse", "HEAD"]);

  // A report with nothing left to merge at first, so the orderer's pass is what reaches the close.
  git(&["-C", &own, "checkout", "-q", "main"]);
  git(&["-C", &own, "branch", "-q", "-m", "work/152", "aside"]);
  said_done(&ground, 107, &[]).await;
  agency_jobs::job_review::reported(&ground, 107, "The change passes every check.", None, true).await;
  git(&["-C", &own, "branch", "-q", "-m", "aside", "work/152"]);
  sends_held(&scratch, 107, "worker-op").await;
  git(&["-C", &own, "checkout", "-q", "-b", "work/999"]);
  std::fs::write(std::path::Path::new(&own).join("open.txt"), "another job's\n").unwrap();

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/107/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(owed_send(&scratch, 107).await[0], json!("close"), "the work is not sent back: {member}");
  assert_eq!(permitted(&peers, 152), BTreeMap::from([("worker-op".to_owned(), commit)]));
}

// A repository whose remote cannot be asked holds the whole permission back, and the close waits until it
// answers (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_remote_permits_nothing_until_it_answers() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(153, item(153, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  lent_and_own(&scratch, home.path(), "worker-ur", 108, 153, true).await;
  said_done(&ground, 108, &[]).await;

  let remote = home.path().join("worker-ur-lent.git");
  let away = home.path().join("away.git");

  std::fs::rename(&remote, &away).unwrap();
  agency_jobs::job_review::reported(&ground, 108, "The change passes every check.", None, true).await;
  checkouts_given_up(&scratch, 108, "worker-ur").await;

  assert_eq!(read(port, 108).await["review"]["check"], "promises", "the report is still examined");

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/108/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(stands(&scratch, 108).await["waits"], "close");
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(permitted(&peers, 153), BTreeMap::new());
  assert_eq!(read(port, 108).await["state"], "reviewing");

  std::fs::rename(&away, &remote).unwrap();
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  assert_eq!(permitted(&peers, 153).len(), 2);
}

// A job past its verification on `item`, its commit outside main and its item labelled `merge_after`.
async fn verified_behind(
  scratch: &Scratch,
  ground: &Arc<Ground>,
  peers: &Peers,
  home: &std::path::Path,
  (job, item_id): (i64, i64),
  merge_after: &str,
) -> String {
  let worker = format!("worker-{job}");
  let extra = json!({ "roomId": -5, "closeRecord": [], "labels": { "merge-after": merge_after } });

  peers.lock().unwrap().items.insert(item_id, item(item_id, "leased", extra));
  running_at(scratch, &worker, job, item_id, &fixed_plan(), 3).await;
  seated(scratch, job).await;

  let base = checkout_of(scratch, home, &worker, false, false).await;

  commit_ahead(&base, home, &worker, &format!("work/{item_id}"));
  said_done(ground, job, &[]).await;
  agency_jobs::job_review::reported(ground, job, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  worker
}

fn merge_wait_orders(peers: &Peers, item: i64) -> Vec<String> {
  orders_of(peers, &format!("job-merge-wait:{item}"))
}

fn merge_left_orders(peers: &Peers, item: i64) -> Vec<String> {
  orders_of(peers, &format!("job-merge-left:{item}"))
}

fn orders_of(peers: &Peers, kind: &str) -> Vec<String> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .filter(|told| told["kind"] == kind)
    .map(|told| told["said"]["order"].as_str().unwrap().to_owned())
    .collect()
}

// A held merge is permitted by no pass: the job gives its checkout up and waits, and goes on by itself once what
// it waits for merged or the label is taken off (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_wait_holds_the_close_with_the_checkout_given_up_until_it_comes_about() {
  for (job, item_id, merge_after, released) in [(160, 260, "#261", false), (162, 262, "release", true)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    peers.lock().unwrap().items.insert(261, item(261, "leased", json!({})));

    let worker = verified_behind(&scratch, &ground, &peers, home.path(), (job, item_id), merge_after).await;
    let assignment = async || {
      store::one(scratch.db(), r#"SELECT "state" FROM "assignments" WHERE "id" = $1"#, vec![job.into()])
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "state")
        .unwrap()
    };
    let parked = async || {
      scratch
        .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "review_parked""#, vec![job.into()])
        .await
    };
    let since = async || {
      scratch
        .count(r#"SELECT "review_since" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
        .await
    };

    assert_eq!(peers.lock().unwrap().items[&item_id]["closeRecord"], json!([]), "nothing is permitted");
    assert_eq!(stands(&scratch, job).await, json!({ "stage": null, "waits": "close", "step": null }));
    assert_eq!(parked().await, 1);
    assert_eq!(assignment().await, "released");

    let began = since().await;

    agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    assert_eq!(since().await, began, "the wait is not begun again");
    assert!(merge_wait_orders(&peers, item_id).is_empty(), "a wait that can come is told to nobody");
    assert!(
      merge_left_orders(&peers, item_id).is_empty(),
      "a first pass is told nothing of its merge"
    );

    // Another job stands on the checkout, so the close's send is handed and never goes out on this ground.
    sends_held(&scratch, job, &worker).await;

    {
      let mut held = peers.lock().unwrap();

      match released {
        true => held.items.get_mut(&item_id).unwrap()["labels"] = json!({}),
        false => {
          held.items.get_mut(&261).unwrap()["closeRecord"] =
            json!([{ "repository": "other", "phase": "waiting-batch", "commit": "abc" }]);
        }
      }
    }

    agency_jobs::job_review::owed_sends(ground.clone(), None).await;

    assert_eq!(owed_send(&scratch, job).await[0], json!("close"), "{merge_after}");
    assert_eq!(permitted(&peers, item_id).len(), 1);
    assert_eq!(settings::get(scratch.db(), &format!("job_merge_wait:{job}")).await.unwrap(), None);
  }
}

// Work sent back out of its merge wait waits on nothing while it goes again, so nothing merges it unexamined; its
// new pass is recorded once, the orderer is told once that only the merge is left, and the release merges it
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn work_sent_back_out_of_a_merge_wait_passes_once_and_waits_to_merge_again() {
  // A row sent back before its wait was cleared still stands on `close` beside its new check.
  for stale in [false, true] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
    let port = front(ground.clone()).await;

    settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
      .await
      .unwrap();

    let worker = verified_behind(&scratch, &ground, &peers, home.path(), (163, 263), "release").await;
    let labelled = |label: Value| peers.lock().unwrap().items.get_mut(&263).unwrap()["labels"] = label;
    let passes = || peers.lock().unwrap().reviews[&263].iter().filter(|one| one["kind"] == "pass").count();
    let checked = async || {
      scratch
        .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 163 AND "review_check" IS NOT NULL"#, vec![])
        .await
    };
    let sweep = async || {
      agency_jobs::job_review::self_review(ground.clone(), None).await;
      agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    };

    sends_held(&scratch, 163, &worker).await;

    let (status, member) = review(port, "merge-wait-chat-agent", 163, "reject", Some("Mend it.")).await;

    assert_eq!(status, 200, "{member}");
    assert_eq!(stands(&scratch, 163).await["waits"], Value::Null);

    // Released while the rework goes and while its report awaits the check: neither may merge it.
    labelled(json!({}));
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;

    let before = passes();

    scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 163"#, vec![]).await;
    said_done(&ground, 163, &[]).await;
    agency_jobs::job_review::reported(&ground, 163, "Mended.", None, true).await;
    assert_eq!(checked().await, 1, "the report awaits its check");
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;
    assert!(permitted(&peers, 263).is_empty(), "nothing unexamined is merged");

    labelled(json!({ "merge-after": "release" }));

    if stale {
      scratch
        .run(r#"UPDATE "jobs" SET "review_waits" = 'close' WHERE "id" = 163"#, vec![])
        .await;
    }

    sweep().await;
    sweep().await;

    assert_eq!(passes() - before, 1);
    assert_eq!(checked().await, 0);
    assert_eq!(stands(&scratch, 163).await["waits"], "close");
    assert_eq!(
      merge_left_orders(&peers, 263),
      ["Job#263 passed again; only its merge is left, and it waits for its supervisor to release it"]
    );

    labelled(json!({}));
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;

    assert_eq!(owed_send(&scratch, 163).await[0], json!("close"));
    assert_eq!(permitted(&peers, 263).len(), 1);
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_wait_that_can_never_come_is_told_once_and_still_holds() {
  for (other, why) in [
    (item(271, "dropped", json!({})), "Job#271 was dropped"),
    (item(271, "done", json!({})), "Job#271 ended with nothing merged"),
    (
      item(271, "leased", json!({ "labels": { "merge-after": "#270" } })),
      "these wait for one another: Job#270, Job#271",
    ),
  ] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    peers.lock().unwrap().items.insert(271, other);
    verified_behind(&scratch, &ground, &peers, home.path(), (170, 270), "#271").await;
    agency_jobs::job_review::owed_sends(ground.clone(), None).await;

    assert_eq!(merge_wait_orders(&peers, 270), [format!("Job#270 merge-after #271: {why}")]);
    assert_eq!(peers.lock().unwrap().items[&270]["closeRecord"], json!([]), "nothing is permitted");
  }
}

// A job with nothing left to merge is not held by its label.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_wait_holds_no_job_with_nothing_to_merge() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let labelled = json!({ "roomId": -5, "labels": { "merge-after": "release" } });

  peers.lock().unwrap().items.insert(280, item(280, "leased", labelled));
  running_at(&scratch, "worker-180", 180, 280, &fixed_plan(), 3).await;
  seated(&scratch, 180).await;
  checkout_of(&scratch, home.path(), "worker-180", false, false).await;
  said_done(&ground, 180, &[]).await;
  agency_jobs::job_review::reported(&ground, 180, "The change passes every check.", None, true).await;

  assert_eq!(stands(&scratch, 180).await["waits"], Value::Null, "the final report stands");
}

// The notes a send of the verification took stand behind the close's instruction; one the implementation took does
// not (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn the_close_carries_the_notes_the_verification_took() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(290, item(290, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-190", 190, 290, &fixed_plan(), 3).await;
  seated(&scratch, 190).await;

  let base = checkout_of(&scratch, home.path(), "worker-190", false, false).await;

  commit_ahead(&base, home.path(), "worker-190", "work/290");
  sends_held(&scratch, 190, "worker-190").await;

  {
    let mut held = peers.lock().unwrap();
    let now = now_ms();

    held.reviews.entry(290).or_default().push(json!({
      "id": 1, "kind": "report", "stage": 2, "ref": "job:190", "createdAt": now - 60_000,
    }));
    held.note(290, "Said while it was built.", json!({}));
    held.note(290, "Merge the guard alone.", json!({}));
    held.notes.get_mut(&290).unwrap()[0]["createdAt"] = json!(now - 120_000);
  }

  for note in [1, 2] {
    scratch
      .run(
        r#"INSERT INTO "job_words" ("job_id", "text", "said_by", "note_id", "said_at", "handed_at")
             VALUES (190, 'said', 'tester', $1, 1, 1)"#,
        vec![i64::from(note).into()],
      )
      .await;
  }

  said_done(&ground, 190, &[]).await;
  agency_jobs::job_review::reported(&ground, 190, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  let words = owed_send(&scratch, 190).await[1].as_str().unwrap().to_owned();

  assert!(words.contains("tester: Merge the guard alone."), "{words}");
  assert!(!words.contains("Said while it was built."), "{words}");
}
