//! The handoff a job's session leaves (docs/sessions.md, 「The handoff a job's session leaves」; docs/api.md,
//! 「assignments and jobs」): what a session's answer gives, the run log standing in for a session that cannot
//! be asked, a prompt opened on a handoff with the item's title kept first; and a stopped job's answer to the
//! stop words noted on its item as its handoff, which the item's next job opens on, on another agent's launch
//! as much as the same one's; and, carried on a backend of the test's own over the session contract, a running
//! job whose model changed under its review asks the session it leaves on that session's own road, the new
//! session's first send opening on what it wrote, and a stopped job's relaunch sending its first send on the
//! handoff the stopped session wrote.

use std::sync::Arc;
use std::time::Duration;

use agency_jobs::control::work::{handed_over, launched};
use agency_jobs::job_handoff::{Handoff, Source, ahead, answered, from_log, of_answer};
use agency_jobs::job_review::ReviewSend;
use agency_server::control::{Front, router};
use agency_server::door::execution::cancelled;
use agency_server::job_listener::Resumed;
use agency_server::lines::place::Place;
use agency_server::now_ms;
use agency_server::run_groups::{KeptShell, keep as keep_shells};
use agency_server::run_log::lines::Line;
use agency_server::run_log::{RunLog, Target};
use agency_server::run_pickup::{InFlight, at_start, keep};
use agent_host::identity::ProcessIdentity;
use agent_session::Scope;
use harness_providers::claude_code::ClaudeCode;
use policy::job_handoff::JOB_HANDOFF;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::review_sessions::{TAKEN, standing_on_registered};
use crate::support::grounds::seeded_with;
use crate::support::program;
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;

const TOKEN: &str = "secret";

#[test]
fn a_session_s_answer_is_its_handoff_unless_it_answered_nothing_or_none() {
  assert_eq!(answered(None), None);
  assert_eq!(answered(Some("  \n")), None);
  assert_eq!(answered(Some(" None. ")), None);
  assert_eq!(
    answered(Some("\nThe parser is fixed; its tests pass.\n")),
    Some(Handoff {
      text: "The parser is fixed; its tests pass.".to_owned(),
      source: Source::Session,
    })
  );
}

#[test]
fn a_prompt_opened_on_a_handoff_keeps_the_item_s_title_first() {
  let opened = ahead("The parser is fixed.", "# An item\n\n## Instruction\n\nDo the work.");

  assert!(opened.starts_with("# An item\n\n## The last session's handoff\n"), "{opened}");
  assert!(
    opened.find("The parser is fixed.").unwrap() < opened.find("## Instruction").unwrap(),
    "{opened}"
  );
  assert!(opened.ends_with("## Instruction\n\nDo the work."), "{opened}");

  // A prompt that opens on anything but a title is opened on the handoff whole.
  let continued = ahead("The parser is fixed.", "This job already ran on deepseek.\n\n# An item");

  assert!(continued.starts_with("## The last session's handoff\n"), "{continued}");
  assert!(continued.ends_with("This job already ran on deepseek.\n\n# An item"), "{continued}");
}

// A job's row at stage `stage` of `stages`, its worker's checkout standing at `checkout`.
async fn job_row(scratch: &Scratch, job: i64, worker: &str, checkout: &str, stages: &[&str], stage: i64) {
  repository(scratch.db(), worker, checkout, &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, 42, 'harness', $2, 'running', 0, 0)"#,
      vec![job.into(), worker.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_round")
         VALUES ($1, 42, 0, 'harness', $1, $2, 'running', 0, 'work', $3, $4, 2)"#,
      vec![job.into(), worker.into(), serde_json::to_string(stages).unwrap().into(), stage.into()],
    )
    .await;
}

// A checkout on a remote of its own with two commits main lacks and a file no commit took.
fn checkout_ahead(home: &std::path::Path, worker: &str) -> String {
  use crate::support::git::{at, git};

  let base = at(&home.join(worker));
  let remote = at(&home.join(format!("{worker}.git")));

  git(&["init", "-q", "-b", "main", &base]);
  git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "start"]);
  git(&["clone", "-q", "--bare", &base, &remote]);
  git(&["-C", &base, "remote", "add", "origin", &remote]);
  git(&["-C", &base, "fetch", "-q", "origin"]);
  git(&["-C", &base, "branch", "-q", "-u", "origin/main", "main"]);
  git(&["-C", &base, "checkout", "-q", "-b", "work/42"]);

  for (file, subject) in [("reader.rs", "Read the new field"), ("writer.rs", "Write the new field")] {
    std::fs::write(home.join(worker).join(file), "done\n").unwrap();
    git(&["-C", &base, "add", file]);
    git(&["-C", &base, "commit", "-q", "-m", subject]);
  }

  std::fs::write(home.join(worker).join("tests_left.rs"), "left\n").unwrap();

  base
}

fn run_log(job: i64) -> RunLog {
  RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: format!("job-{job}"),
    chat_id: None,
    job_id: Some(job),
  })
}

fn said(kind: &'static str, text: &str) -> Line {
  Line {
    kind,
    text: text.to_owned(),
    ..Line::default()
  }
}

// A job shaped like the one that piled up its notes: its work lines, two words, the same note two hundred times
// and a stop at a confirmation, holding a plan at its fourth stage, a report and a checkout with work outside main.
#[tokio::test]
async fn a_session_that_cannot_be_asked_leaves_what_its_job_stood_on_and_not_its_repeated_notes() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let base = checkout_ahead(home.path(), "helper");
  let stages = [
    "Investigate",
    "Part 1, implementation",
    "Part 1, verification",
    "Part 2, implementation",
    "Part 2, verification",
  ];
  let repeated = "No send of the job took the words now, so they stay kept.";
  let mut log = run_log(7);

  job_row(&scratch, 7, "helper", &base, &stages, 4).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "report" = 'Part 1 is verified; part 2 reads the field.',
           "review_finding" = 'The field is read in two places.', "review_check" = 'tests/area.rs passes'
         WHERE "id" = 7"#,
      vec![],
    )
    .await;

  // The pass stops at the first word no send took, so only that one is marked waiting and the word after it is
  // kept without a mark of its own; both stayed out.
  for (word, told) in [
    ("Please also cover the empty case.", "waiting"),
    ("And keep the old name working.", "kept"),
  ] {
    log.write(scratch.db(), said("prompt", word)).await;
    scratch
      .run(
        r#"INSERT INTO "job_words" ("job_id", "text", "said_by", "said_at", "told") VALUES (7, $1, 'owner', 0, $2)"#,
        vec![word.into(), told.into()],
      )
      .await;
  }

  for line in [
    "Read docs/area.md.",
    "Running the area tests.",
    "Running the area tests.",
    "Running the area tests.",
  ] {
    log.write(scratch.db(), said("text", line)).await;
  }

  log
    .write(
      scratch.db(),
      said("note", "Stopped at a confirmation: Run the migration against the store?"),
    )
    .await;

  for _ in 0..200 {
    log.write(scratch.db(), Line::note(repeated.to_owned())).await;
  }

  let handoff = from_log(&ground, 7, &JOB_HANDOFF.why.road_stopped).await;
  let text = &handoff.text;

  assert_eq!(handoff.source, Source::Log);
  assert!(text.contains(&JOB_HANDOFF.why.road_stopped), "{text}");
  assert!(text.contains("stage 4 of 5: Part 2, implementation"), "{text}");
  assert!(text.contains("round 2") && text.contains("check owed: tests/area.rs passes"), "{text}");
  assert!(text.contains("stopped at a confirmation at"), "{text}");
  assert!(text.contains("Run the migration against the store?"), "{text}");
  assert!(text.contains("2 words for the job stayed out"), "{text}");
  assert!(text.contains("helper, branch work/42"), "{text}");
  assert!(text.contains("Read the new field") && text.contains("Write the new field"), "{text}");
  assert!(text.contains("tests_left.rs"), "{text}");
  assert!(text.contains("Part 1 is verified; part 2 reads the field."), "{text}");
  assert!(text.contains("The field is read in two places."), "{text}");
  assert!(text.contains("Running the area tests. (said 3 times in a row)"), "{text}");
  assert!(!text.contains(repeated), "no repeated note stands in it: {text}");
  assert!(
    !text.contains("Please also cover the empty case."),
    "the words' own log lines stand in no tail: {text}"
  );
  assert!(
    text.chars().count() < JOB_HANDOFF.log.total_chars + 400,
    "{} characters",
    text.chars().count()
  );

  let at = |needle: &str| text.find(needle).unwrap_or_else(|| panic!("{needle} stands in {text}"));

  assert!(
    at("### Where the job stood") < at("### What the job waited on")
      && at("### What the job waited on") < at("### What it left in its checkouts")
      && at("### What it left in its checkouts") < at("### Its last report")
      && at("### Its last report") < at("### What its plan settled")
      && at("### What its plan settled") < at("### The session's last words"),
    "{text}"
  );
}

// A plan still at its investigation has no finding to carry, and a job with no plan and nothing in its checkout
// leaves no section for either.
#[tokio::test]
async fn a_section_the_job_s_record_holds_nothing_for_is_left_out() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let stages = ["Investigate", "Part 1, implementation", "Part 1, verification"];

  job_row(&scratch, 8, "helper", &home.path().join("nowhere").to_string_lossy(), &stages, 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_round" = 1, "review_finding" = 'Not yet a finding.' WHERE "id" = 8"#,
      vec![],
    )
    .await;
  run_log(8).write(scratch.db(), said("text", "Reading the area.")).await;

  let text = from_log(&ground, 8, &JOB_HANDOFF.why.failed).await.text;

  assert!(text.contains("stage 1 of 3: Investigate"), "{text}");
  assert!(
    text.contains("### The session's last words") && text.contains("Reading the area."),
    "{text}"
  );
  assert!(!text.contains("round") && !text.contains("### What the job waited on"), "{text}");
  assert!(
    !text.contains("### What it left") && !text.contains("### What its plan settled"),
    "{text}"
  );
  assert!(!text.contains("### Its last report"), "{text}");
}

fn kept_shell(job: i64, task: &str, command: &str, process: ProcessIdentity) -> KeptShell {
  KeptShell {
    job,
    run: format!("job-{job}"),
    task: task.to_owned(),
    command: command.to_owned(),
    description: None,
    backgrounded_at: 500,
    kept_at: 800,
    processes: vec![process],
    output: format!("/scratch/tasks/{task}.output"),
    log: Some(format!("/scratch/logs/{task}.log")),
    cwd: "/scratch".into(),
    group: None,
  }
}

#[tokio::test]
async fn a_handoff_names_the_shells_its_job_left_running_and_no_other() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let base = checkout_ahead(home.path(), "helper");
  let running = ProcessIdentity::of(std::process::id() as i32).unwrap();
  let ended = ProcessIdentity {
    birth: "0".into(),
    ..running.clone()
  };

  job_row(&scratch, 7, "helper", &base, &[], 1).await;
  scratch
    .run(r#"UPDATE "jobs" SET "report" = 'The build was started.' WHERE "id" = 7"#, vec![])
    .await;
  keep_shells(
    &ground.roots.data,
    "job-7",
    &[
      kept_shell(7, "building", "cargo build --release", running.clone()),
      kept_shell(7, "finished", "cargo fetch", ended),
    ],
  )
  .unwrap();
  keep_shells(&ground.roots.data, "job-8", &[kept_shell(8, "other", "make other", running.clone())])
    .unwrap();

  let text = from_log(&ground, 7, &JOB_HANDOFF.why.stopped_idle).await.text;
  let named = format!(
    "- `cargo build --release` is still running, as process {}; its output goes to \
     /scratch/tasks/building.output and its log to /scratch/logs/building.log.",
    running.pid
  );

  assert!(text.contains(&named), "{text}");
  assert!(!text.contains("cargo fetch") && !text.contains("make other"), "{text}");

  let at = |needle: &str| text.find(needle).unwrap_or_else(|| panic!("{needle} stands in {text}"));

  assert!(
    at("### What it left in its checkouts") < at("### Still running from this job")
      && at("### Still running from this job") < at("### Its last report"),
    "{text}"
  );

  let why = &JOB_HANDOFF.why.no_answer;
  let written = of_answer(&ground, 7, Some("The build is under way."), why).await;
  let section = &text[at("### Still running from this job")..at("\n\n### Its last report")];

  assert_eq!(
    written,
    Handoff {
      text: format!("The build is under way.\n\n{section}"),
      source: Source::Session,
    }
  );
}

// A session that did nothing: its log holds only the road's note, which the handoff does not echo back.
#[tokio::test]
async fn a_job_that_did_no_work_leaves_a_handoff_that_says_so_and_does_not_echo_its_notes() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let note = "The send's road stopped answering, so it goes out again on the next road.";

  job_row(&scratch, 9, "helper", &home.path().join("nowhere").to_string_lossy(), &[], 1).await;
  scratch.run(r#"UPDATE "jobs" SET "review_round" = 1 WHERE "id" = 9"#, vec![]).await;

  let mut log = run_log(9);

  log.write(scratch.db(), said("prompt", "The job's prompt.")).await;
  log.write(scratch.db(), Line::note(note.to_owned())).await;

  let handoff = from_log(&ground, 9, &JOB_HANDOFF.why.road_stopped).await;

  assert!(!handoff.text.contains(note));
}

// The control front on the ground, on a loopback port of its own.
async fn front(ground: Arc<agency_server::places::Ground>) -> u16 {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  port
}

async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_job_s_answer_is_noted_as_its_handoff_and_the_item_s_next_job_opens_on_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = crate::piped::piped(seeded_with(scratch.db(), home.path(), &vars).await);
  let port = front(ground.clone()).await;
  let place = Place::of(&ground.roots.data, "worker-01");
  let handoff = "Done: the parser reads the new field. Left: its tests in tests/area.rs, uncommitted.";

  peers.lock().unwrap().leases.insert(1);
  peers
    .lock()
    .unwrap()
    .items
    .insert(42, crate::support::peers::item(42, "open", json!({})));
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  std::fs::create_dir_all(home.path().join("helper")).unwrap();

  // A running job of item 42 whose send goes on in its program, picked up as agency's start picks it up. The
  // program stands until the test ends, so the pickup waits on the send's record however late the stop comes.
  let _program = program::running(&place);
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (8, 42, 'harness', 'helper', 'running', $1, $1)"#,
      vec![now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "state", "started_at", "prompt")
         VALUES (8, 42, 1, 'harness', 8, 'helper', 'job-8', 'running', $1, '# item 42')"#,
      vec![now.into()],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-01@worker".into(),
      run: "job-8".into(),
      key: None,
      agent: "worker-01".into(),
      chat_id: None,
      ledger: None,
      job: Some(8),
      seat: None,
      started_at: now - 1_000,
    },
  )
  .await;

  let append = |line: Value| {
    use std::io::Write as _;

    std::fs::create_dir_all(&place.path).unwrap();
    let mut file = std::fs::OpenOptions::new()
      .create(true)
      .append(true)
      .open(place.path.join("loop.jsonl"))
      .unwrap();

    writeln!(file, "{line}").unwrap();
  };

  append(
    json!({ "kind": "start", "id": "j", "name": "job-8", "title": "a send", "at": 1, "typed": false }),
  );
  at_start(&ground).await.unwrap();

  // The program answers the stop words with its handoff once the stop reaches it, and ends.
  let db = scratch.db().clone();
  let program = tokio::spawn({
    let file = place.path.join("loop.jsonl");

    async move {
      for _ in 0..200 {
        if cancelled(&db, &["job-8"]).await.unwrap() {
          use std::io::Write as _;

          let mut file = std::fs::OpenOptions::new().append(true).open(&file).unwrap();

          writeln!(file, "{}", json!({ "kind": "answer", "id": "j", "text": handoff })).unwrap();
          writeln!(file, "{}", json!({ "kind": "end", "id": "j" })).unwrap();
          return true;
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
      }

      false
    }
  });
  let (status, stopped) = call(
    port,
    reqwest::Method::PATCH,
    "/jobs/8",
    Some(json!({ "state": "stopped", "report": "Stopped for the bench." })),
  )
  .await;

  assert!(program.await.unwrap(), "the stop reached the job's send");
  assert_eq!((status, stopped["state"].as_str()), (200, Some("stopped")), "{stopped}");

  // Its answer stands on the item as a note of the handoff's own kind.
  let notes = peers.lock().unwrap().notes.get(&42).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(notes[0]["text"], handoff);
  assert_eq!(notes[0]["labels"], json!({ "kind": "handoff", "job": "8", "source": "session" }));

  // The item's next job, launched afresh, opens on it: the title first, the handoff ahead of the rest, and the
  // handoff no note of its own below.
  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 42, "holderName": "harness", "assigneeName": "helper",
                 "item": { "title": "item 42", "goal": "Carry on." } })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, created) = call(
    port,
    reqwest::Method::POST,
    "/jobs",
    Some(json!({
      "assignmentId": assignment["id"],
      "itemId": 42,
      "leaseId": 1,
      "holderName": "harness",
      "item": { "title": "item 42", "goal": "Carry on.", "labels": { "agent": "worker-01" } },
    })),
  )
  .await;

  assert_eq!(status, 201, "{created}");

  let (_, prompt) =
    call(port, reqwest::Method::GET, &format!("/jobs/{}/prompt", created["id"]), None).await;
  let prompt = prompt["text"].as_str().unwrap_or_default();

  assert!(prompt.starts_with("# item 42\n\n## The last session's handoff\n"), "{prompt}");
  assert!(prompt.find(handoff).unwrap() < prompt.find("Carry on.").unwrap(), "{prompt}");
  assert_eq!(prompt.matches(handoff).count(), 1, "{prompt}");
  assert!(!prompt.contains("## Notes"), "{prompt}");

  let _ = call(
    port,
    reqwest::Method::PATCH,
    &format!("/jobs/{}", created["id"]),
    Some(json!({ "state": "stopped", "report": "The test is over." })),
  )
  .await;
}

// A job of the item in the base checkout `helper`, running on agent `worker-01` with the prompt given.
async fn job_on(scratch: &Scratch, home: &std::path::Path, id: i64, item: i64, prompt: &str) {
  let now = now_ms();

  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.join("helper")).unwrap();
  // A git checkout on no item's branch, so the prompt carries no preamble bundle above the handoff.
  crate::support::git::git(&["-C", &crate::support::git::at(&home.join("helper")), "init", "--quiet"]);
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'helper', 'running', $3, $3)"#,
      vec![id.into(), item.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent")
         VALUES ($1, $2, 1, 'harness', $1, 'helper', 'running', $3, $4, 'worker-01')"#,
      vec![id.into(), item.into(), now.into(), prompt.to_owned().into()],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_job_whose_model_changed_opens_its_next_session_on_the_handoff_its_last_session_wrote() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let handoff =
    "Done: stage one, the parser reads the new field. Found: the fixture lacks it. Left: stage two.";

  // The job's last send answered on Claude Code's model; its agent's road now goes out on DeepSeek's.
  job_on(&scratch, home.path(), 9, 90, "# item 90\n\nDo the work.").await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_session" = $1 WHERE "id" = 9"#,
      vec![
        json!({ "provider": "claude-code", "model": "claude-sonnet-5", "session": "left-1" })
          .to_string()
          .into(),
      ],
    )
    .await;

  let sessions = StandIn::answering(&[(handoff, "left-1"), ("Stage two is done.", "next-1")]);
  let left = Resumed {
    account: None,
    provider: "claude-code".to_owned(),
    model: "claude-sonnet-5".to_owned(),
    session: "left-1".to_owned(),
    effort: None,
    prefix: None,
  };
  let ended = launched(
    &ground,
    Some(sessions.clone()),
    9,
    Some(ReviewSend {
      words: "Do stage two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  assert_eq!(
    ended.2.as_deref().map(|report| report.starts_with("Stage two is done.")),
    Some(true),
    "{ended:?}"
  );

  // The session left is asked first, on its own road and resumed by its id; the new road's session opens on
  // what it wrote, ahead of the job's prompt and the review's words.
  let sends = sessions.sends();

  assert_eq!(sends.len(), 2, "{sends:?}");
  assert_eq!((sends[0].0.as_str(), sends[0].1.as_deref()), ("claude-code", Some("left-1")));
  assert_eq!(sends[0].2, JOB_HANDOFF.instruction);
  assert_ne!(sends[1].0, "claude-code", "the next send goes out on the road the model changed to");
  assert_eq!(sends[1].1, None, "the next road opens a session of its own");
  assert!(sends[1].2.starts_with("# item 90\n\n## The last session's handoff\n"), "{}", sends[1].2);
  assert!(
    sends[1].2.find(handoff).unwrap() < sends[1].2.find("Do stage two now.").unwrap(),
    "{}",
    sends[1].2
  );

  // The handoff stands on the item, written by the session itself.
  let notes = peers.lock().unwrap().notes.get(&90).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(
    (notes[0]["text"].as_str(), &notes[0]["labels"]["source"]),
    (Some(handoff), &json!("session"))
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_job_s_relaunch_sends_its_first_send_on_the_handoff_the_stopped_session_wrote() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = crate::piped::piped(seeded_with(scratch.db(), home.path(), &vars).await);
  // The ground seeds its own seats as it is made, which the launch takes as its account's, and the holder's person
  // holds a key of their own on the road, as its jobs are their account's.
  crate::support::rows::harness(scratch.db()).await;
  crate::support::rows::own_key(scratch.db(), crate::support::rows::OWNER, "deepseek").await;
  // The account service answers the console mode's judgements (docs/account-isolation.md, 「The platform mode」).
  crate::support::relations::Stub::on(scratch.db(), &home.path().join("data")).await;
  let port = front(ground.clone()).await;
  let handoff = "Done: the parser. Doing: its tests in tests/area.rs, uncommitted. Left: the docs.";

  peers.lock().unwrap().leases.insert(1);

  // The job that was stopped, its session's answer to the stop words standing on the item as its handoff.
  job_on(&scratch, home.path(), 11, 110, "# item 110\n\nDo the work.").await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'stopped', "ended_at" = $1 WHERE "id" = 11"#,
      vec![now_ms().into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "assignments" SET "state" = 'released' WHERE "id" = 11"#, vec![])
    .await;
  peers
    .lock()
    .unwrap()
    .note(110, handoff, json!({ "kind": "handoff", "job": "11", "source": "session" }));

  // The item relaunched: the job's prompt is composed on the handoff.
  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 110, "holderName": "harness", "assigneeName": "helper",
                 "item": { "title": "item 110", "goal": "Carry on." } })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, created) = call(
    port,
    reqwest::Method::POST,
    "/jobs",
    Some(json!({ "assignmentId": assignment["id"], "itemId": 110, "leaseId": 1, "holderName": "harness",
                 "item": { "title": "item 110", "goal": "Carry on.", "labels": { "agent": "worker-01" } } })),
  )
  .await;

  assert_eq!(status, 201, "{created}");

  // Its first send carried on the test's own backend: the new session's first words open on the handoff.
  let prompt: String = store::one(
    scratch.db(),
    r#"SELECT "prompt" FROM "jobs" WHERE "id" = $1"#,
    vec![created["id"].as_i64().unwrap().into()],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "prompt")
  .unwrap();

  job_on_prompt(&scratch, 12, 110, &prompt).await;

  let sessions = StandIn::answering(&[("Carried on.", "fresh-1")]);

  launched(&ground, Some(sessions.clone()), 12, None)
    .await
    .unwrap()
    .expect("the send's end");

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!(sends[0].1, None, "the relaunch opens a session of its own");
  assert!(
    sends[0].2.starts_with("# item 110\n\n## The last session's handoff\n"),
    "{}",
    sends[0].2
  );
  assert!(
    sends[0].2.find(handoff).unwrap() < sends[0].2.find("Carry on.").unwrap(),
    "{}",
    sends[0].2
  );
}

// A second job of the same item and checkout, written with the prompt given.
async fn job_on_prompt(scratch: &Scratch, id: i64, item: i64, prompt: &str) {
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'helper', 'running', $3, $3)"#,
      vec![id.into(), item.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent")
         VALUES ($1, $2, 1, 'harness', $1, 'helper', 'starting', $3, $4, 'worker-01')"#,
      vec![id.into(), item.into(), now.into(), prompt.to_owned().into()],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_review_step_whose_session_record_is_gone_opens_on_the_handoff_its_record_composes_and_notes_it()
{
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-13".to_owned(),
    chat_id: None,
    job_id: Some(13),
  });

  log
    .write(scratch.db(), said("text", "Stage one: the parser reads the new field."))
    .await;

  // The job's last send answered on the road its next send takes, but its session's record is gone: the send
  // answers on a session of its own.
  job_on(&scratch, home.path(), 13, 130, "# item 130\n\nDo the work.").await;

  let road = agency_server::road::for_job(
    &ground,
    Some("worker"),
    Some("helper"),
    None,
    &[],
    Some("harness"),
    agency_server::control::claude_accounts::Carrying::Own(crate::support::grounds::SEED_OWNER),
    &agency_server::role_agents::Taker::of_account(None),
  )
  .await
  .unwrap();
  let (taken, _) = road.going().expect("a road");
  let left = Resumed {
    account: None,
    provider: taken.provider.clone(),
    model: taken.model.clone(),
    session: "gone-1".to_owned(),
    effort: None,
    prefix: None,
  };
  let sessions = StandIn::answering(&[("Stage two is done.", "fresh-2")]);

  launched(
    &ground,
    Some(sessions.clone()),
    13,
    Some(ReviewSend {
      words: "Do stage two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  // The send asks to continue the session, and carries the handoff its record composes for where it cannot.
  let started = sessions.started.lock().unwrap().clone();
  let Scope::Apart(apart) = &started[0].scope else { panic!("an apart session") };

  assert_eq!(apart.resume.as_deref(), Some("gone-1"));
  assert!(
    apart
      .resume_else
      .as_deref()
      .unwrap()
      .starts_with("# item 130\n\n## The last session's handoff\n")
  );
  assert!(
    apart
      .resume_else
      .as_deref()
      .unwrap()
      .contains("Stage one: the parser reads the new field.")
  );

  // It answered on another session, so the handoff its record composes is noted on the item.
  let notes = peers.lock().unwrap().notes.get(&130).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(notes[0]["labels"]["source"], "log");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_handed_over_as_its_job_ends_is_asked_for_its_handoff_first() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let handoff = "Done: the whole item, committed as abc123. Nothing is left.";

  job_on(&scratch, home.path(), 14, 140, "# item 140\n\nDo the work.").await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "session_id" = 'worker-01@apart:5', "review_session" = $1
         WHERE "id" = 14"#,
      vec![
        json!({ "provider": "claude-code", "model": "claude-sonnet-5", "session": "kept-1" })
          .to_string()
          .into(),
      ],
    )
    .await;

  let sessions = StandIn::answering(&[(handoff, "kept-1")]);

  handed_over(&ground, sessions.as_ref(), "worker-01@apart:5").await;

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!((sends[0].0.as_str(), sends[0].1.as_deref()), ("claude-code", Some("kept-1")));
  assert_eq!(sends[0].2, JOB_HANDOFF.instruction);

  let notes = peers.lock().unwrap().notes.get(&140).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!((notes[0]["text"].as_str(), &notes[0]["labels"]["job"]), (Some(handoff), &json!("14")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_review_step_whose_prefix_moved_mid_job_asks_its_session_for_the_handoff_before_a_fresh_one_opens()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let handoff = "Done: stage one. Found: the fixture lacks the field. Left: stage two, in tests/area.rs.";

  // The job's last send answered on the road its next send takes, but under a command whose prefix has moved
  // since: the role's prompt, its tools or its thinking changed mid-job.
  job_on(&scratch, home.path(), 15, 150, "# item 150\n\nDo the work.").await;

  let road = agency_server::road::for_job(
    &ground,
    Some("worker"),
    Some("helper"),
    None,
    &[],
    Some("harness"),
    agency_server::control::claude_accounts::Carrying::Own(crate::support::grounds::SEED_OWNER),
    &agency_server::role_agents::Taker::of_account(None),
  )
  .await
  .unwrap();
  let (taken, _) = road.going().expect("a road");
  let left = Resumed {
    account: None,
    provider: taken.provider.clone(),
    model: taken.model.clone(),
    session: "left-1".to_owned(),
    effort: None,
    prefix: Some("the prefix it was opened under".to_owned()),
  };
  let sessions = StandIn::answering(&[(handoff, "left-1"), ("Stage two is done.", "fresh-1")]);

  *sessions.prefix.lock().unwrap() = Some("the prefix every command stands under now".to_owned());

  launched(
    &ground,
    Some(sessions.clone()),
    15,
    Some(ReviewSend {
      words: "Do stage two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  // The send named its session and was put back before anything went in; the session it leaves is then asked for
  // its handoff, resumed by its id, and the send goes out on a fresh session opening on that handoff.
  let sends = sessions.sends();

  assert_eq!(sends.len(), 3, "{sends:?}");
  assert_eq!(sends[0].1.as_deref(), Some("left-1"), "the send first names the job's own session");
  assert_eq!(
    (sends[1].1.as_deref(), sends[1].2.as_str()),
    (Some("left-1"), JOB_HANDOFF.instruction.as_str())
  );
  assert_eq!(sends[2].1, None, "the send then opens a fresh session");
  assert!(
    sends[2].2.starts_with("# item 150\n\n## The last session's handoff\n"),
    "{}",
    sends[2].2
  );
  assert!(
    sends[2].2.find(handoff).unwrap() < sends[2].2.find("Do stage two now.").unwrap(),
    "{}",
    sends[2].2
  );

  // The handoff stands on the item before the fresh send went out, written by the session itself.
  let notes = peers.lock().unwrap().notes.get(&150).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(
    (notes[0]["text"].as_str(), &notes[0]["labels"]["source"]),
    (Some(handoff), &json!("session"))
  );

  // The session the fresh send answered on is kept with the prefix it went out under.
  let row = store::one(scratch.db(), r#"SELECT "review_session" FROM "jobs" WHERE "id" = 15"#, vec![])
    .await
    .unwrap()
    .expect("the job's row");
  let kept: Value = serde_json::from_str(&row.try_get::<String>("", "review_session").unwrap()).unwrap();

  assert_eq!(kept["session"], "fresh-1");
  assert_eq!(kept["prefix"], "the prefix every command stands under now");
}

// A job at the second part of its work: four stages, the second part's implementation the one under way, the
// parts naming `repositories`, and the seat the first part took named `earlier`, with the second part's own stage
// holding a seat already where `reworked` says its first send went out.
async fn parted_job(
  scratch: &Scratch,
  home: &std::path::Path,
  id: i64,
  repositories: &[&str],
  earlier: &str,
  reworked: bool,
) {
  job_on(scratch, home, id, id * 10, "# item\n\nDo the work.").await;
  at_second_part(scratch, id, repositories, earlier, reworked).await;
}

// The job's row moved to the second part's implementation, as `parted_job` describes it.
async fn at_second_part(scratch: &Scratch, id: i64, repositories: &[&str], earlier: &str, reworked: bool) {
  let mut taken = json!({ "2": { "role": "worker", "agent": earlier, "provider": null, "model": null } });

  if reworked {
    taken["3"] = json!({ "role": "worker", "agent": "worker-01", "provider": null, "model": null });
  }

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_stages" = $2, "review_stage" = 3,
           "review_parts" = '["Part one","Part two"]', "review_part_repositories" = $3,
           "review_finding" = 'The investigation found the guard in area.rs.', "stage_taken" = $4
         WHERE "id" = $1"#,
      vec![
        id.into(),
        json!(["Investigate", "Part one", "Part two", "Verify"]).to_string().into(),
        (!repositories.is_empty()).then(|| json!(repositories).to_string()).into(),
        taken.to_string().into(),
      ],
    )
    .await;
}

// The session the job's first part left, on the road the job's next send takes.
async fn left_on_the_road(ground: &agency_server::places::Ground, session: &str) -> Resumed {
  let road = agency_server::road::for_job(
    ground,
    Some("worker"),
    Some("helper"),
    None,
    &[],
    Some("harness"),
    agency_server::control::claude_accounts::Carrying::Own(crate::support::grounds::SEED_OWNER),
    &agency_server::role_agents::Taker::of_account(None),
  )
  .await
  .unwrap();
  let (taken, _) = road.going().expect("a road");

  Resumed {
    account: None,
    provider: taken.provider.clone(),
    model: taken.model.clone(),
    session: session.to_owned(),
    effort: None,
    prefix: None,
  }
}

// What the second part's send did, given the parts' repositories, the seat the first part took, whether the part
// had sent already, and the session it was handed: the sends the backend saw and the notes the item holds.
async fn second_part_sent(
  id: i64,
  repositories: &[&str],
  earlier: &str,
  reworked: bool,
) -> (Vec<(String, Option<String>, String)>, Vec<Value>) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let handoff = "Done: part one. Left: part two.";

  parted_job(&scratch, home.path(), id, repositories, earlier, reworked).await;

  let left = left_on_the_road(&ground, "left-1").await;
  let sessions = StandIn::answering(&[(handoff, "left-1"), ("Part two is done.", "next-1")]);

  launched(
    &ground,
    Some(sessions.clone()),
    id,
    Some(ReviewSend {
      words: "Do part two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  let notes = peers.lock().unwrap().notes.get(&(id * 10)).cloned().unwrap_or_default();

  (sessions.sends(), notes)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_the_same_repository_goes_on_in_the_session_before_it_and_asks_no_handoff() {
  let (sends, notes) = second_part_sent(21, &["area", "area"], "worker-01", false).await;

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!(sends[0].1.as_deref(), Some("left-1"));
  assert_eq!(sends[0].2, "Do part two now.");
  assert!(notes.is_empty(), "{notes:?}");

  // Parts that name no repository are taken for the same target.
  let (sends, _) = second_part_sent(22, &[], "worker-01", false).await;

  assert_eq!((sends.len(), sends[0].1.as_deref()), (1, Some("left-1")), "{sends:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_part_opens_a_new_session_on_a_handoff_and_a_rework_goes_on_in_its_own() {
  for (case, id, repositories, earlier, reworked) in [
    ("another repository", 23, ["area", "other"], "worker-01", false),
    ("another seat, same repository", 24, ["area", "area"], "worker-02", false),
    ("a rework inside a part", 25, ["area", "other"], "worker-02", true),
  ] {
    let (sends, notes) = second_part_sent(id, &repositories, earlier, reworked).await;

    if reworked {
      assert_eq!(sends.len(), 1, "{case}: {sends:?}");
      assert_eq!(sends[0].1.as_deref(), Some("left-1"), "{case}");
      assert!(notes.is_empty(), "{case}: {notes:?}");
      continue;
    }

    assert_eq!(sends.len(), 2, "{case}: {sends:?}");
    assert_eq!(
      (sends[0].1.as_deref(), sends[0].2.as_str()),
      (Some("left-1"), JOB_HANDOFF.instruction.as_str()),
      "{case}"
    );
    assert_eq!(sends[1].1, None, "{case}: the part opens a session of its own");
    assert!(sends[1].2.contains("Done: part one. Left: part two."), "{case}: {}", sends[1].2);
    assert!(
      sends[1].2.contains("The investigation found the guard in area.rs."),
      "{case}: the new session is given the plan the words of a continued session leave out: {}",
      sends[1].2
    );
    assert!(sends[1].2.contains("Do part two now."), "{case}: {}", sends[1].2);
    assert_eq!(notes.len(), 1, "{case}: {notes:?}");
    assert_eq!(notes[0]["labels"]["source"], "session", "{case}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_with_no_session_before_it_opens_on_the_handoff_the_run_log_composes_and_notes_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-26".to_owned(),
    chat_id: None,
    job_id: Some(26),
  });

  log.write(scratch.db(), said("text", "Part one: the parser reads the new field.")).await;
  parted_job(&scratch, home.path(), 26, &["area", "area"], "worker-01", false).await;

  let sessions = StandIn::answering(&[("Part two is done.", "fresh-2")]);

  launched(
    &ground,
    Some(sessions.clone()),
    26,
    Some(ReviewSend {
      words: "# item 260\n\nDo part two now.".to_owned(),
      resume: None,
      fresh: true,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!(sends[0].1, None);
  assert!(
    sends[0].2.starts_with("# item 260\n\n## The last session's handoff\n"),
    "{}",
    sends[0].2
  );
  assert!(sends[0].2.contains("Part one: the parser reads the new field."), "{}", sends[0].2);
  assert!(sends[0].2.contains("Do part two now."), "{}", sends[0].2);

  let notes = peers.lock().unwrap().notes.get(&260).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(notes[0]["labels"]["source"], "log");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_part_whose_model_changed_opens_on_the_handoff_the_plan_and_its_own_words() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let handoff = "Done: part one. Left: part two.";

  parted_job(&scratch, home.path(), 27, &["area", "area"], "worker-01", false).await;

  let left = Resumed {
    account: None,
    provider: "claude-code".to_owned(),
    model: "claude-sonnet-5".to_owned(),
    session: "left-1".to_owned(),
    effort: None,
    prefix: None,
  };
  let sessions = StandIn::answering(&[(handoff, "left-1"), ("Part two is done.", "next-1")]);

  launched(
    &ground,
    Some(sessions.clone()),
    27,
    Some(ReviewSend {
      words: "Do part two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  let sends = sessions.sends();

  assert_eq!(sends.len(), 2, "{sends:?}");
  assert_eq!(sends[1].1, None);

  let first = |needle: &str| sends[1].2.find(needle).unwrap_or_else(|| panic!("{needle}: {}", sends[1].2));

  assert!(first(handoff) < first("The investigation found the guard in area.rs."));
  assert!(first("The investigation found the guard in area.rs.") < first("Do part two now."));
  assert_eq!(peers.lock().unwrap().notes.get(&270).map(Vec::len), Some(1));
}

// The first stage's end writes its report as the plan's finding too, so a job at its second stage holds one text
// in both; the handoff tells it once.
#[tokio::test]
async fn a_finding_that_is_the_report_again_is_told_once() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let stages = ["Investigate", "Part 1, implementation", "Part 1, verification"];

  job_row(&scratch, 9, "helper", &home.path().join("nowhere").to_string_lossy(), &stages, 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "report" = 'The plan: change the reader first.',
           "review_finding" = E'The plan: change the reader first.\n' WHERE "id" = 9"#,
      vec![],
    )
    .await;

  let text = from_log(&ground, 9, &JOB_HANDOFF.why.failed).await.text;

  assert_eq!(text.matches("The plan: change the reader first.").count(), 1, "{text}");
  assert!(
    text.contains("### Its last report") && !text.contains("### What its plan settled"),
    "{text}"
  );
}

// A job that holds a second checkout lent to it does not have the first one's commits fill the part: each
// checkout names its repository and branch, and the report after them stands whole.
#[tokio::test]
async fn a_job_holding_several_checkouts_leaves_each_one_named_and_its_report_whole() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let own = checkout_ahead(home.path(), "helper");
  let lent = checkout_ahead(home.path(), "lender");
  let stages = ["Investigate", "Part 1, implementation", "Part 1, verification"];
  let report = format!("Part 1 is written. {}", "It reads the field in each place. ".repeat(20));

  for (base, worker) in [(&own, "helper"), (&lent, "lender")] {
    for number in 0..8 {
      let name = format!("extra_{number}.rs");

      std::fs::write(home.path().join(worker).join(&name), "more\n").unwrap();
      git(&["-C", base, "add", &name]);
      git(&[
        "-C",
        base,
        "commit",
        "-q",
        "-m",
        &format!("{worker} commit {number}: {}", "x".repeat(90)),
      ]);
    }
  }

  job_row(&scratch, 10, "helper", &own, &stages, 2).await;
  repository(scratch.db(), "lender", &lent, &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (90, 43, 'job:10', 'lender', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "report" = $1 WHERE "id" = 10"#, vec![report.clone().into()])
    .await;

  let text = from_log(&ground, 10, &JOB_HANDOFF.why.failed).await.text;
  let left = text
    .split("### What it left in its checkouts")
    .nth(1)
    .and_then(|rest| rest.split("###").next())
    .unwrap_or_else(|| panic!("{text}"));

  assert!(
    text.contains("helper, branch work/42") && text.contains("lender, branch work/42"),
    "{text}"
  );
  assert!(left.contains("lender commit 7"), "the lent checkout names a commit too: {text}");
  assert!(
    left.chars().count() < JOB_HANDOFF.log.left_chars + 200,
    "{} characters",
    left.chars().count()
  );
  assert!(text.contains(report.trim()), "the report stands whole: {text}");
}

// A second part's first send, or a rework of it, on the registration of `standing_on_registered` (window 200,000,
// answer ceiling 8,000, the road entry naming `entry_ceiling` where given), where the part before left a session
// holding `held` tokens: the sends the backend saw.
async fn part_sent_on_registered(
  id: i64,
  held: i64,
  entry_ceiling: Option<i64>,
  reworked: bool,
) -> Vec<(String, Option<String>, String)> {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;

  standing_on_registered(&scratch, home.path(), id, id * 10).await;

  if let Some(ceiling) = entry_ceiling {
    scratch
      .run(
        r#"UPDATE "role_agents" SET "answer_tokens" = $1 WHERE "name" = 'worker-01'"#,
        vec![ceiling.into()],
      )
      .await;
  }

  at_second_part(&scratch, id, &["area", "area"], "worker-01", reworked).await;
  scratch
    .run(
      r#"INSERT INTO "runs" ("id", "agent", "work_unit", "depth", "started_at", "context_tokens")
         VALUES (900, 'worker', $2, 0, 1, $1)"#,
      vec![held.into(), format!("job-{id}").into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "run_id" = 900 WHERE "id" = $1"#, vec![id.into()])
    .await;

  let left = Resumed {
    account: None,
    provider: "registered".to_owned(),
    model: TAKEN.to_owned(),
    session: "left-1".to_owned(),
    effort: Some("high".to_owned()),
    prefix: None,
  };
  let sessions = StandIn::answering(&[("Done: part one.", "left-1"), ("Part two is done.", "next-1")]);

  launched(
    &ground,
    Some(sessions.clone()),
    id,
    Some(ReviewSend {
      words: "Do part two now.".to_owned(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");

  sessions.answers.lock().unwrap().clear();

  let asked: Vec<Option<u64>> = sessions
    .sent
    .lock()
    .unwrap()
    .iter()
    .filter(|send| send.prompt == JOB_HANDOFF.instruction)
    .map(|send| send.context.work.as_ref().and_then(|work| work.mapping.answer_tokens))
    .collect();

  let mut sends = sessions.sends();

  if let Some(ceiling) = asked.first() {
    sends[0].2 = format!("{} [answer_tokens {ceiling:?}]", sends[0].2);
  }

  sends
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_leaves_its_session_only_where_it_holds_more_than_its_share_of_the_room_and_is_no_rework() {
  for (case, job, held, rework, leaves) in [
    ("more than its share", 61, 150_000, false, true),
    ("less than its share", 63, 100_000, false, false),
    ("a rework inside the part", 64, 150_000, true, false),
    ("a size not known", 67, 0, false, false),
  ] {
    let sends = part_sent_on_registered(job, held, None, rework).await;

    if !leaves {
      assert_eq!(sends.len(), 1, "{case}: {sends:?}");
      assert_eq!(sends[0].1.as_deref(), Some("left-1"), "{case}");
      assert_eq!(sends[0].2, "Do part two now.", "{case}");
      continue;
    }

    assert_eq!(sends.len(), 2, "{case}: {sends:?}");
    assert_eq!(sends[0].1.as_deref(), Some("left-1"), "{case}");
    assert!(sends[0].2.starts_with(&JOB_HANDOFF.instruction), "{case}: {}", sends[0].2);
    assert_eq!(sends[1].1, None, "{case}: the part opens a session of its own");
    assert!(sends[1].2.contains("Done: part one."), "{case}: {}", sends[1].2);
    assert!(sends[1].2.contains("Do part two now."), "{case}: {}", sends[1].2);
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_handoff_ask_of_a_full_session_is_answered_in_the_ceiling_the_policy_names_or_the_model_s_below_it()
 {
  let sends = part_sent_on_registered(62, 150_000, None, false).await;

  assert!(
    sends[0].2.ends_with("[answer_tokens Some(8000)]"),
    "the model's own ceiling is the lesser: {}",
    sends[0].2
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_room_a_part_leaves_is_the_window_less_the_ceiling_its_road_entry_names_else_the_model_s() {
  let at_model = part_sent_on_registered(65, 140_000, None, false).await;

  assert_eq!(at_model.len(), 1, "{at_model:?}");

  let at_entry = part_sent_on_registered(66, 140_000, Some(40_000), false).await;

  assert_eq!(at_entry.len(), 2, "{at_entry:?}");
  assert_eq!(at_entry[1].1, None);
}

const REFUSED_FOR_SIZE: &str = "prompt of 397005 tokens plus an output limit of 128000 tokens exceeds this server's \
                                context of 524288 tokens";

// The second part's send, where the sends listed in `failing` end as failed (`None` answers), given the session
// the part before left, if any: the sends the backend saw, the job's end, the notes the item holds and the words
// the job keeps.
async fn second_part_refused(
  id: i64,
  said: Option<&str>,
  left: bool,
  failing: Vec<Option<&str>>,
  answers: &[(&str, &str)],
) -> (Vec<(String, Option<String>, String)>, Option<String>, Vec<Value>, Option<String>) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;

  parted_job(&scratch, home.path(), id, &["area", "area"], "worker-01", false).await;

  let left = match left {
    true => Some(left_on_the_road(&ground, "left-1").await),
    false => None,
  };

  if let Some(words) = said {
    let job = agency_jobs::job_words::named(scratch.db(), id).await.unwrap().unwrap();

    agency_jobs::job_words::say(
      scratch.db(),
      &agency_server::peers::gate::NoGate,
      &job,
      words,
      "owner",
      None,
    )
    .await
    .unwrap();
  }

  let sessions = StandIn::answering(answers);

  sessions
    .failing
    .lock()
    .unwrap()
    .extend(failing.into_iter().map(|words| words.map(str::to_owned)));

  let ended = launched(
    &ground,
    Some(sessions.clone()),
    id,
    Some(ReviewSend {
      words: "Do part two now.".to_owned(),
      resume: left,
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send's end");
  let notes = peers.lock().unwrap().notes.get(&(id * 10)).cloned().unwrap_or_default();
  let row = store::one(
    scratch.db(),
    r#"SELECT "owed_words", "review_session" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .unwrap()
  .unwrap();

  (
    sessions.sends(),
    ended.1,
    notes,
    row.try_get::<Option<String>>("", "review_session").unwrap(),
  )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_refused_for_the_size_of_its_session_asks_it_for_its_handoff_and_goes_on_in_a_new_session() {
  let (sends, outcome, notes, _) = second_part_refused(
    71,
    None,
    true,
    vec![Some(REFUSED_FOR_SIZE)],
    &[("Done: part one. Left: part two.", "left-1"), ("Part two is done.", "next-1")],
  )
  .await;

  assert_eq!(sends.len(), 3, "{sends:?}");
  assert_eq!((sends[0].1.as_deref(), sends[0].2.as_str()), (Some("left-1"), "Do part two now."));
  assert_eq!(
    (sends[1].1.as_deref(), sends[1].2.as_str()),
    (Some("left-1"), JOB_HANDOFF.instruction.as_str()),
    "the session the send was refused on is asked for its handoff"
  );
  assert_eq!(sends[2].1, None, "the send goes on in a new session");
  assert!(sends[2].2.contains("Done: part one. Left: part two."), "{}", sends[2].2);
  assert!(sends[2].2.contains("The investigation found the guard in area.rs."), "{}", sends[2].2);
  assert!(sends[2].2.contains("Do part two now."), "{}", sends[2].2);
  assert_eq!(sends[2].2.matches("Done: part one.").count(), 1, "no handoff stands on another");
  assert_eq!(
    notes.len(),
    2,
    "the job's own opening note, then the handoff the refused session wrote: {notes:?}"
  );
  assert_eq!(notes[1]["labels"]["source"], "session");
  assert_ne!(outcome.as_deref(), Some("failed"), "the job answers");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_refused_for_size_on_a_fresh_session_goes_on_in_a_new_one_opened_on_the_log_s_handoff() {
  let (sends, outcome, notes, _) =
    second_part_refused(72, None, false, vec![Some(REFUSED_FOR_SIZE)], &[("Part two is done.", "next-1")])
      .await;

  assert_eq!(sends.len(), 2, "{sends:?}");
  assert_eq!((sends[0].1.as_deref(), sends[1].1.as_deref()), (None, None));
  assert!(sends[1].2.contains(&JOB_HANDOFF.why.context_full), "{}", sends[1].2);
  assert!(sends[1].2.contains("Do part two now."), "{}", sends[1].2);
  assert_eq!(notes.len(), 2, "{notes:?}");
  assert!(notes[1]["text"].as_str().unwrap().contains(&JOB_HANDOFF.why.context_full), "{notes:?}");
  assert_ne!(outcome.as_deref(), Some("failed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_new_sessions_are_all_refused_for_size_fails_after_the_most_the_policy_names() {
  let refusals = vec![Some(REFUSED_FOR_SIZE); JOB_HANDOFF.full_sessions_most + 2];
  let (sends, outcome, _, _) = second_part_refused(73, None, false, refusals, &[]).await;

  assert_eq!(sends.len(), 1 + JOB_HANDOFF.full_sessions_most, "{sends:?}");
  assert_eq!(outcome.as_deref(), Some("failed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_refused_for_a_malformed_request_still_fails_at_once() {
  let (sends, outcome, notes, _) = second_part_refused(
    74,
    None,
    true,
    vec![Some("API Error: 400 the request is malformed")],
    &[("Done: part one.", "left-1")],
  )
  .await;

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert_eq!(notes.len(), 1, "no handoff is asked for: {notes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_word_kept_for_the_job_reaches_the_new_session_its_refused_send_was_followed_by() {
  let (sends, outcome, _, _) = second_part_refused(
    75,
    Some("Also check the other branch."),
    true,
    vec![Some(REFUSED_FOR_SIZE)],
    &[("Done: part one.", "left-1"), ("Part two is done.", "next-1")],
  )
  .await;

  assert_eq!(sends.len(), 3, "{sends:?}");
  assert!(sends[0].2.contains("Also check the other branch."), "{}", sends[0].2);
  assert!(sends[2].2.contains("Also check the other branch."), "{}", sends[2].2);
  assert_ne!(outcome.as_deref(), Some("failed"));
}

// A session record answered two hours ago, its last request `grown` tokens beyond its first.
fn cooled_record(ground: &agency_server::places::Ground, cwd: &std::path::Path, session: &str, grown: i64) {
  let at = chrono::DateTime::from_timestamp_millis(now_ms() - 7_200_000).unwrap().to_rfc3339();
  let answer = |request: &str, tokens: i64| {
    json!({ "type": "assistant", "requestId": request, "timestamp": at, "message": {
      "model": "claude-sonnet-5", "usage": { "input_tokens": tokens } } })
  };
  let config = ClaudeCode::config_dirs(&ground.machine(), &[]).remove(0);
  let path = ClaudeCode::records_under(&config, cwd, session).remove(0);
  let lines = [answer("first", 20_000), answer("last", 20_000 + grown)];

  std::fs::create_dir_all(path.parent().unwrap()).unwrap();
  std::fs::write(path, lines.map(|line| format!("{line}\n")).concat()).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cooled_session_is_asked_for_its_handoff_only_where_it_has_not_grown_long() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let sessions = StandIn::answering(&[("Done: the whole item.", "short-1")]);

  job_on(&scratch, home.path(), 16, 160, "# item 160\n\nDo the work.").await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "session_id" = 'worker-01@apart:16' WHERE "id" = 16"#,
      vec![],
    )
    .await;

  for (session, grown) in [("long-1", 200_000), ("short-1", 1_000)] {
    scratch
      .run(
        r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = 16"#,
        vec![
          json!({ "provider": "claude-code", "model": "claude-sonnet-5", "session": session })
            .to_string()
            .into(),
        ],
      )
      .await;
    cooled_record(&ground, &home.path().join("helper"), session, grown);
    handed_over(&ground, sessions.as_ref(), "worker-01@apart:16").await;
  }

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!(sends[0].1.as_deref(), Some("short-1"));

  let notes = peers.lock().unwrap().notes.get(&160).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 2, "{notes:?}");
  assert_eq!(notes[0]["labels"]["source"], "log");
  assert!(notes[0]["text"].as_str().unwrap().contains(&JOB_HANDOFF.why.record_gone), "{notes:?}");
  assert_eq!(notes[1]["text"], "Done: the whole item.");
}
