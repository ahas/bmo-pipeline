//! A job whose pipeline forks into branches (docs/job-review.md, 「Stages」), over the graph its row names.

use agency_jobs::job_review::forget_said;
use agency_jobs::pipeline_graph::install;
use agency_server::queue::settings;
use serde_json::{Value, json};

use super::job_reviews::{call, checkout_of, front, ground_on_peers, running_at};
use crate::server::pipeline_graph::forked;
use crate::support::scratch::Scratch;

// The nodes of the fork graph, in the order a job reaches them.
const NODES: [&str; 6] =
  ["investigation", "review_a", "review_b", "join", "implementation", "verification"];

// A job on `worker` whose row names the fork graph, its two branches running, each in a run of its own.
async fn forked_job(scratch: &Scratch, worker: &str, job: i64, item: i64) {
  install(forked()).unwrap();
  running_at(scratch, worker, job, item, &NODES, 4).await;

  let node = |state: &str, run: Option<String>| {
    let part = i64::from(state != "waiting");

    json!({ "state": state, "part": part, "loops": 0, "run": run })
  };
  let branch = |key: &str| node("running", Some(format!("job-{job}-branch-{key}")));
  let nodes = json!({ "pipeline": "Fork test", "version": 1, "nodes": {
    "investigation": node("done", None),
    "review_a": branch("review_a"),
    "review_b": branch("review_b"),
    "join": node("running", None),
    "implementation": node("waiting", None),
    "verification": node("waiting", None),
  } });

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_waits" = 'branches', "review_turn" = NULL,
           "run_name" = $2, "review_nodes" = $3
         WHERE "id" = $1"#,
      vec![job.into(), format!("job-{job}").into(), nodes.to_string().into()],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_reads_its_stages_from_the_pipeline_its_nodes_name() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground).await;

  forked_job(&scratch, "worker-fk", 71, 111).await;

  let (status, job) = call(port, reqwest::Method::GET, "/jobs/71", None).await;
  let keys: Vec<Option<&str>> = job["review"]["stageSeats"]
    .as_array()
    .unwrap()
    .iter()
    .map(|seat| seat["key"].as_str())
    .collect();

  assert_eq!((status, keys), (200, NODES.map(Some).to_vec()), "{job}");
}

// The word of a branch's turn, said under the branch's run name, stands under that branch's own key and not the
// job's, and is let go with the job's words and no other job's.
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_s_word_is_kept_apart_from_the_job_s() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground).await;

  forked_job(&scratch, "worker-bw", 72, 112).await;
  checkout_of(&scratch, home.path(), "worker-bw", false, false).await;

  let say = |body: Value| call(port, reqwest::Method::POST, "/work-done", Some(body));
  let kept = async |key: &str| settings::get(scratch.db(), key).await.unwrap().is_some();

  for run in ["job-72", "job-72-branch-join", "job-72-branch-implementation", "job-73-branch-review_a"] {
    let (status, answered) = say(json!({ "runName": run })).await;

    assert_eq!((status, answered["code"].as_str()), (404, Some("no-job")), "{run}: {answered}");
  }

  let (status, answered) = say(json!({ "runName": "job-72-branch-review_a", "parts": ["a", "b"] })).await;

  assert_eq!((status, answered["code"].as_str()), (409, Some("not-investigation")), "{answered}");

  let (status, answered) = say(json!({ "runName": "job-72-branch-review_a" })).await;

  assert_eq!((status, &answered["jobId"]), (201, &json!(72)), "{answered}");
  assert!(kept("job_done:72:review_a").await);
  assert!(!kept("job_done:72").await);
  assert!(!kept("job_done:72:review_b").await);

  for key in ["job_done:72", "job_done:720:review_a"] {
    settings::set(scratch.db(), key, "{}").await.unwrap();
  }

  forget_said(scratch.db(), 72).await.unwrap();

  assert!(!kept("job_done:72:review_a").await);
  assert!(!kept("job_done:72").await);
  assert!(kept("job_done:720:review_a").await);
}
