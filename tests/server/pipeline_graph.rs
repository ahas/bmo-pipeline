//! The graph executor over the default pipeline, `AHAS Dev`, and over graphs made from it.

use agency_jobs::pipeline_graph::{
  Next, Outcome, Progress, State, check, join_ready, next, node_at, steps,
};
use policy::job_review::{Condition, Edge, JOB_REVIEW, Pipeline, Repeat};
use serde_json::json;

const SCOUT: &str = "investigation";
const CODER: &str = "implementation";
const VERIFIER: &str = "verification";
const RELEASE: &str = "release";

type Break = fn(&mut Pipeline);

fn dev() -> &'static Pipeline {
  &JOB_REVIEW.pipeline
}

// The state and run of the investigation, the implementation and the verification, in that order.
fn stands(progress: &Progress) -> [(State, usize); 3] {
  [SCOUT, CODER, VERIFIER].map(|key| (progress.nodes[key].state, progress.nodes[key].part))
}

fn always(from: &str, to: &str) -> Edge {
  Edge {
    from: from.to_owned(),
    to: to.to_owned(),
    when: Condition::Always,
    max: None,
  }
}

#[test]
fn a_stage_number_stands_at_the_node_of_its_place() {
  let plans: [&[&str]; 6] = [
    &[SCOUT],
    &[SCOUT, CODER],
    &[SCOUT, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, CODER, CODER, VERIFIER],
  ];
  let key = |stage, count| node_at(dev(), stage, count).map(|node| node.key.as_str());

  for plan in plans {
    for stage in -1..=8_i64 {
      let expected = usize::try_from(stage - 1).ok().and_then(|at| plan.get(at)).copied();

      assert_eq!(key(stage, plan.len()), expected, "stage {stage} of {}", plan.len());
    }
  }

  for stage in -1..=3 {
    assert_eq!(key(stage, 0), (stage == 1).then_some(SCOUT), "stage {stage} of no plan");
  }
}

#[test]
fn a_kept_stage_number_is_read_as_its_nodes_and_back() {
  use State::{Done, Running, Waiting};

  let cases = [
    (Some(1), 3, [(Running, 1), (Waiting, 0), (Waiting, 0)]),
    (Some(2), 3, [(Done, 1), (Running, 1), (Waiting, 0)]),
    (Some(3), 3, [(Done, 1), (Done, 1), (Running, 1)]),
    (Some(3), 5, [(Done, 1), (Running, 2), (Waiting, 0)]),
    (Some(5), 5, [(Done, 1), (Done, 3), (Running, 1)]),
    (Some(1), 1, [(Running, 1), (Waiting, 0), (Waiting, 0)]),
    (Some(2), 2, [(Done, 1), (Running, 1), (Waiting, 0)]),
    (None, 3, [(Done, 1), (Done, 1), (Done, 1)]),
    (None, 4, [(Done, 1), (Done, 2), (Done, 1)]),
  ];

  for (stage, count, expected) in cases {
    let progress = Progress::from_stage(dev(), stage, count).unwrap();

    assert_eq!(stands(&progress), expected, "stage {stage:?} of {count}");
    assert_eq!(progress.stage(dev(), count), stage, "stage {stage:?} of {count}");
  }

  for (stage, count) in [(None, 0), (Some(1), 0), (Some(0), 3), (Some(4), 3)] {
    assert_eq!(Progress::from_stage(dev(), stage, count), None, "stage {stage:?} of {count}");
  }
}

#[test]
fn kept_nodes_are_read_where_they_stand_at_the_rows_stage() {
  let mut kept = Progress::from_stage(dev(), Some(2), 3).unwrap();

  kept.nodes.get_mut(CODER).unwrap().loops = 2;

  let read = |kept: Option<&Progress>, stage| Progress::of_row(dev(), kept.cloned(), stage, 3);

  assert_eq!(read(Some(&kept), Some(2)), Some(kept.clone()));

  // A row that keeps no nodes, and one whose stage moved on without them, are read from the stage.
  for stale in [None, Some(&kept)] {
    assert_eq!(read(stale, Some(3)), Progress::from_stage(dev(), Some(3), 3));
    assert_eq!(read(stale, None), Progress::from_stage(dev(), None, 3));
  }
}

#[test]
fn a_job_of_two_parts_runs_each_and_goes_back_on_a_failed_verdict() {
  let mut progress = Progress::from_stage(dev(), Some(1), 4).unwrap();
  let mut on = |outcome| {
    let went = next(dev(), &mut progress, 4, outcome);

    (went, progress.clone())
  };

  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 2 });
  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 3 });
  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 4 });

  let (went, back) = on(Outcome::Fail);

  assert_eq!(went, Next::Loop { stage: 3 });
  assert_eq!(
    serde_json::to_value(&back).unwrap(),
    json!({ "pipeline": "AHAS Dev", "version": 1, "nodes": {
      "investigation": { "state": "done", "part": 1, "loops": 0 },
      "implementation": { "state": "running", "part": 2, "loops": 0 },
      "verification": { "state": "failed", "part": 1, "loops": 1 },
    } })
  );

  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 4 });

  let (went, ended) = on(Outcome::Pass);

  assert_eq!(went, Next::End);
  assert_eq!(stands(&ended), [(State::Done, 1), (State::Done, 2), (State::Done, 1)]);
  assert_eq!(ended.nodes[VERIFIER].loops, 1);
  assert_eq!(ended.stage(dev(), 4), None);
}

#[test]
fn a_failed_verdict_stops_at_the_most_of_its_edge() {
  let verifying = Progress::from_stage(dev(), Some(3), 3).unwrap();
  let failed = |loops| {
    let mut progress = verifying.clone();

    progress.nodes.get_mut(VERIFIER).unwrap().loops = loops;

    let went = next(dev(), &mut progress, 3, Outcome::Fail);

    (went, progress)
  };

  let (went, back) = failed(8);

  assert_eq!(went, Next::Loop { stage: 2 });
  assert_eq!(back.nodes[VERIFIER].loops, 9);

  let (went, stood) = failed(9);

  assert_eq!(went, Next::Bounded);
  assert_eq!(stood.nodes[VERIFIER].loops, 9);
  assert_eq!(stands(&stood), stands(&verifying));
}

// The implementation and a check of two loops at most, with a node its pass leads on to.
fn checked_then_released() -> Pipeline {
  let mut pipeline = dev().clone();
  let mut release = pipeline.find(CODER).unwrap().clone();

  release.key = RELEASE.to_owned();
  release.repeat = None;
  pipeline.node.push(release);
  pipeline
    .edge
    .iter_mut()
    .filter(|edge| edge.when == Condition::Fail)
    .for_each(|edge| edge.max = Some(2));
  pipeline.edge.push(Edge {
    from: VERIFIER.to_owned(),
    to: RELEASE.to_owned(),
    when: Condition::Pass,
    max: None,
  });

  pipeline
}

#[test]
fn a_loop_runs_to_the_most_of_its_edge_and_stops() {
  let graph = checked_then_released();
  let mut progress = Progress::from_stage(&graph, Some(3), 4).unwrap();
  let mut on = |outcome| next(&graph, &mut progress, 4, outcome);

  for _ in 0..2 {
    assert_eq!(on(Outcome::Fail), Next::Loop { stage: 2 });
    assert_eq!(on(Outcome::Done), Next::Run { stage: 3 });
  }

  assert_eq!(on(Outcome::Fail), Next::Bounded);
  assert_eq!(progress.stage(&graph, 4), Some(3));
  assert_eq!(progress.nodes[VERIFIER].loops, 2);
}

#[test]
fn a_passed_check_leaves_its_loop_along_the_pass_edge() {
  let graph = checked_then_released();

  assert_eq!(check(&graph), Ok(()));

  let mut progress = Progress::from_stage(&graph, Some(3), 4).unwrap();
  let mut on = |outcome| next(&graph, &mut progress, 4, outcome);

  assert_eq!(on(Outcome::Fail), Next::Loop { stage: 2 });
  assert_eq!(on(Outcome::Done), Next::Run { stage: 3 });
  assert_eq!(on(Outcome::Pass), Next::Run { stage: 4 });
  assert_eq!((progress.nodes[VERIFIER].state, progress.nodes[VERIFIER].loops), (State::Done, 1));
  assert_eq!(progress.nodes[RELEASE].state, State::Running);
}

#[test]
fn a_repeated_node_is_written_once_for_each_part() {
  let fixed: Vec<String> = dev().node.iter().map(|node| node.instruction.clone()).collect();
  let parts = ["the store".to_owned(), "the screen".to_owned()];

  assert_eq!(steps(dev(), &[]), fixed);
  assert_eq!(steps(dev(), &parts[..1]), fixed);

  let divided = steps(dev(), &parts);

  assert_eq!(divided.len(), 4);
  assert_eq!((&divided[0], &divided[3]), (&fixed[0], &fixed[2]));
  assert!(divided[1].contains("the store") && divided[2].contains("the screen"), "{divided:?}");
}

#[test]
fn edges_that_lead_on_at_once_are_answered_together_and_a_join_waits_for_all() {
  let mut forked = dev().clone();

  forked.edge.push(always(SCOUT, VERIFIER));

  let mut progress = Progress::from_stage(&forked, Some(1), 3).unwrap();
  let before = progress.clone();

  assert_eq!(
    next(&forked, &mut progress, 3, Outcome::Done),
    Next::Branches(vec![CODER.to_owned(), VERIFIER.to_owned()])
  );
  assert_eq!(progress, before);

  progress.nodes.get_mut(SCOUT).unwrap().state = State::Done;

  assert!(!join_ready(&forked, &progress, VERIFIER));

  progress.nodes.get_mut(CODER).unwrap().state = State::Done;

  assert!(join_ready(&forked, &progress, VERIFIER));
}

#[test]
fn the_default_pipeline_can_be_run_and_a_broken_one_is_refused() {
  assert_eq!(check(dev()), Ok(()));

  let broken: [(&str, Break); 5] = [
    ("two starts", |pipeline| pipeline.edge.retain(|edge| edge.from != SCOUT)),
    ("an edge to no node", |pipeline| pipeline.edge.push(always(SCOUT, "nowhere"))),
    ("a fail edge with no most", |pipeline| {
      pipeline.edge.iter_mut().for_each(|edge| edge.max = None)
    }),
    ("two fail edges from one node", |pipeline| {
      pipeline.edge.push(Edge {
        from: VERIFIER.to_owned(),
        to: SCOUT.to_owned(),
        when: Condition::Fail,
        max: Some(1),
      });
    }),
    ("a repeated check", |pipeline| {
      pipeline.node.iter_mut().for_each(|node| node.repeat = Some(Repeat::Parts));
    }),
  ];

  for (what, breaks) in broken {
    let mut pipeline = dev().clone();

    breaks(&mut pipeline);

    assert!(check(&pipeline).is_err(), "{what}");
  }
}
