//! The graph a job runs in (docs/job-review.md, 「Stages」): the line its nodes stand in, where each node stands,
//! and which node comes after one that ended. A job's stage number is a place on that line, counted from 1.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_review::{Condition, Edge, JOB_REVIEW, Node, NodeKind, Pipeline, Repeat};
use serde::{Deserialize, Serialize};

/// One place on the line: the node standing there, and which of that node's runs it is, counted from 1.
#[derive(Clone, Copy)]
pub struct Slot<'a> {
  pub node: &'a Node,
  pub part: usize,
}

/// The places of a plan of `count` stages. A repeated node takes the places the other nodes leave it, one at
/// least, and a plan shorter than the line ends where its count does.
pub fn layout(pipeline: &Pipeline, count: usize) -> Vec<Slot<'_>> {
  let line = line(pipeline);
  let repeats = count.saturating_sub(line.len().saturating_sub(1)).max(1);

  line
    .into_iter()
    .flat_map(|node| {
      let runs = if node.repeat.is_some() { repeats } else { 1 };

      (1..=runs).map(move |part| Slot { node, part })
    })
    .take(count)
    .collect()
}

/// The node at stage `stage` of a plan of `count` stages; none for a number no stage stands at. A job that keeps
/// no plan has its first stage all the same.
pub fn node_at(pipeline: &Pipeline, stage: i64, count: usize) -> Option<&Node> {
  let at = usize::try_from(stage).ok()?.checked_sub(1)?;

  layout(pipeline, count.max(1)).get(at).map(|slot| slot.node)
}

/// The words of each stage of a job whose investigation named `parts`: one for each node, and for a node repeated
/// by parts one for each part where there are two or more.
pub fn steps(pipeline: &Pipeline, parts: &[String]) -> Vec<String> {
  let count = parts.len().to_string();
  let part_step = |(at, part): (usize, &String)| {
    let index = (at + 1).to_string();
    let fills = [("index", index.as_str()), ("count", count.as_str()), ("part", part.as_str())];

    fill_marks(&JOB_REVIEW.part_work, &fills)
  };

  line(pipeline)
    .into_iter()
    .flat_map(|node| match node.repeat {
      Some(Repeat::Parts) if parts.len() > 1 => parts.iter().enumerate().map(part_step).collect(),
      _ => vec![node.instruction.clone()],
    })
    .collect()
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
  #[default]
  Waiting,
  Running,
  Done,
  Failed,
}

/// Where one node stands: its state, which of its runs that is of, none while it waits, and how many times its
/// `fail` edge was taken.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NodeProgress {
  pub state: State,
  pub part: usize,
  pub loops: i64,
}

/// Where each node of a job's pipeline stands, as the job's row keeps it in `review_nodes`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
  pub pipeline: String,
  pub version: i64,
  pub nodes: BTreeMap<String, NodeProgress>,
}

impl Progress {
  /// The nodes of a job that keeps `stage` of a plan of `count` stages, no stage being a plan run through. None
  /// for a job that keeps no plan, or a number no stage of its plan stands at.
  pub fn from_stage(pipeline: &Pipeline, stage: Option<i64>, count: usize) -> Option<Self> {
    if count == 0 {
      return None;
    }

    let slots = layout(pipeline, count);
    let under_way = match stage {
      Some(stage) => {
        let at = usize::try_from(stage).ok()?.checked_sub(1)?;

        Some((at, *slots.get(at)?))
      }
      None => None,
    };
    let nodes = pipeline
      .node
      .iter()
      .map(|node| {
        let runs = |slots: &[Slot]| slots.iter().filter(|slot| slot.node.key == node.key).count();
        let (state, part) = match under_way {
          None => (State::Done, runs(&slots).max(1)),
          Some((_, slot)) if slot.node.key == node.key => (State::Running, slot.part),
          Some((at, _)) if runs(&slots[..at]) > 0 => (State::Done, runs(&slots)),
          Some(_) => (State::Waiting, 0),
        };

        (
          node.key.clone(),
          NodeProgress {
            state,
            part,
            loops: 0,
          },
        )
      })
      .collect();

    Some(Self {
      pipeline: pipeline.name.clone(),
      version: pipeline.version,
      nodes,
    })
  }

  /// The nodes of a job whose row keeps `kept` beside `stage`: the kept ones where their running node stands at that
  /// stage, else those read from the stage, for a row that keeps no nodes or nodes of another stage.
  pub fn of_row(pipeline: &Pipeline, kept: Option<Self>, stage: Option<i64>, count: usize) -> Option<Self> {
    match kept {
      Some(kept) if kept.stage(pipeline, count) == stage => Some(kept),
      _ => Self::from_stage(pipeline, stage, count),
    }
  }

  /// Takes each node's count of loops from `kept`, the nodes of a job this one took up again.
  pub fn keep_loops(&mut self, kept: &Progress) {
    for (key, at) in &mut self.nodes {
      at.loops = kept.nodes.get(key).map_or(at.loops, |kept| kept.loops);
    }
  }

  /// The stage number of the running node in a plan of `count` stages; none where no node runs.
  pub fn stage(&self, pipeline: &Pipeline, count: usize) -> Option<i64> {
    self.running(&layout(pipeline, count)).map(number)
  }

  fn running(&self, slots: &[Slot]) -> Option<usize> {
    slots.iter().position(|slot| {
      self
        .nodes
        .get(&slot.node.key)
        .is_some_and(|at| at.state == State::Running && at.part == slot.part)
    })
  }

  fn put(&mut self, slot: Slot, state: State) -> &mut NodeProgress {
    let at = self.nodes.entry(slot.node.key.clone()).or_default();

    at.state = state;
    at.part = slot.part;
    at
  }
}

/// How the running node ended: its step done, or its verdict on the work before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
  Done,
  Pass,
  Fail,
}

impl Outcome {
  fn goes(self, when: Condition) -> bool {
    match self {
      Self::Done | Self::Pass => matches!(when, Condition::Always | Condition::Pass),
      Self::Fail => when == Condition::Fail,
    }
  }
}

/// Where a job goes once its running node ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
  /// Stage `stage` goes out.
  Run { stage: i64 },
  /// The work goes back along a `fail` edge to stage `stage`.
  Loop { stage: i64 },
  /// The work cannot go back once more: the running node's `fail` edge was taken its most, or it has none.
  Bounded,
  /// No stage stands behind the one that ended.
  End,
  /// Several edges lead on at once, to these nodes, which no job runs yet.
  Branches(Vec<String>),
}

/// Moves `progress` on from its running node, which ended as `outcome` says, in a plan of `count` stages.
/// `Bounded` and `Branches` leave it as it stood.
pub fn next(pipeline: &Pipeline, progress: &mut Progress, count: usize, outcome: Outcome) -> Next {
  let slots = layout(pipeline, count);
  let Some(at) = progress.running(&slots) else {
    return Next::End;
  };
  let ran = slots[at];

  if outcome != Outcome::Fail
    && let Some(&part) = slots.get(at + 1).filter(|slot| slot.node.key == ran.node.key)
  {
    progress.put(part, State::Running);

    return Next::Run {
      stage: number(at + 1),
    };
  }

  let edges: Vec<&Edge> = pipeline
    .edge
    .iter()
    .filter(|edge| edge.from == ran.node.key && outcome.goes(edge.when))
    .collect();

  if edges.len() > 1 {
    return Next::Branches(edges.iter().map(|edge| edge.to.clone()).collect());
  }

  let edge = edges.first();

  if outcome == Outcome::Fail {
    // Back to the last run of the node the edge leads to.
    let taken = progress.nodes[&ran.node.key].loops;
    let back = edge
      .filter(|edge| edge.max.is_some_and(|max| taken < max))
      .and_then(|edge| slots.iter().rposition(|slot| slot.node.key == edge.to));
    let Some(back) = back else {
      return Next::Bounded;
    };

    progress.put(ran, State::Failed).loops += 1;
    progress.put(slots[back], State::Running);

    return Next::Loop {
      stage: number(back),
    };
  }

  progress.put(ran, State::Done);

  match edge.and_then(|edge| slots.iter().position(|slot| slot.node.key == edge.to)) {
    Some(on) => {
      progress.put(slots[on], State::Running);

      Next::Run { stage: number(on) }
    }
    None => Next::End,
  }
}

/// Whether every node an `always` or `pass` edge leads from into `key` is done, as a join waits for.
pub fn join_ready(pipeline: &Pipeline, progress: &Progress, key: &str) -> bool {
  into(pipeline, key).all(|edge| progress.nodes.get(&edge.from).is_some_and(|at| at.state == State::Done))
}

/// Why `pipeline` cannot be run, where it cannot.
pub fn check(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;
  let starts = pipeline.node.iter().filter(|node| into(pipeline, &node.key).next().is_none()).count();

  if starts != 1 {
    return Err(format!("pipeline {name} has {starts} nodes it could start at, not one"));
  }

  for edge in &pipeline.edge {
    if let Some(key) = [&edge.from, &edge.to].into_iter().find(|key| pipeline.find(key).is_none()) {
      return Err(format!("pipeline {name} has an edge naming node {key}, which it does not have"));
    }

    if edge.when == Condition::Fail {
      if edge.max.is_none() {
        return Err(format!("pipeline {name} has a fail edge from {} with no most", edge.from));
      }

      // A node's count of loops is its one fail edge's.
      let failing = |other: &&Edge| other.from == edge.from && other.when == Condition::Fail;

      if pipeline.edge.iter().filter(failing).count() > 1 {
        return Err(format!("pipeline {name} has more than one fail edge from {}", edge.from));
      }
    }
  }

  match pipeline.node.iter().find(|node| node.repeat.is_some() && node.kind != NodeKind::Work) {
    Some(node) => Err(format!("pipeline {name} repeats node {}, which is no work node", node.key)),
    None => Ok(()),
  }
}

/// The node a job starts at.
pub fn start(pipeline: &Pipeline) -> Option<&Node> {
  line(pipeline).first().copied()
}

// The nodes in the order a job reaches them: those no `always` or `pass` edge leads into, then where such edges
// lead, each node once.
fn line(pipeline: &Pipeline) -> Vec<&Node> {
  let mut line: Vec<&Node> =
    pipeline.node.iter().filter(|node| into(pipeline, &node.key).next().is_none()).collect();
  let mut at = 0;

  while let Some(from) = line.get(at).copied() {
    for edge in pipeline.edge.iter().filter(|edge| edge.from == from.key && forward(edge)) {
      if let Some(to) = pipeline.find(&edge.to)
        && !line.iter().any(|node| node.key == to.key)
      {
        line.push(to);
      }
    }

    at += 1;
  }

  line
}

fn forward(edge: &Edge) -> bool {
  edge.when != Condition::Fail
}

fn into<'a>(pipeline: &'a Pipeline, key: &'a str) -> impl Iterator<Item = &'a Edge> {
  pipeline.edge.iter().filter(move |edge| edge.to == key && forward(edge))
}

fn number(at: usize) -> i64 {
  i64::try_from(at + 1).unwrap_or(i64::MAX)
}
