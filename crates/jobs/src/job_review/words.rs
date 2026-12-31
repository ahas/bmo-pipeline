use super::account::recorded_report;
use super::diffs::changed_diff;
use super::heads::held_checkouts;
use super::plan::{asked_on, handed_step, part_asked, stage_key};
use super::record::{
  chain_entries, job_chain, orderer_said, plan_of, service_of, step_of, unmended_sendings,
};
use super::said::forget_said;
use super::standing::{Standing, standing};
use super::verify::verification_content;
use crate::control::item_filings::asked_of;
use crate::job_handoff::outside;
use crate::pipeline_graph::{self};
use agency_server::item_words::spoken;
use agency_server::job_listener::Resumed;
use agency_server::outbox::Receiver;
use agency_server::places::Ground;
use agency_server::queue::orderer::{JobService, own_room_of};
use agency_server::run_ledger::Spent;
use policy::fill_marks;
use policy::job_review::{Examiner, JOB_REVIEW, NodeKind, Pipeline};
use sea_orm::DatabaseConnection;
use serde_json::Value;
use server_base::job_facts::CLOSE;
use std::collections::BTreeMap;

// The reference every entry of a job's review is written under.
pub(super) fn reference(id: i64) -> String {
  format!("job:{id}")
}

// A send going out has said nothing yet of its work being done: a word a send left whose end was never heard goes.
pub(super) async fn unsaid(db: &DatabaseConnection, id: i64) {
  if let Err(why) = forget_said(db, id).await {
    eprintln!("job {id}: a word that its work is done was not let go: {}", why.detail);
  }
}

// The token counts of a send, apart, as a job's row binds them.
pub(crate) fn token_values(spent: Option<&Spent>) -> [sea_orm::Value; 4] {
  [
    spent.and_then(|spent| spent.input_tokens).into(),
    spent.and_then(|spent| spent.output_tokens).into(),
    spent.and_then(|spent| spent.cache_read_tokens).into(),
    spent.and_then(|spent| spent.cache_write_tokens).into(),
  ]
}

// The entries the review of `job` keeps on its item.
pub(super) async fn reviews_of(service: &JobService, item: i64, job: i64) -> Result<Value, String> {
  let path = format!("/items/{item}/reviews?ref={}&limit=500", reference(job));

  service.call(reqwest::Method::GET, &path, None).await
}

// Where the work stands in the plan, as the head of every word agency hands out names it.
fn stands(stage: Option<i64>, stages: &[String]) -> String {
  match (stages.len(), stage) {
    (0 | 1, _) => JOB_REVIEW.stage_one.clone(),
    (count, Some(stage)) => fill_marks(
      &JOB_REVIEW.stage_of,
      &[
        ("stage", &stage.to_string()),
        ("stages", &count.to_string()),
        (
          "step",
          usize::try_from(stage - 1)
            .ok()
            .and_then(|at| stages.get(at))
            .map(String::as_str)
            .unwrap_or_default(),
        ),
      ],
    ),
    (_, None) => JOB_REVIEW.stage_final.clone(),
  }
}

/// The head every word agency hands to a worker, an orderer or the owner opens with, made here and nowhere else:
/// the item's number and what its work is to reach, and where the work stands in the plan (docs/job-review.md,
/// 「The head every word opens with」). The goal is said on the head's one line as it stands, and an item raised
/// before a goal was a field is said with the one text it was written with. Where neither can be read the head
/// names the number alone.
pub async fn head(
  vars: &BTreeMap<String, String>,
  item: i64,
  stage: Option<i64>,
  stages: &[String],
) -> String {
  let stands = stands(stage, stages);

  match item_goal(vars, item).await {
    Some(goal) => fill_marks(
      &JOB_REVIEW.job_head,
      &[
        ("item", &item.to_string()),
        ("goal", &agency_server::item_words::one_line(&goal)),
        ("stage", stands.as_str()),
      ],
    ),
    None => fill_marks(
      &JOB_REVIEW.job_head_untitled,
      &[("item", &item.to_string()), ("stage", stands.as_str())],
    ),
  }
}

/// The head of the words handed to a job already working, read from its own row: what a note carried to it opens
/// with, where only its id and item are at hand.
pub async fn head_of_job(
  vars: &BTreeMap<String, String>,
  db: &DatabaseConnection,
  job: i64,
  item: i64,
) -> Result<String, String> {
  let standing = standing(db, job).await.map_err(|why| why.error)?;

  Ok(head(vars, item.max(standing.item), standing.stage, &standing.stages).await)
}

// The head above the words that go out with it.
pub(super) fn under(head: String, words: String) -> String {
  format!("{head}\n\n{words}")
}

// What the item says its work is to reach, read from its record: its goal, or the one text of an item raised
// before a goal was a field. Nothing where the record cannot be read, or says nothing at all.
async fn item_goal(vars: &BTreeMap<String, String>, item: i64) -> Option<String> {
  let service = service_of(vars)?;
  let body = service.call(reqwest::Method::GET, &format!("/items/{item}"), None).await.ok()?;
  let goal = agency_server::item_words::goal(&body);

  (!goal.is_empty()).then(|| goal.to_owned())
}

// The plan a send is given: the report the investigation left, or, in a pipeline that has an investigation and
// holds none, the word that it is missing. Nothing in a pipeline with no investigation.
fn plan_body(standing: &Standing) -> Option<String> {
  match standing.finding.as_deref().filter(|plan| !plan.trim().is_empty()) {
    Some(plan) => Some(plan.to_owned()),
    None => standing.pipeline().find("investigation").map(|_| JOB_REVIEW.plan_missing.clone()),
  }
}

// The plan the investigation left, told to the verification with the report before it, so the verifier checks the
// work against the plan itself and not only against what the coder's report says of it (docs/job-review.md, 「The
// sends the review asks for」).
pub(super) fn plan_told(standing: &Standing) -> String {
  plan_body(standing)
    .map(|plan| fill_marks(&JOB_REVIEW.plan_told, &[("plan", &plan)]))
    .unwrap_or_default()
}

// The words a job's first prompt closes with, from the stages its review keeps, and what its send says once the
// step it works is done: the run-on word where that step is not examined, the word that the work is done where the
// orderer examines it, and the pass word where the verifier rules on it.
pub(super) async fn opening(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  examiner: Option<Examiner>,
) -> Result<String, String> {
  let vars = ground.vars();
  let stage = standing.stage.unwrap_or(1);
  let head = head(vars, standing.item, Some(stage), &standing.stages).await;
  let pipeline = standing.pipeline();

  // A stage after the investigation is given what a stage handed over is: the investigation's finding to an
  // implementation, the report of the implementation it checks, the plan and the change so far to a verification,
  // under the words of a stage that goes on from where an earlier job left off (docs/job-review.md, 「A stopped job
  // resumed」).
  if stage > 1 && standing.stages.len() > 1 {
    let content = match stage_key(&pipeline, stage, standing.stages.len()) {
      Some("implementation") => {
        fill_marks(&JOB_REVIEW.stage_report, &[("report", &plan_body(standing).unwrap_or_default())])
      }
      key => {
        let from = standing.resumed_from.unwrap_or(id);
        let report = last_report(ground, from, standing, stage - 1).await?;

        if key == Some("verification") {
          verification_content(ground, id, from, standing, stage, &report).await?
        } else {
          let mut content = fill_marks(&JOB_REVIEW.stage_report, &[("report", &report)]);

          content.push_str(&plan_told(standing));
          content.push_str(&orderer_said(ground, from, standing.item, None).await?);
          content.push_str(&changed_diff(ground, standing.item, &standing.worker).await?);
          content
        }
      }
    };
    let step = match standing.resumed_from {
      Some(from) => fill_marks(&JOB_REVIEW.resumed_stage, &[("job", &from.to_string())]),
      None => handed_step(standing, stage),
    };
    // A stage that goes on from a stopped job is handed, under the word that it goes on, the sendings back its
    // earlier jobs left unmended, so it mends what was sent back before it says its step is done; the stage the
    // verifier rules on reads the record itself and is handed none (docs/job-review.md, 「A stopped job resumed」).
    let step = match standing.resumed_from.filter(|_| examiner != Some(Examiner::Verifier)) {
      Some(_) => format!("{step}{}", unmended_sendings(ground, id, standing.item).await?),
      None => step,
    };
    let step = part_asked(standing, stage, asked_on(&pipeline, stage, standing.stages.len(), step));

    return Ok(under(head, format!("{content}\n\n{step}")));
  }

  // The investigation is the job's first stage, and the only one given its item's background and conversation
  // (docs/job-review.md, 「Stages」).
  let content = match stage {
    1 => first_stage_content(vars, standing.item).await?,
    _ => String::new(),
  };

  if standing.stages.len() < 2 {
    let words = match content.is_empty() {
      true => JOB_REVIEW.one_stage.clone(),
      false => format!("{content}\n\n{}", JOB_REVIEW.one_stage),
    };

    return Ok(under(head, words));
  }

  let step = fill_marks(
    &JOB_REVIEW.first_stage,
    &[("plan", &plan_of(&standing.stages)), ("step", step_of(standing, stage))],
  );
  let words = match content.is_empty() {
    true => step,
    false => format!("{content}\n\n{step}"),
  };
  let words = under(head, words);

  Ok(match examiner {
    Some(Examiner::None) => {
      // The parts are the investigation's alone, so only its send is asked to name them: a later stage that is not
      // examined works a step already written, and the route refuses a part named anywhere else
      // (docs/job-review.md, 「Parts」).
      let with_parts = match stage_key(&pipeline, stage, standing.stages.len()) {
        Some("investigation") => format!(
          "{words}{}",
          fill_marks(&JOB_REVIEW.part_ask, &[("parts_most", &JOB_REVIEW.parts_most.to_string())])
        ),
        _ => words,
      };

      format!("{with_parts}{}", JOB_REVIEW.run_on_ask)
    }
    Some(Examiner::Verifier) => format!("{words}{}", JOB_REVIEW.verifier_ask),
    _ => format!("{words}{}", JOB_REVIEW.done_ask),
  })
}

// The entries the review kept on `item` along every job `id` took the work up from, oldest first; none where the
// deployment names no job service, an error where the record cannot be read.
pub(super) async fn recorded_entries(ground: &Ground, id: i64, item: i64) -> Result<Vec<Value>, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(Vec::new());
  };
  let chain = job_chain(ground, id).await?;

  chain_entries(&service, item, &chain).await
}

// The account of `stage` the review kept; empty where none is kept.
pub(crate) async fn last_report(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  stage: i64,
) -> Result<String, String> {
  Ok(recorded_report(standing, &recorded_entries(ground, id, standing.item).await?, stage))
}

/// What an item says of the work around it, each under its own heading: its background, and what the supervisor
/// found before filing it, which is where the work starts (docs/job-review.md, 「Stages」).
pub(crate) fn surrounding(item: &Value) -> Vec<String> {
  let texts = &policy::job_prompt::JOB_PROMPT.texts;
  let mut said = Vec::new();

  if let Some(background) = agency_server::item_words::background(item) {
    said.push(format!("{}\n\n{background}", texts.background));
  }

  if let Some(found) = agency_server::item_words::found(item) {
    said.push(format!("{}\n\n{found}", texts.found));
  }

  said
}

// What stands around the work and the words it was asked in, read from the item's record: the investigation's own
// content, said under its own headings and nowhere else (docs/job-review.md, 「Stages」). A record that cannot be
// read is an error naming the item; one carrying neither, or a deployment naming no job service, says nothing.
async fn first_stage_content(vars: &BTreeMap<String, String>, item: i64) -> Result<String, String> {
  let Some(service) = service_of(vars) else {
    return Ok(String::new());
  };
  let mut body = service
    .call(reqwest::Method::GET, &format!("/items/{item}"), None)
    .await
    .map_err(|why| format!("item {item}: its record could not be read for the investigation: {why}"))?;

  said_aloud(vars, item, &mut body).await;

  let texts = &policy::job_prompt::JOB_PROMPT.texts;
  let mut said = surrounding(&body);

  let pieces = agency_server::item_words::conversation(&body);

  if !pieces.is_empty() {
    let lines = pieces
      .iter()
      .map(|&(speaker, text)| fill_marks(&texts.conversation_line, &[("speaker", speaker), ("text", text)]))
      .collect::<Vec<_>>()
      .join("\n");

    said.push(format!("{}\n\n{lines}", texts.conversation));
  }

  Ok(said.join("\n\n"))
}

// The voice messages of the item's conversation said in words: the entry of each takes what the receiver knows was
// said, marked as words said aloud. A receiver that cannot be asked leaves the words as the item holds them, since
// the investigation starts all the same.
async fn said_aloud(vars: &BTreeMap<String, String>, item: i64, body: &mut Value) {
  let Some(receiver) = Receiver::of(vars) else {
    return;
  };
  let room = asked_of(body).map(|(room, _)| room).or_else(|| own_room_of(body));
  let Some(entries) = body.get_mut("conversation").and_then(Value::as_array_mut) else {
    return;
  };
  let numbered = |entry: &Value| entry["messageId"].as_i64().zip(entry["at"].as_i64());
  let lines: Vec<(i64, i64)> = entries.iter().filter_map(numbered).collect();

  if lines.is_empty() {
    return;
  }

  let said = match receiver.spoken_lines(room, &lines).await {
    Ok(said) => said,
    Err(why) => {
      eprintln!("item {item}: what was said aloud in its conversation could not be read: {why}");
      return;
    }
  };

  for entry in entries {
    let Some((message, at)) = numbered(entry) else {
      continue;
    };
    let words = said
      .iter()
      .find(|line| line["messageId"].as_i64() == Some(message) && line["sentAt"].as_i64() == Some(at))
      .and_then(|line| line["words"].as_str());

    if let Some(words) = words {
      entry["text"] = Value::from(spoken(words));
    }
  }
}

// The words a stage handed over opens its new session on: the job's own prompt, the head naming where the work
// stands, the content that stage is given of the stage before it, and the step it works
// (docs/job-review.md, 「The sends the review asks for」).
pub(crate) async fn stage_words(ground: &Ground, standing: &Standing, stage: i64, content: &str) -> String {
  let said = stage_said(ground, standing, stage, content).await;

  match standing.prompt.as_deref().map(str::trim).filter(|base| !base.is_empty()) {
    Some(base) => format!("{base}\n\n{said}"),
    None => said,
  }
}

// The head, the content and the step of a stage handed over, with no prompt of the job before them.
async fn stage_said(ground: &Ground, standing: &Standing, stage: i64, content: &str) -> String {
  let head = head(ground.vars(), standing.item, Some(stage), &standing.stages).await;
  let step = handed_step(standing, stage);
  let step = asked_on(&standing.pipeline(), stage, standing.stages.len(), step);
  let step = part_asked(standing, stage, step);
  let body = match content.trim().is_empty() {
    true => step,
    false => format!("{content}\n\n{step}"),
  };

  under(head, body)
}

/// The words of a part that goes on in the session of the part directly before it: the head, the content, the step
/// and what the step is asked to say, with no prompt of the job, which that session holds already. The content
/// carries the plan again, since the session may have been compacted (docs/job-review.md, 「Parts」).
pub(crate) async fn continued_words(
  ground: &Ground,
  standing: &Standing,
  stage: i64,
  content: &str,
) -> String {
  stage_said(ground, standing, stage, content).await
}

/// The session the part at `stage` of a plan of `count` stages goes on in: the session the job's last send left,
/// where the part before it stands directly before it, with only reviews and tools between, and the job holds one
/// (docs/job-review.md, 「Parts」). None for any other stage, which opens a new session.
pub(crate) fn continuing(standing: &Standing, stage: i64, count: usize) -> Option<Resumed> {
  match pipeline_graph::part_before(&standing.pipeline(), stage, count) {
    Some((_, true)) => standing.session.clone(),
    _ => None,
  }
}

/// Whether stage `next` of a plan of `count` stages follows the investigation with no send between, a review node
/// running none.
pub(crate) fn follows_investigation(pipeline: &Pipeline, next: i64, count: usize) -> bool {
  (1..next)
    .rev()
    .filter_map(|stage| pipeline_graph::node_at(pipeline, stage, count))
    .find(|node| node.kind != NodeKind::Review)
    .is_some_and(|node| node.key == "investigation")
}

// What a stage handed over is given of the work before it: an implementation the investigation's report, and a
// verification the report of the implementation it checks together with the change so far
// (docs/job-review.md, 「The sends the review asks for」). Where the stage before the one handed over is the
// investigation, with at most its review between, its report is kept as the finding, since every part's
// implementation is handed it, whatever stage comes next.
pub(crate) async fn handover_content(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  next: i64,
  count: usize,
  report: &str,
) -> Result<String, String> {
  let pipeline = standing.pipeline();

  if follows_investigation(&pipeline, next, count) {
    standing.finding = Some(report.to_owned());
  }

  Ok(match stage_key(&pipeline, next, count) {
    Some("implementation") => {
      fill_marks(&JOB_REVIEW.stage_report, &[("report", &plan_body(standing).unwrap_or_default())])
    }
    Some("verification") => verification_content(ground, id, id, standing, next, report).await?,
    _ => fill_marks(&JOB_REVIEW.stage_report, &[("report", report)]),
  })
}

/// The prompt a send of the review goes out with where the job's session cannot be continued: the job's own
/// prompt, the stage's review so far read from the job service, and the send's words. Entries of the stages before
/// are left out, so a stage is given nothing of the work before it but what its own send carries
/// (docs/job-review.md, 「The sends the review asks for」). An implementation and a verification are given the plan
/// too, where the send's words do not hold it, and an implementation every commit so far; the close's send, which
/// works no step of it, is given none. An error where the job's row cannot be read.
pub async fn carried(ground: &Ground, member: &Value, prompt: &str, words: &str) -> Result<String, String> {
  let id = member["id"].as_i64().unwrap_or_default();
  let item = member["itemId"].as_i64().unwrap_or_default();
  let stage = member["review"]["stage"].as_i64();
  let record = match service_of(ground.vars()) {
    Some(service) => reviews_of(&service, item, id)
      .await
      .map(|page| {
        page["items"]
          .as_array()
          .into_iter()
          .flatten()
          .filter(|entry| entry["stage"].as_i64() == stage)
          .map(|entry| {
            format!(
              "### {} (round {}, by {})\n\n{}",
              entry["kind"].as_str().unwrap_or_default(),
              entry["round"],
              entry["actorName"].as_str().unwrap_or_default(),
              entry["body"].as_str().unwrap_or_default()
            )
          })
          .collect::<Vec<_>>()
          .join("\n\n")
      })
      .unwrap_or_default(),
    None => String::new(),
  };

  let standing = standing(&ground.db, id).await.map_err(|why| why.error)?;
  let key = standing
    .stage
    .filter(|_| standing.step.as_deref() != Some(CLOSE))
    .and_then(|stage| stage_key(&standing.pipeline(), stage, standing.stages.len()).map(str::to_owned));
  let missing_from_words = plan_body(&standing).filter(|plan| !words.contains(plan.trim()));
  let plan = match (key.as_deref(), missing_from_words) {
    (Some("implementation"), Some(plan)) => fill_marks(&JOB_REVIEW.stage_report, &[("report", &plan)]),
    (Some("verification"), Some(plan)) => fill_marks(&JOB_REVIEW.plan_told, &[("plan", &plan)]),
    _ => String::new(),
  };

  let commits = match key.as_deref() {
    Some("implementation") => commits_so_far(ground, id, standing.assignment).await,
    _ => String::new(),
  };

  Ok(format!(
    "{}{plan}{commits}\n\n{words}",
    fill_marks(&JOB_REVIEW.carried, &[("prompt", prompt), ("record", &record)])
  ))
}

// Every commit outside main of each checkout the job holds, none where no checkout has one. A checkout on no branch
// is named by its `HEAD`.
async fn commits_so_far(ground: &Ground, id: i64, assignment: i64) -> String {
  let mut checkouts = Vec::new();

  for (repository, path) in held_checkouts(&ground.db, id, assignment).await {
    let Some(held) = outside(&path).await.filter(|held| !held.commits.is_empty()) else {
      continue;
    };
    let commits: Vec<String> = held.commits.iter().map(|commit| format!("  - {commit}")).collect();

    checkouts.push(fill_marks(
      &JOB_REVIEW.carried_checkout,
      &[
        ("repository", &repository),
        ("branch", held.branch.as_deref().unwrap_or("HEAD")),
        ("commits", &commits.join("\n")),
      ],
    ));
  }

  if checkouts.is_empty() {
    return String::new();
  }

  fill_marks(&JOB_REVIEW.carried_commits, &[("checkouts", &checkouts.join("\n"))])
}
