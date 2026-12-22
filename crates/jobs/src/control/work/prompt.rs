use agency_server::control::{Refused, bad};
use agency_server::places::Ground;
use serde_json::{Value, json};

// The four fields of a small-model instruction, in the order a prompt and a step say them.
const INSTRUCTION_LISTS: [&str; 3] = ["documents", "sentences", "checks"];

/// A small-model instruction as a caller names it (docs/worker-bench.md, 「A small-model instruction」):
/// its repository and its documents, sentences and checks, every one present and none empty; none where
/// it names none.
pub fn instruction_of(named: Option<&Value>) -> Result<Option<Value>, Refused> {
  let Some(named) = named.filter(|named| !named.is_null()) else {
    return Ok(None);
  };
  let repository = named
    .get("repository")
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|repository| !repository.is_empty())
    .ok_or_else(|| bad("instruction.repository (a string) is required"))?;
  let mut instruction = json!({ "repository": repository });

  for field in INSTRUCTION_LISTS {
    let entries = named
      .get(field)
      .and_then(Value::as_array)
      .filter(|entries| !entries.is_empty())
      .ok_or_else(|| bad(format!("instruction.{field} (a list that is not empty) is required")))?;
    let mut kept = Vec::with_capacity(entries.len());

    for entry in entries {
      match entry.as_str().map(str::trim).filter(|entry| !entry.is_empty()) {
        Some(entry) => kept.push(Value::from(entry)),
        None => return Err(bad(format!("instruction.{field}: every entry is a string that is not empty"))),
      }
    }

    instruction[field] = Value::Array(kept);
  }

  Ok(Some(instruction))
}

fn entries<'a>(instruction: &'a Value, field: &str) -> Vec<&'a str> {
  instruction[field]
    .as_array()
    .map(|entries| entries.iter().filter_map(Value::as_str).collect())
    .unwrap_or_default()
}

/// An instruction as a job's prompt renders it, ahead of the item's brief.
pub fn instruction_prompt(instruction: &Value) -> String {
  let mut text = format!(
    "## Instruction\n\nRepository: `{}`\n",
    instruction["repository"].as_str().unwrap_or_default()
  );
  let headings = [
    ("documents", "Read first, the canonical documents the change answers to:"),
    ("sentences", "The change must make or keep each of these true:"),
    ("checks", "It is done when each of these passes:"),
  ];

  for (field, heading) in headings {
    text.push_str(&format!("\n{heading}\n\n"));

    for entry in entries(instruction, field) {
      if field == "checks" {
        text.push_str(&format!("- `{entry}`\n"));
      } else {
        text.push_str(&format!("- {entry}\n"));
      }
    }
  }

  text
}

/// An instruction's lines as the gate's reference road reads them: its repository and each document,
/// sentence and check, one a line.
fn instruction_lines(instruction: &Value) -> Vec<String> {
  let mut lines = Vec::new();

  if let Some(repository) = instruction["repository"].as_str() {
    lines.push(repository.to_owned());
  }

  for field in INSTRUCTION_LISTS {
    lines.extend(entries(instruction, field).into_iter().map(str::to_owned));
  }

  lines
}

/// The entry holding the sheet of the rows the services of the deployment left in a brain, which says how a
/// supervisor works with them and nothing a job does.
const SERVICES_SHEET: &str = "holders/sheet.md";

/// A prompt with the entries the gate's reading attaches under a heading of their own, each
/// named by its path and source; the prompt stands alone where no entry came.
fn with_reference(prompt: &str, entries: &[bmo_gate_client::Entry]) -> String {
  agency_server::peers::gate::attach(prompt, entries)
}

/// Whether the gate's reading reaches a job working for `supervisor`: it must name one, and that supervisor must
/// stand with both the reference and the brain switch on, the two a chat round
/// asks before it hands the gate an envelope (docs/supervisors.md, 「Its settings」). Settings agency
/// cannot read stand on, as they do on the chat road, so a broken settings read closes nothing.
pub async fn reading_reaches(ground: &Ground, supervisor: &str) -> bool {
  if supervisor.is_empty() {
    return false;
  }

  match agency_server::control::supervisor_settings::Settings::of(&ground.db, supervisor).await {
    Ok(settings) => settings.reference_on && settings.brain_on,
    Err(why) => {
      eprintln!("job: the reading switches of {supervisor} were not read: {}", why.error);

      true
    }
  }
}

/// The prompt a job's worker is given, with the entries the gate's reading attaches to a send ahead of
/// the run, read from the brain of the supervisor the job works for: the one that ordered its item, whose account
/// the item is filed under. The road reads a named agent's brain whole, with no room, no situation and no
/// line to say what to pick, so a job with no instruction takes what attaches just as a lineless round
/// does, the org sheet among it, but never the sheet of the rows the services of the deployment left in that
/// brain.
/// A job working for nobody stands as it was.
pub async fn referenced(
  gate: &dyn agency_server::peers::gate::Gate,
  supervisor: &str,
  job: &Value,
  prompt: &str,
) -> String {
  if supervisor.is_empty() {
    return prompt.to_owned();
  }
  let lines = job
    .get("instruction")
    .filter(|instruction| !instruction.is_null())
    .map(instruction_lines)
    .unwrap_or_default();

  match gate.reference(supervisor, lines).await {
    Ok(mut entries) => {
      entries.retain(|entry| entry.path != SERVICES_SHEET);
      with_reference(prompt, &entries)
    }
    Err(why) => {
      eprintln!("job: the gate's reading was not handed: {why}");

      prompt.to_owned()
    }
  }
}

/// The prompt every stage of a job opens on: the item as the launch read it — its title and what its work is to
/// reach — with its instruction first where it carries one. The item's background and the words it was asked in
/// are added to the investigation's send alone, and its notes and the rewrites a further instruction left behind
/// are no part of a launch (docs/api.md, 「assignments and jobs」).
pub fn prompt_of(item: &Value, instruction: Option<&Value>) -> String {
  let title = item.get("title").and_then(Value::as_str).unwrap_or("the item");
  let mut prompt = format!("# {title}\n\n");

  // The item's number, which every verb of the job naming its item takes (docs/api.md, 「assignments and jobs」).
  if let Some(id) = item.get("id").and_then(Value::as_i64) {
    prompt.push_str(&policy::job_prompt::JOB_PROMPT.item.replace("{item}", &id.to_string()));
    prompt.push_str("\n\n");
  }

  if let Some(instruction) = instruction {
    prompt.push_str(&instruction_prompt(instruction));
    prompt.push('\n');
  }

  let texts = &policy::job_prompt::JOB_PROMPT.texts;

  let goal = agency_server::item_words::goal(item);

  if !goal.trim().is_empty() {
    prompt.push_str(&format!("{}\n\n{}\n", texts.goal, goal.trim()));
  }

  prompt
}

/// A job's prompt with its title, its first line that opens a heading of the first level, put into English
/// (docs/worker-language.md, 「What agency writes for a worker」); the prompt as it stands where it has no title.
pub async fn title_in_english(gate: &dyn agency_server::peers::gate::Gate, prompt: &str) -> String {
  let mut at = 0;

  for line in prompt.split_inclusive('\n') {
    if let Some(title) = line.trim_end_matches('\n').strip_prefix("# ") {
      let english = agency_server::worker_english::english_titles(gate, vec![title.to_owned()])
        .await
        .pop()
        .unwrap_or_default();
      let rest = &prompt[at + line.len()..];
      let ending = if line.ends_with('\n') { "\n" } else { "" };

      return format!("{}# {english}{ending}{rest}", &prompt[..at]);
    }

    at += line.len();
  }

  prompt.to_owned()
}

/// A job's prompt with a section under its title, the title being its first line that opens a heading of the
/// first level; the section stands first where it has none, and the prompt stands as it is where the section is
/// empty.
pub fn under_title(prompt: &str, section: &str) -> String {
  if section.is_empty() {
    return prompt.to_owned();
  }

  let mut at = 0;

  for line in prompt.split_inclusive('\n') {
    at += line.len();

    if line.starts_with("# ") {
      let rest = &prompt[at..];
      let blank = if rest.starts_with('\n') { 1 } else { 0 };
      let (head, tail) = prompt.split_at(at + blank);

      return format!("{head}{}{section}\n{tail}", if blank == 0 { "\n" } else { "" });
    }
  }

  format!("{section}\n{prompt}")
}
