//! The one account of a stage: its report with what followed it (docs/job-review.md, 「A report」).

use super::plan::stage_key;
use super::standing::Standing;
use crate::pipeline_graph::{self};
use crate::words::{SAID_HEADING, split_said};
use policy::job_review::{JOB_REVIEW, NodeKind};
use serde_json::Value;

const LATER_HEADING: &str = "## Said after the report above; where the two differ, this one holds";

// A written report taken apart into what each part of it is merged by.
struct Account<'a> {
  body: &'a str,
  said: Option<&'a str>,
  found: Option<&'a str>,
  checks: Option<&'a str>,
}

fn parted(report: &str) -> Account<'_> {
  let checks_head = JOB_REVIEW.live_checks_told.split("{checks}").next().unwrap_or_default();
  let (report, checks) = match report.rfind(checks_head) {
    Some(at) => (&report[..at], Some(&report[at + checks_head.len()..])),
    None => (report, None),
  };
  // The paid calls are read anew for each report written, so what stands of an earlier one is dropped.
  let paid_head = JOB_REVIEW.paid_calls_told.split("{permits}").next().unwrap_or_default();
  let report = match report.rsplit_once(paid_head) {
    Some((own, paid)) if paid.starts_with("- ") => own,
    _ => report,
  };
  // So is the time by stage, which stands before them.
  let times_head = JOB_REVIEW.stage_times_told.split("{stages}").next().unwrap_or_default();
  let report = match report.rsplit_once(times_head) {
    Some((own, times)) if times.starts_with("- ") => own,
    _ => report,
  };
  // A heading of the worker's own that reads as the found one holds no list under it.
  let (report, found) = match report.rsplit_once(&JOB_REVIEW.run_on_heading) {
    Some((own, found)) if found.starts_with("- ") => (own, Some(found)),
    _ => (report, None),
  };
  let (body, said) = split_said(report);
  let body = body.trim_end();

  Account {
    // The record writes `-` for words that were blank.
    body: if body == "-" { "" } else { body },
    said,
    found,
    checks,
  }
}

/// The account of a stage once `later` words followed the report `before`: the later body alone where it is whole
/// enough to stand for the earlier one, else the two, which `beside` asks for whatever their lengths. The words
/// said into the sends are all kept, what was found is the later words' own, and the checks owed once the change is
/// live are the latest that named any.
pub(super) fn settled_report(before: &str, later: &str, beside: bool) -> String {
  let (before, later) = (parted(before), parted(later));
  let length = |text: &str| text.trim().chars().count() as f64;
  let whole = before.body.is_empty()
    || (!beside && length(later.body) >= JOB_REVIEW.plan_whole_share * length(before.body));

  let mut report = if later.body.is_empty() {
    before.body.to_owned()
  } else if whole {
    later.body.to_owned()
  } else {
    format!("{}\n\n{LATER_HEADING}\n\n{}", before.body, later.body)
  };

  let said: Vec<&str> = [before.said, later.said].into_iter().flatten().collect();

  if !said.is_empty() {
    report = format!("{report}\n\n{SAID_HEADING}\n{}", said.join("\n"));
  }

  if let Some(found) = later.found {
    report = format!("{report}{}{found}", JOB_REVIEW.run_on_heading);
  }

  if let Some(checks) = later.checks.or(before.checks) {
    let head = JOB_REVIEW.live_checks_told.split("{checks}").next().unwrap_or_default();

    report = format!("{report}{head}{checks}");
  }

  report
}

// The numbered stages whose entries make the account of `stage`: the work stage and the review node right behind
// it, whichever of the two is named.
fn account_stages(standing: &Standing, stage: i64) -> (i64, Option<i64>) {
  let pipeline = standing.pipeline();
  let count = standing.stages.len();
  let reviews = |stage: i64| {
    stage_key(&pipeline, stage, count)
      .and_then(|key| pipeline.find(key))
      .is_some_and(|node| node.kind == NodeKind::Review)
  };
  let work = if reviews(stage) { stage - 1 } else { stage };

  (
    work,
    pipeline_graph::node_at(&pipeline, work + 1, count)
      .filter(|_| reviews(work + 1))
      .map(|_| work + 1),
  )
}

/// The account of `stage` as the item's review record leaves it, `entries` oldest first and along every job the
/// work was taken up by; empty where the record keeps no report of it.
pub(super) fn recorded_report(standing: &Standing, entries: &[Value], stage: i64) -> String {
  let (work, review) = account_stages(standing, stage);
  let mut account = String::new();
  let mut last_by: Option<&str> = None;
  let mut sent_back = false;

  for entry in entries {
    let under = entry["stage"].as_i64();

    if under != Some(work) && (under.is_none() || under != review) {
      continue;
    }

    let body = entry["body"].as_str().unwrap_or_default();
    let labels = &entry["labels"];
    let by = entry["ref"].as_str();

    match entry["kind"].as_str().unwrap_or_default() {
      "report" => {
        account = match sent_back || (last_by.is_some() && last_by != by) {
          true => settled_report(&account, body, false),
          false => settled_report("", body, false),
        };
        sent_back = false;
      }
      "answer" => {
        account = settled_report(&account, body, labels.get("beside").is_some());
        sent_back = false;
      }
      "correction" if labels["corrects"] == "report" => account = body.to_owned(),
      "correction" => sent_back = labels["corrects"] == "sentences",
      "rejection" => sent_back = labels.get("check").is_some(),
      "ruling" if labels.get("blocked").is_some() => sent_back = true,
      _ => continue,
    }

    last_by = by;
  }

  account
}
