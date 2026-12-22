use super::heads::{HEAD_LABEL, held_heads};
use super::record::{chain_entries, job_chain, service_of};
use super::standing::Standing;
use agency_server::places::Ground;
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use std::collections::BTreeMap;

// The diff of the job's branch against its main: what the verification stage is given of the change the stages
// before it built (docs/job-review.md, 「The sends the review asks for」). Up to the policy's bound the diffs stand
// in the instruction, one section per repository; past it each repository's whole diff is a file in the item's
// scratch of `worker`, and the instruction names the files. A reading that cannot be made, or files that cannot be
// written, is an error naming the item.
pub(super) async fn changed_diff(ground: &Ground, item: i64, worker: &str) -> Result<String, String> {
  let changes: Vec<_> = agency_server::places::workspace::changes(ground, item)
    .await
    .map_err(|why| format!("item {item}: the change its job's branches hold could not be read: {why}"))?
    .into_iter()
    .filter(|change| !change.diff.trim().is_empty())
    .collect();
  let size: usize = changes.iter().map(|change| change.diff.len()).sum();

  if size <= JOB_REVIEW.stage_diff_most {
    return Ok(
      changes
        .iter()
        .map(|change| {
          fill_marks(
            &JOB_REVIEW.stage_diff,
            &[("repository", change.repository.as_str()), ("diff", change.diff.as_str())],
          )
        })
        .collect::<Vec<_>>()
        .join("\n"),
    );
  }

  let folder = change_folder(ground, item, worker);

  clear_folder(&folder, item).await?;

  let files = write_diff_files(&folder, item, &JOB_REVIEW.stage_diff_file, &diff_files(&changes)).await?;

  Ok(fill_marks(&JOB_REVIEW.stage_diff_files, &[("files", &files.join("\n"))]))
}

// The folder in the item's scratch of `worker` the change's diffs are written to as files.
fn change_folder(ground: &Ground, item: i64, worker: &str) -> std::path::PathBuf {
  agency_server::places::dev::item_scratches(ground, worker)
    .join(item.to_string())
    .join("change")
}

fn folder_fault(item: i64, folder: &std::path::Path, why: std::io::Error) -> String {
  format!("item {item}: the change could not be written as files in {}: {why}", folder.display())
}

// The folder emptied and made again, so what a job before it left there is gone.
async fn clear_folder(folder: &std::path::Path, item: i64) -> Result<(), String> {
  match tokio::fs::remove_dir_all(folder).await {
    Err(why) if why.kind() != std::io::ErrorKind::NotFound => return Err(folder_fault(item, folder, why)),
    _ => {}
  }

  tokio::fs::create_dir_all(folder).await.map_err(|why| folder_fault(item, folder, why))
}

// One diff to write as a file: its repository, the checkout standing on its branch and the diff.
struct DiffFile<'a> {
  repository: &'a str,
  checkout: Option<&'a str>,
  diff: &'a str,
}

fn diff_files(changes: &[agency_server::places::workspace::BranchChange]) -> Vec<DiffFile<'_>> {
  changes
    .iter()
    .map(|change| DiffFile {
      repository: &change.repository,
      checkout: change.checkout.as_deref(),
      diff: &change.diff,
    })
    .collect()
}

// Each diff written as `<repository>.diff` in `folder`, and one line of `template` for each, naming the file and its
// size.
async fn write_diff_files(
  folder: &std::path::Path,
  item: i64,
  template: &str,
  diffs: &[DiffFile<'_>],
) -> Result<Vec<String>, String> {
  tokio::fs::create_dir_all(folder).await.map_err(|why| folder_fault(item, folder, why))?;

  let mut files = Vec::new();

  for change in diffs {
    let path = folder.join(format!("{}.diff", change.repository));

    tokio::fs::write(&path, format!("{}\n", change.diff))
      .await
      .map_err(|why| folder_fault(item, folder, why))?;
    files.push(fill_marks(
      template,
      &[
        ("repository", change.repository),
        ("path", &path.to_string_lossy()),
        ("lines", &(change.diff.lines().count()).to_string()),
        ("bytes", &(change.diff.len() + 1).to_string()),
        ("checkout", change.checkout.unwrap_or("none")),
      ],
    ));
  }

  Ok(files)
}

// A stage's last verdict: the words of its latest report and the commit each repository stood on as it was written.
pub(super) struct Verdict {
  pub(super) entry: Option<i64>,
  words: String,
  pub(super) heads: BTreeMap<String, String>,
}

// The latest verdict the stage `stage` of the job's record holds, read along the jobs this one took up again: the
// last report written there with words and the commit of at least one repository. None where there is none, so the
// stage is a first verification.
pub(super) async fn last_verdict(
  ground: &Ground,
  id: i64,
  item: i64,
  stage: i64,
) -> Result<Option<Verdict>, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(None);
  };
  let chain = job_chain(ground, id).await?;
  let entries = chain_entries(&service, item, &chain).await?;

  Ok(entries.iter().rev().find_map(|entry| {
    if entry["kind"] != "report" || entry["stage"].as_i64() != Some(stage) {
      return None;
    }

    let words = entry["body"].as_str().map(str::trim).filter(|body| !body.is_empty())?;
    let heads: BTreeMap<String, String> = entry["labels"]
      .as_object()?
      .iter()
      .filter_map(|(key, head)| Some((key.strip_prefix(HEAD_LABEL)?.to_owned(), head.as_str()?.to_owned())))
      .collect();

    (!heads.is_empty()).then(|| Verdict {
      entry: entry["id"].as_i64(),
      words: words.to_owned(),
      heads,
    })
  }))
}

// What a re-verification is told: the last verdict with where each repository was judged and stands now and the
// whole change as files, then the change since the verdict, what main brought in left out. None where a judged
// commit cannot be read, so the stage is given the whole change as a first verification is.
pub(super) async fn since_content(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  verdict: &Verdict,
) -> Result<Option<String>, String> {
  let item = standing.item;
  let since = agency_server::places::workspace::changes_since(ground, item, &verdict.heads)
    .await
    .map_err(|why| {
      format!("item {item}: the change since its job's last verdict could not be read: {why}")
    })?;

  if since.iter().any(|branch| branch.since.is_none()) {
    return Ok(None);
  }

  let whole: Vec<_> = agency_server::places::workspace::changes(ground, item)
    .await
    .map_err(|why| format!("item {item}: the change its job's branches hold could not be read: {why}"))?
    .into_iter()
    .filter(|change| !change.diff.trim().is_empty())
    .collect();
  let folder = change_folder(ground, item, &standing.worker);

  clear_folder(&folder, item).await?;

  let whole_files =
    write_diff_files(&folder, item, &JOB_REVIEW.stage_diff_file, &diff_files(&whole)).await?;
  let now = held_heads(&ground.db, id, standing).await;
  let mut repositories: Vec<&String> = verdict.heads.keys().chain(now.keys()).collect();

  repositories.sort();
  repositories.dedup();

  let commits = repositories
    .iter()
    .map(|repository| {
      fill_marks(
        &JOB_REVIEW.last_verdict_commit,
        &[
          ("repository", repository.as_str()),
          ("judged", verdict.heads.get(*repository).map_or("none", String::as_str)),
          ("now", now.get(*repository).map_or("unknown", String::as_str)),
        ],
      )
    })
    .collect::<Vec<_>>()
    .join("\n");
  let mut told = fill_marks(
    &JOB_REVIEW.last_verdict,
    &[("verdict", &verdict.words), ("commits", &commits), ("files", &whole_files.join("\n"))],
  );
  let sections: Vec<_> = since
    .iter()
    .filter_map(|branch| branch.since.as_ref().map(|since| (branch, since)))
    .filter(|(_, since)| !since.diff.trim().is_empty())
    .collect();
  let size: usize = sections.iter().map(|(_, since)| since.diff.len()).sum();

  if sections.is_empty() {
    told.push_str(&JOB_REVIEW.stage_since_none);

    return Ok(Some(told));
  }

  let conflicted = |files: Vec<&String>| match files.is_empty() {
    true => String::new(),
    false => {
      let files: Vec<&str> = files.into_iter().map(String::as_str).collect();

      fill_marks(&JOB_REVIEW.stage_since_conflicted, &[("files", &files.join(", "))])
    }
  };

  if size <= JOB_REVIEW.stage_diff_most {
    for (branch, since) in &sections {
      let repository = match since.fresh {
        true => format!("{} (not in the verdict, its whole change)", branch.repository),
        false => branch.repository.clone(),
      };

      told.push_str(&fill_marks(
        &JOB_REVIEW.stage_since,
        &[
          ("repository", &repository),
          ("conflicted", &conflicted(since.conflicted.iter().collect())),
          ("diff", &since.diff),
        ],
      ));
    }

    return Ok(Some(told));
  }

  let diffs: Vec<_> = sections
    .iter()
    .map(|(branch, since)| DiffFile {
      repository: &branch.repository,
      checkout: branch.checkout.as_deref(),
      diff: &since.diff,
    })
    .collect();
  let files = write_diff_files(&folder.join("since"), item, &JOB_REVIEW.stage_since_file, &diffs).await?;

  told.push_str(&fill_marks(
    &JOB_REVIEW.stage_since_files,
    &[
      (
        "conflicted",
        &conflicted(sections.iter().flat_map(|(_, since)| &since.conflicted).collect()),
      ),
      ("files", &files.join("\n")),
    ],
  ));

  Ok(Some(told))
}
