//! Whether a tool writes a file, as its text says: such a file two changes rewrite without depending on each other,
//! so the same-file order passes over it (`same_files`).

use std::path::Path;
use std::sync::LazyLock;

use policy::queue_idle::QUEUE_IDLE;
use regex::{RegexSet, RegexSetBuilder};

use crate::job_checks::git;

static MARKS: LazyLock<RegexSet> = LazyLock::new(|| {
  RegexSetBuilder::new(&QUEUE_IDLE.same_files_generated_marks)
    .case_insensitive(true)
    .build()
    .expect("the policy's generated marks compile")
});

// The lengths, in hex digits, of the digests a list of them holds.
const DIGEST_LENGTHS: [usize; 4] = [32, 40, 64, 128];

/// Whether the file at `path` is a tool's, read in `checkout` from its remote's main, else from the branch of the
/// item that changes it. A file that cannot be read is nobody's tool's.
pub async fn generated(checkout: &Path, item: i64, path: &str) -> bool {
  for revision in ["origin/main".to_owned(), format!("work/{item}")] {
    if let Some(bytes) = git(checkout, &["show", &format!("{revision}:{path}")]).await {
      let text = String::from_utf8_lossy(&bytes);

      return marked(&text) || digests_alone(&text);
    }
  }

  false
}

// Whether the first line holding words, its comment marks taken off, says a tool wrote the file.
fn marked(text: &str) -> bool {
  text
    .trim_start_matches('\u{feff}')
    .lines()
    .filter(|line| !line.starts_with("#!/"))
    .map(uncommented)
    .find(|line| !line.is_empty())
    .is_some_and(|line| MARKS.is_match(line))
}

fn uncommented(line: &str) -> &str {
  line
    .trim()
    .trim_start_matches(|c: char| c.is_whitespace() || "/*#<!-;%\"'{}".contains(c))
    .trim_end()
    .trim_end_matches("*/")
    .trim_end_matches("-->")
    .trim_end()
}

// Whether every line is a digest, alone or before the one file it is of.
fn digests_alone(text: &str) -> bool {
  let mut lines = text.lines().filter(|line| !line.trim().is_empty()).peekable();

  lines.peek().is_some()
    && lines.all(|line| {
      let mut words = line.split_whitespace();

      words.next().is_some_and(|digest| {
        DIGEST_LENGTHS.contains(&digest.len()) && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
      }) && words.count() <= 1
    })
}
