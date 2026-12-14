//! The job pipeline's test harness: the program's own checks, its tool's, and every test that stands the pipeline
//! above agency's service, or starts the server program with it. `support` is what they share.

mod support;

mod piped;

mod integration;
mod program;
mod server;
mod tools;

/// Agency's repository, checked out beside this one, where the programs a test stands find the prompts and the
/// documents.
const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../agency");

/// Every binary a test of this harness starts: its own name and the package's copy of it.
const BINARIES: &[(&str, &str)] = &[
  ("agency-server", env!("CARGO_BIN_EXE_test-agency-server")),
  ("agency-pipeline", env!("CARGO_BIN_EXE_bmo-pipeline")),
  ("bmo-agency", env!("CARGO_BIN_EXE_test-bmo-agency")),
  ("agent-host", env!("CARGO_BIN_EXE_test-agent-host")),
  ("pane-head", env!("CARGO_BIN_EXE_test-pane-head")),
  ("node-link", env!("CARGO_BIN_EXE_test-node-link")),
];
