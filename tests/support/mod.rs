//! What the modules of the test harness share: a workspace binary built for a test to start, a gate standing in
//! for the published one, a scratch store of a test's own and a ground seeded on one, git run under a neutral
//! author, the account service's relations standing in step with a store, the supervisor and repository rows a test
//! lays down, agency's own server standing on one on a seat of the test server's connections, a front that cuts or
//! holds the calls to a stand-in, a stand-in for a place's program and one for the session backend, and a callee that
//! writes down the bearer of each request and accepts only the credentials it was given.

pub mod common;
pub mod cut;
pub mod program;
pub mod stand_in;
pub mod tool_host;

pub use agency_testing::{
  attached, bearers, connections, gates, git, grounds, peers, relations, rows, scratch,
};
pub use agency_testing::{supply, wording};

pub mod access {
  pub use agency_testing::access::call_as_holder as call;
  pub use agency_testing::access::*;
}

agency_testing::harness_binaries!(crate::BINARIES);
