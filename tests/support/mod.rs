//! What the modules of the test harness share: a workspace binary built for a test to start, a gate standing in
//! for the published one, a scratch store of a test's own and a ground seeded on one, git run under a neutral
//! author, the account service's relations standing in step with a store, the supervisor and repository rows a test
//! lays down, agency's own server standing on one on a seat of the test server's connections, a front that cuts or
//! holds the calls to a stand-in, a stand-in for a place's program and one for the session backend, and a callee that
//! writes down the bearer of each request and accepts only the credentials it was given.
//!
//! It is a copy of what agency's own tests share, and these tests use not all of it.

#![allow(dead_code)]

pub mod access;
pub mod bearers;
pub mod binary;
pub mod common;
pub mod connections;
pub mod cut;
pub mod gates;
pub mod git;
pub mod grounds;
pub mod minted;
pub mod peers;
pub mod program;
pub mod relations;
pub mod rows;
pub mod scratch;
pub mod stand_in;
pub mod standing;
pub mod supply;
pub mod tool_host;
pub mod wording;
