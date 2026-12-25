# bmo-pipeline

- The job pipeline: the crate `agency-jobs` under `crates/jobs`, the program that runs it (`src/`) and the job tools
  (`tools/jobs`). It is built on agency's crates, which are read by path from agency's repository checked out
  beside this one.
- Changing the pipeline must never need agency restarted: everything it asks of agency goes over agency's control
  routes and events (`docs/api.md`).
- What the pipeline reads from agency's repository stays agency's: the policy files, the prompts and skills, and the
  store's migrations, the jobs' tables among them, which agency's server alone runs.
- Tests stand in the one harness `tests/main.rs`: `bmo-testbed cargo test -p bmo-pipeline --test main <module>::`.
  No test module sits in a source file. A test that needs a server starts `tests/programs/agency-server.rs`, agency's
  server with the pipeline in its process.
  What the harness shares with agency's is agency's `agency-testing` crate, taken as a development dependency;
  `tests/support` hands its modules on and holds what is the pipeline's own.
- Git text is English only.
