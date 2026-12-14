# bmo-pipeline

- The job pipeline's program. Its code is the crate `agency-jobs` under `crates/jobs`, built on agency's crates,
  which are read by path from agency's repository checked out beside this one.
- Changing the pipeline must never need agency restarted: everything it asks of agency goes over agency's control
  routes and events.
- Git text is English only.
