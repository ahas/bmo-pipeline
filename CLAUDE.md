# bmo-pipeline

- The job pipeline's program. Its code is still agency's crate `agency-jobs`, read by a path from agency's
  repository checked out beside this one; the crate and its tests move here, after which agency's server no longer
  links the pipeline.
- Changing the pipeline must never need agency restarted: everything it asks of agency goes over agency's control
  routes and events.
- Git text is English only.
