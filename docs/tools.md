# Tools

## The job tools on a node

- **`tools/jobs`** declares `agency/file_item`, `agency/rewrite_item`, `agency/stop_job`, `agency/move_job` and
  `agency/review_job` to a session holding `jobs.file`, which agency writes into the record of a supervisor whose
  program stands on a node alone (agency's `docs/person-nodes.md`, 「A supervisor's tools on a node」). Each is the
  tool of the same name agency's own server serves a supervisor at home, with the same description and arguments,
  under the namespace that server stands under, so the program calls it by the same name.
- **The agent is the record's holder,** the supervisor agency issued the record for, read afresh at every call: a
  filing, a stop and a review move are asked for it as its own server asks them for the agent it was started for,
  and no argument names another. A record held by nobody is refused before agency is asked.
- **The program is the record's place,** the folder its `place` label names: each call names that place's key, so
  it answers for the turn of the program that called, a room's own program's or the supervisor's main one's
  (agency's `docs/api.md`, 「assignments and jobs」).
- **It reaches agency's server** as every tool of agency's does, at home, and asks `POST /item-filings`, `POST
  /item-rewrites`, `POST /job-stops`, `POST /job-moves` or `POST /job-reviews` (agency's `docs/api.md`, 「assignments
  and jobs」). So the turn's room and whether the owner asked are read off the supervisor's place there, as for a
  filing from home. Its answer is the route's answer; a refusal is a failed call carrying the route's status, code
  and sentence.
- **The pipeline's deployment places it** and registers it for the service `agency`, whose namespace and capability
  it goes by.
