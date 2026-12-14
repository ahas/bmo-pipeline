# The program and its road to agency

**The process is `agency-pipeline`**, the binary `bmo-pipeline`, on agency's server's machine and data root: its port
is `--port` or `AGENCY_PIPELINE_PORT`, the server's control port `AGENCY_CONTROL_PORT` on the loopback, and the token
`AGENCY_CONTROL_TOKEN`. It reaches sessions, seats, events, a run's cancel, a turn's mark, words for a working turn
and the turn waits over the server's routes, registers its four points at agency by its own `POST /job-hooks`
(agency's docs/api.md, 「Hooks」), follows the store's kept registrations each minute, reads `job.moment` on from the
number kept in the setting `job-moments-read`, and runs its take-up and clocks. Started again under a job's turn, it
sends that turn's key again and writes the end the send answers, the turn going in the job's session or its end
kept; the words that went out with the turn, kept by their ids in the setting `job-words-carried:<job>`, are settled
by that end. A send answered `let-go`, agency having restarted under the turn, ends no job: the pipeline launches it
again as agency's own process does after its pickup.

**Its routes** stand on its own port, and agency sends their callers' requests there where `AGENCY_JOB_ROUTES` in
its settings names that port (agency's docs/api.md, 「Sessions」). The pipeline judges each caller as agency's control
port does, and answers `GET /jobs/{jobId}/carried`. It publishes its events through agency's `POST /events`, one at
a time in the order they happened, a post a draining agency refuses or nothing answers asked again. It reads off
`GET /events` the changes a wait for a checkout or for a road looks again on, resuming after a cut from the last
number it read, and off `GET /sessions/{sessionId}` whose a run's session is and the turn it carries.

It waits for agency's server to answer before it takes anything up, since that server alone brings the store both
stand on to its shape.

## The roads of a pipeline in agency's process

A test stands the pipeline in agency's server process, where its turns and seats go through the process itself. The
environment moves each onto the routes the program takes.

**The road to its sessions** is the session contract in agency's process, or, with `AGENCY_JOB_SESSIONS=http` in the
server's environment, agency's session routes on its control port under its control token: a composed start, then
the turn sent under the key `job-<job>-<session>` with its `orderer`. A call a draining server refuses, or one
nothing answers, is asked again after the drain's `Retry-After` span. The tests that start the server take this road
where their own environment names it, as
`bmo-testbed cargo test --config 'env.AGENCY_JOB_SESSIONS="http"' -p bmo-pipeline --test main` does.

**The road to its seats** is the line in agency's process, or, with `AGENCY_JOB_SLOTS=http` in the server's
environment, the slot routes on its control port under its control token (agency's docs/api.md, 「slots, reservations
and places」): a judgement of a first ask, an ask, its admission asked again until the line lets it in, a request
given back by its token, and an owner's release as the job ends, with the same owners, reasons and order as in
process. A call for a waiting seat is asked again as a session's is. A judgement and a job's end are asked once:
what an end's release left held, the take-up of jobs left running gives back with the reason the job ended with, and
the release that take-up makes is not waited on, since the routes are served after it. The tests take this road
where their environment names it, as
`bmo-testbed cargo test --config 'env.AGENCY_JOB_SLOTS="http"' -p bmo-pipeline --test main` does.
