# bmo-pipeline

The job pipeline of BMO as a program of its own: it carries each job through its stages beside agency's server,
reaching agency's sessions, seats and events over its control routes, and answers the jobs' routes on a port of
its own, which agency sends their callers to (agency's docs/api.md, 「The control port」).

| Folder | What it holds |
|---|---|
| `crates` | The pipeline's crate, `agency-jobs` |
| `src` | The program |
| `deploy` | The user unit a deployment links and restarts |
| `tests` | The program's checks |
| `docs` | The language ledger and the personal-data note the checks read |

Build, check and deploy with the testbed: `bmo-testbed check`, `bmo-testbed deploy`.
