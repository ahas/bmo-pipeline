# bmo-pipeline

The job pipeline of BMO as a program of its own: it carries each job through its stages beside agency's server,
reaching agency's sessions, seats and events over its control routes, and answers the jobs' routes on a port of
its own, which agency sends their callers to (agency's docs/api.md, 「The control port」).

| Folder | What it holds |
|---|---|
| `crates` | The pipeline's crate, `agency-jobs` |
| `tools` | The job tools a supervisor on a node calls, placed by the pipeline's deployment |
| `src` | The program |
| `deploy` | The user unit a deployment links and restarts |
| `tests` | Every test: the program's, the tool's and the pipeline's above agency's server |
| `docs` | How the program and its tool stand, the language ledger and the personal-data note the checks read |

Build, check and deploy with the testbed: `bmo-testbed check`, `bmo-testbed deploy`.
