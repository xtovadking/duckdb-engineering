# DuckDB Engineering — first edition candidate v1.0.0-rc.1

Xto Vadking. Proposed edition-specific asset: EDAP-Companion-Engineering-v1.0.0-rc.1.zip. Not a published tag; never replace a published version silently.

- Fresh-reader installation corrected the missing signed Avro dependency and isolated CLI interpreter selection.
- Added resolved Airflow 3.4.1 lock and verified actual DAG import / graph; no scheduler claim.
- Local fresh retry passed 20/20 capstone stages, 69/69 progressive commands, verifier and negative controls, snapshot/concurrency/Iceberg exercise, five-trial end-to-end pipeline regression.
- Updated local evidence and copy-ready README, independent Airflow graph CI job, reproducible progressive walkthrough, and preserved original code and license.
- Required runtime: Linux x86-64 with CPython 3.12.16 and pinned locks; see README.md and VERIFICATION.md for commands, issue reporting, evidence, and blocked service/production checks.

MIT applies only to original companion code. No publication until account, rights, required acceptance, visibility and safety are verified. Release notes and exact digest accompany the archive separately.

## Unreleased development verification additions
- First hosted serving CI passed at the imported rc.1 source revision.
- Upgrade deprecated Node.js 20-dependent setup/artifact Actions to Node.js 24 variants.
- Add independently dispatched PostgreSQL, object-storage/shared DuckLake,
  Iceberg REST and Airflow scheduler recovery profiles; verify actual container
  security limits and a forced failure/restart.
- Runtime acceptance for these new controls is pending; no stable release tag
  or public edition asset yet. The original rc.1 archive is preserved.
