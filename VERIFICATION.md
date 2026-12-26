# EDAP verification record — first edition v1.0.0

**Local engineering and hosted isolated service acceptance passed on the tested code revision.** This record is scoped to a reproducible educational lab, not production approval or evidence of a public asset download. Linux x86-64, CPython 3.12.16; DuckDB 2.0.1, Polars 2.2.0, PyArrow 25.0.1, dlt 1.33.0, dbt-core 1.12.8, dbt-duckdb 1.12.0, PyIceberg 0.12.0, separate API lock and independently constrained Airflow 3.4.1 freeze (139 pins). Each environment installed from the package registry with pip cache disabled in a fresh extracted workspace; no previous environment or extension cache used. Official constraints retrieved and signed Avro/DuckLake/Iceberg/HTTPFS/PostgreSQL extension installation repeated. Initial clean preflight failed because Avro was missing; setup and CI fixed, then preflight and full retry passed. The isolated retry used the newly installed environments, not a prior author's environment.

## Reproduce

Follow README.md, install the exact three independent locks (Airflow only for that profile), and the matching CLI. The following were executed, using fresh output directories. The progressive command sequence is included in scripts/reader_walkthrough.sh (the same 69 commands, with location normalized for reader use).

```bash
python -m pip check
python scripts/check_environment.py
python scripts/validate_contract.py
.venv-api/bin/python -m pip check
python -c "import duckdb; duckdb.connect().execute('SET allow_unsigned_extensions=false; INSTALL avro; INSTALL ducklake; INSTALL iceberg; INSTALL httpfs; INSTALL postgres')"
python scripts/capstone.py --api-python .venv-api/bin/python --output data/ch10_capstone
python scripts/verify_readiness.py --run-root data/ch10_capstone
python tests/test_readiness.py --run-root data/ch10_capstone
python tests/test_capstone_diagnostics.py --run-root data/ch10_capstone
python scripts/verify_readiness.py --run-root data/ch10_capstone --require-production
# The last command deliberately exits 2; not a successful production gate.
bash scripts/reader_walkthrough.sh
python benchmarks/pipeline.py --source data/raw --batches data/ch05_integrated_batches --output data/pipeline_phase22 --repeats 5
python tests/test_pipeline_benchmark.py data/pipeline_phase22/pipeline_report.json
python benchmarks/pipeline.py --compare benchmarks/reference/ch05_pipeline/baseline.json data/pipeline_phase22/pipeline_report.json
.venv-airflow/bin/python -m pip check
.venv-airflow/bin/python tests/test_airflow_graph.py
```

The capstone passed all 20 stages in one fresh retry; readiness verifier and six incorrect-evidence controls passed. Exact 100,001 sales facts, 100,323 movements, net sales USD 36,336,397.55, 19 dbt models, 31 tests, 11 marts, 15 metrics and three local Iceberg products. Native API and staging pass: authorized S01 7,461 lines/USD 2,749,671.69; denied requests and overload recovery checked; local restore plus authenticated smoke 1.0979 s and restart 0.6344 s. Closed-loop local reliability returned 40/40 successful at one client, 30/120 at four and 26/120 at eight; remaining 503s were admitted overload rejections, not production availability proof. Same-engine rehearsal only.

Unchanged query gate passed: baseline P95 11.000 ms, materialized P95 3.848 ms; measured 64 MiB spills 7,995,392 and 14,778,368 bytes. Five independent pipeline trials produced initialization P50 8.143 s/P95 9.761 s (~24,617 input records/s); raw report and duplicate/replay/negative-gate assertions passed, including unchanged 50% same-profile relative policy comparison. Pipeline spill unmeasured; five-trial P95 maximum, not a stable tail estimate or production SLA. Prior failed runs are not erased. See docs/evidence/phase22_local_receipt.json and benchmarks/reference/ch05_pipeline/phase22_candidate.json. Airflow 3.4.1 lock installed, isolated SQLite metadata migration, DAG discovery with no import errors and installed graph checks passed; not PostgreSQL-backed scheduler execution.

## Historical local-only limitations (superseded by hosted evidence below)

The original fresh-reader execution lacked Docker. These service checks were
therefore blocked locally, not passed by the local capstone. Hosted acceptance
subsequently exercised the required isolated service profiles. Full
six-resource PostgreSQL extraction is not promised by the sales-only teaching
lab; local full six-source file ingestion passed. IdP/TLS/IAM, distributed
alert routing, representative capacity/SLA, independent target-version
migration and off-host recovery remain separate real-deployment gates.
Optional MotherDuck local export verified; no remote token, cloud query or paid
account used. No full manuscript, private editorial register, generated
databases/keys/virtual environments, customer data or live secrets bundled.

## Hosted verification update — first private runner
On the uploaded rc.1 source tree, GitHub Actions run
[51913186676](https://github.com/xtovadking/duckdb-engineering/actions/runs/51913186676)
tested revision `801ea9b6a2aa8dc079d4cc8613fc738e0739a599`: both jobs and all
20 capstone stages passed. The actual Docker container became healthy and
reproduced S01 7,461 lines / USD 2,749,671.69; missing token 401, cross-store
403, unauthorized metrics 403, authorized metrics 200, source unchanged.
Six deliberately inconsistent readiness receipts were rejected. The isolated
Airflow 3.4.1 graph passed, not actual scheduler execution. The runner produced
a temporary 76,612,202-byte image artifact (not a public edition download).
The existing local evidence remains scoped to its original revision.
The next development revision adds Node.js 24-compatible workflow actions,
actual container restriction/failure controls and four live service profiles.
These added checks were subsequently executed on the next source revision; see the following section.
No production or public release approval follows from the first hosted run.


## Hosted verification update — complete isolated lab suite

Tested code commit: `b45380ccfa98d70da5af9ceea5eb9175104d7bdc`, source tree
`59755cf85d08437fc3d67a8576c0a0b7dff2737a`. The following subsequent documentation and evidence additions do not change the executable code, configurations, locks, workflows or fixtures tested at that revision.

- [Serving CI #2](https://github.com/xtovadking/duckdb-engineering/actions/runs/51914930577): both jobs succeeded. All 20 capstone stages and six negative readiness controls; isolated Airflow graph; real Docker read-only mounts, non-root UID, zero effective capabilities, no-new-privileges, memory/CPU/PID limits, forced container failure/restart and repeated authorized/denied API requests. S01 7,461 sales lines, USD 2,749,671.69, 401/403 unauthorized controls, source unchanged. Local restoration plus smoke 0.7369 s; local restart 0.3749 s. Container build image ID `sha256:3ac8f2323551c144a8302b9c271fdd4490967a282d73ef00918f7500b9248062`.
- [Live service CI #1](https://github.com/xtovadking/duckdb-engineering/actions/runs/51915174460): all four selected jobs passed and each produced a checksum-verified artifact. PostgreSQL sales-source dlt read, server write denial and keyset parity (100,000 rows, USD 36,336,360.55); S3 valid PUT/GET/list, wrong credential rejection and exact parity; shared DuckLake nonconflicting appends, snapshot isolation, conflicting correction refusal and fresh replay; Iceberg REST authenticated writes, two committed snapshots and fresh-client exact row parity; real PostgreSQL-backed Airflow 3.4.1 schedule, five tasks per valid run, identical replay, retry then failure on drift, no publication or pointer advance, worker restart and successful replay. Post-recovery 100,001 sales lines, USD 36,336,397.55 and 100,323 inventory movements.
- PostgreSQL 17.12 image registry digest `sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57`; SeaweedFS 4.59 `sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef`; Python base image `sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2`.
- Reproduce with the two workflow files: serving (push or workflow_dispatch) and live service (workflow_dispatch, profile all). Each live job uses a disposable host and synthetic data. Compact receipt `docs/evidence/phase22_hosted_receipt.json`; four artifact digests and result excerpts included. Individual steps and run mode are recorded; skipped image-package steps in the push run are not tests.
- This validates the promised teaching lab, not production operation: organization-specific IdP/TLS/IAM, multi-host/off-site disaster recovery, independent engine upgrade, sustained load/SLA and real MotherDuck cloud remain outside executed acceptance. Pipeline spill was not instrumented in the five-trial pipeline benchmark; query spill was independently measured. Do not submit until the public edition-specific ZIP and matching checksum are verified signed-out. See the edition-specific release verification summary for the archive digest, final revision and public distribution status.


## Reader-package replay and 20-trial benchmark

The separately versioned rc.2 archive (SHA-256 `0a57ca764ee67adf03e6a2b8f859e67dc7d1edaa12bc34c2ae749169b8dc8134`) was extracted
into a new disposable directory with a fresh home directory and no reused
venv or package/extension cache. The README installation, exact core/API/CLI
setup, dependency and signed-extension checks, all 20 capstone stages, six
negative readiness controls, intentional production refusal (exit 2), and all
69 bundled principal reader walkthrough commands completed successfully. The
independently resolved Airflow lock and actual scheduler were verified by the
hosted runs above. The documentation-only follow-up commit
`35218a543475668daff883aa1b4375a1748926e0` also passed both serving jobs in
[run 51916798015](https://github.com/xtovadking/duckdb-engineering/actions/runs/51916798015).
The final edition updates documentation, evidence, and the source checksum
manifest only after this replay; it does not modify tested executable sources,
dependencies, workflow definitions, or synthetic fixtures.

Run from a clean root after the chapter 5 fixtures exist:

```bash
python benchmarks/pipeline.py --source data/raw --batches data/ch05_integrated_batches --output data/pipeline_20 --repeats 20
python tests/test_pipeline_benchmark.py data/pipeline_20/pipeline_report.json
```

Observed independent stage timings (fresh per trial, no OS cache purge):

| Stage | Independent trials | P50 seconds | P95 seconds | Peak sampled process-tree RSS bytes |
|---|---:|---:|---:|---:|
| incremental_01 | 20 | 4.200 | 4.752 | 385,712,128 |
| incremental_02 | 20 | 3.547 | 3.995 | 384,794,624 |
| initialize | 20 | 8.115 | 8.830 | 430,477,312 |
| replay_02 | 20 | 0.939 | 1.295 | 176,824,320 |

The raw report in `benchmarks/reference/ch05_pipeline/phase22_20_trial.json`
contains all 80 measured stage samples, source hashes, actual interpreter/host
details, correctness totals, replay checks and sampled RSS. The raw timing,
parity, replay and deliberately failing regression-gate tests completed.
Median initialization throughput was 24,702 input records/second
across the six source tables, not a universal end-user workload guarantee.
The 20-trial run is a distinct measurement, not a comparison against the
historical five-trial maximum. Pipeline-specific spill was not instrumented;
actual query spill was independently measured in the query lab. Neither the
20 trials nor isolated hosted recovery certify sustained production capacity,
security, distributed alerting, off-host disaster recovery, independently
versioned upgrades, or optional live MotherDuck access. See the release
verification summary for the exact edition-archive identity and any distribution
checks.
