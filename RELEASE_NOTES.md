# DuckDB Engineering — first edition v1.0.0

Xto Vadking. First-edition companion archive: `EDAP-Companion-Engineering-v1.0.0.zip`.
Use the named release asset, not the automatically generated source archive.
The v1.0.0 release page and its published SHA-256 identify the edition.

## What's included

- Complete EDAP synthetic analytics labs, executable SQL and Python, Arrow/Polars, Parquet, dlt ingestion, dbt-DuckDB, Airflow orchestration, PostgreSQL, S3-compatible storage, DuckLake, Apache Iceberg REST, FastAPI, and Docker profiles.
- Exact core, API and Airflow dependency locks, setup instructions, fixture generator, reproducible chapter commands, tests and recovery workflows.
- Fresh rc.2 reader setup, all 20 capstone stages, six negative readiness checks, 69 principal exercises and 20 independent benchmark trials (80 stage observations). All raw timing/parity/replay and negative regression-gate assertions passed. Initial local pipeline p50 8.115s and p95 8.830s for the tested seeded fixture.
- Hosted executable revision b45380ccfa98d70da5af9ceea5eb9175104d7bdc: both serving jobs and all four live service jobs succeeded; actual container restrictions and forced restart, PostgreSQL source permissions, object storage authorization, shared DuckLake catalog conflict/replay, authenticated Iceberg REST and real PostgreSQL-backed Airflow recovery.
- Recovery reconciled 100,001 sales facts, 100,323 inventory movements, net sales USD 36,336,397.55. Four hosted service receipts independently matched their GitHub artifact digests. Follow-up documentation-only serving regression also passed. Edition updates preserve tested runtime code, configuration, fixtures and lock files.

## Requirements and limits

Reference Linux x86-64, Python 3.12.16, DuckDB 2.0.1, Polars 2.2.0, PyArrow 25.0.1, dlt 1.33.0, dbt-core 1.12.8, dbt-duckdb 1.12.0, PyIceberg 0.12.0, FastAPI 0.168.4, Airflow 3.4.1 (separate lock). Docker/Compose required for advanced disposable service profiles. No paid account needed for core. See README.md, VERIFICATION.md and docs/service-profiles.md.

This is a production-oriented engineering teaching lab, not production certification. Pipeline-specific spill was not measured (query spill was); organization-specific identity, network/IAM/TLS, distributed alert delivery, multi-host/off-site recovery, independent version-upgrade validation, sustained production capacity/SLA, and optional live MotherDuck remain unverified. MIT applies only to original companion code; the book and third-party works retain their respective rights.

Report issues with sanitized reproduction steps, versions and the edition tag. Never attach private data, credentials or book manuscript.
