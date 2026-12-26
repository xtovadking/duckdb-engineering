# Advanced service profiles — local lab only

These are reproducible provisioning procedures. The hosted isolated service profiles passed at the tested revision documented in VERIFICATION.md; a fresh operator must independently validate the target environment. Run on an authorized Docker-capable Linux host, use pinned tags and record actual image digests, verify service capabilities and permissions, and inspect logs before starting the acceptance scripts. Do not expose lab endpoints beyond loopback. The core local path requires none of these services.

## 3.4 S3-compatible storage

From the root, with the core venv and Chapter 3 sales_zstd.parquet prepared:

```bash
export EDAP_S3_ACCESS_KEY="edap-$(openssl rand -hex 8)"
export EDAP_S3_SECRET_KEY="$(openssl rand -hex 32)"
export AWS_ACCESS_KEY_ID="$EDAP_S3_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$EDAP_S3_SECRET_KEY"
unset AWS_SESSION_TOKEN
docker compose -f infra/compose.storage.yml config --quiet
docker compose -f infra/compose.storage.yml up -d
docker compose -f infra/compose.storage.yml ps
python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs; INSTALL aws')"
python scripts/check_ch03_s3.py
```

Check the SeaweedFS 4.59 mini service has created ordinary bucket edap-lab and the loopback endpoint :8333 is available. The probe creates a unique workshop prefix, lists that prefix, validates exact rows and tests invalid credentials. It prints the disposable object's path for cleanup through an authorized storage client. On a dedicated disposable profile, stop it with compose down; deleting volumes is not needed and is destructive. TLS false applies only to the isolated lab.

## 5.2 PostgreSQL source (sales only)

Use separate disposable administrator and loader credentials. Set the admin password without writing it to command history, then run:

```bash
read -rsp 'Disposable source admin password: ' EDAP_POSTGRES_ADMIN_PASSWORD; echo
export EDAP_POSTGRES_ADMIN_PASSWORD
docker compose -f infra/compose.postgres.yml up -d
docker compose -f infra/compose.postgres.yml exec source pg_isready -U edap_admin -d edap_source
psql -h 127.0.0.1 -p 5432 -U edap_admin -d edap_source
```

Run the following in the newly created empty source database, from the host repository root. Keep source static during parity testing.

```sql
CREATE ROLE edap_loader LOGIN;
GRANT edap_source_reader TO edap_loader;
\password edap_loader
\copy public.sales_lines FROM 'data/raw/sales_lines.csv' WITH (FORMAT csv, HEADER true, NULL '')
SELECT has_table_privilege('edap_loader','public.sales_lines','SELECT'),
       has_table_privilege('edap_loader','public.sales_lines','INSERT'),
       has_table_privilege('edap_loader','public.sales_lines','DELETE');
```

Expected server grants are true,false,false; check rather than assume. Use a protected libpq passfile (mode 0600, created by the operator, one entry for the loader host/port/database/user) and export its path. Never embed real credentials.

```bash
export PGHOST=127.0.0.1 PGPORT=5432 PGDATABASE=edap_source PGUSER=edap_loader
# Set PGPASSFILE to your protected loader passfile.
python scripts/dlt_pipeline.py postgres --batch-id pg-lab-001 --workdir data/ch05_postgres_lab
python scripts/check_ch05_postgres.py --database data/ch05_postgres_lab/ingestion.duckdb
```

The live verifier checks static sales-row parity, exact bounded keyset pagination and read-only attach. The server-role grant checks are separate. File ingestion covers all six resources. Do not represent the sales-only snapshot as a live six-table incremental PostgreSQL pipeline.

## 6.4–6.5 Airflow 3.4.1

Separate Python environment. The included requirements-airflow.lock was resolved under the official Airflow 3.4.1 Python 3.12 constraints on Linux x86-64. Install its exact freeze and check the graph before starting any service:

```bash
python3.12 -m venv .venv-airflow
source .venv-airflow/bin/activate
python -m pip install -r requirements-airflow.lock
python -m pip check
python tests/test_airflow_graph.py
```

The reproducible resolution command (separate fresh environment) is `python -m pip install -r requirements-airflow.in --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt`; retain the resolved freeze with verification records. The graph check is not scheduler acceptance. Prepare the independent metadata DB (not the source or lakehouse database):

```bash
read -rsp 'Disposable Airflow metadata admin password: ' EDAP_AIRFLOW_ADMIN_PASSWORD; echo
export EDAP_AIRFLOW_ADMIN_PASSWORD
docker compose -f infra/compose.airflow.yml up -d --wait
psql -h 127.0.0.1 -p 5434 -U edap_airflow_admin -d edap_airflow
```

As metadata admin, create a separate role and grant ownership of a dedicated database schema. In this fresh dedicated lab database, use the following:

```sql
CREATE ROLE edap_airflow LOGIN;
\password edap_airflow
GRANT CONNECT ON DATABASE edap_airflow TO edap_airflow;
GRANT USAGE, CREATE ON SCHEMA public TO edap_airflow;
```

Provision the SQLAlchemy PostgreSQL URL with the loader username, percent-encoded password and :5434/edap_airflow through trusted secret configuration as AIRFLOW__DATABASE__SQL_ALCHEMY_CONN. Keep it out of logs and the repository. Configure the loopback local access endpoint and strong shared API authentication configuration following the installed Airflow version’s documentation. The default SimpleAuthManager is **local evaluation only**. Do not disable authentication.

Set the trusted variables in the same environment for **all** Airflow processes before starting components:

```bash
export AIRFLOW_HOME="$PWD/data/airflow_lab"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export EDAP_ROOT="$PWD"
export EDAP_PYTHON="$PWD/.venv/bin/python"
export EDAP_INGESTION_WORKDIR="$PWD/data/ch05_pipeline"
export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02"
export EDAP_RUN_ROOT="$PWD/data/ch06_runs"
export EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_releases"
airflow db migrate
airflow pools set edap_duckdb_writer 1 "EDAP native file ownership"
```

Prepare Chapter 5 state and immutable batch_02 first. In three separate terminals with the same trusted environment and Airflow venv, launch the actual components:

```bash
airflow api-server --host 127.0.0.1 --port 8080
# second terminal
airflow dag-processor
# third terminal
airflow scheduler
```

Once DAG discovery succeeds, in a fourth terminal with the same environment:

```bash
airflow dags list-import-errors
airflow dags unpause edap_daily
airflow dags trigger edap_daily --run-id manual__edap_lab
airflow tasks states-for-dag-run edap_daily manual__edap_lab -o json
# Fresh run IDs, actual scheduler and persisted five-task states:
python tests/test_dag.py --airflow .venv-airflow/bin/airflow --output data/ch06_airflow_acceptance
```

Retain logs and successful receipts; the automated runner checks success and identical replay. The hosted Airflow acceptance separately observed actual scheduler retry, invalid candidate failure, unchanged publication pointer and successful recovery. The local fault tests alone are not scheduler evidence. Multi-host scheduler concurrency is a separate deployment concern. Stop the three foreground processes deliberately after completion; stop only the disposable metadata profile.

## 7.3 Shared DuckLake

Set EDAP_LAKE_ADMIN_PASSWORD securely; reuse the dedicated local object service with a distinct ducklake prefix. Start infra/compose.lakehouse.yml; use psql at :5433/edap_lake as edap_lake_admin. Provision:

```sql
CREATE ROLE edap_lake_writer LOGIN;
\password edap_lake_writer
GRANT CONNECT ON DATABASE edap_lake TO edap_lake_writer;
CREATE SCHEMA ducklake AUTHORIZATION edap_lake_writer;
```

Use an operator-owned PGPASSFILE (0600) for edap_lake_writer, not the admin password. Confirm edap-lab and the authorized ducklake/ prefix; matching extensions must be available.

```bash
python scripts/ducklake_concurrency.py --shared --output data/ch07_shared_concurrency
```

The helper binds the S3 secret and PostgreSQL catalog in the same connection; independent sessions use the catalog. Confirm actual object writes, snapshot isolation, conflicts and replay. Cross-host validation remains separate.

## 7.4 Iceberg REST

Start storage with the REST overlay, after setting disposable credentials:

```bash
docker compose -f infra/compose.storage.yml -f infra/compose.iceberg.yml up -d
docker compose -f infra/compose.storage.yml -f infra/compose.iceberg.yml ps
python scripts/iceberg_rest_lab.py --lake-dir data/ch07_ducklake_lab --snapshot 2 --output data/ch07_rest_lab
```

Verify SeaweedFS 4.59 supports the S3_TABLE_BUCKET configuration and embedded REST at :8181; use authorized service admin commands to provision the edap-iceberg table bucket if absent (distinct from ordinary edap-lab). The helper loads matching extensions, binds separate OAuth2 and S3 secrets and creates a unique namespace; actual successful commits and fresh-client snapshot/row parity are required. Do not treat a refusal or a static YAML check as success.

## 9.3 / 10.2 serving profiles

Use the exact API quickstart in the chapter guide, or the capstone. Set EDAP_GOVERNED_ROOT, EDAP_SCRATCH_ROOT and EDAP_JWT_KEY_FILE to absolute trusted paths. The private operator key must be mode 0600 and owned by the serving identity. Generate new keys only in disposable labs. Before Compose, stop the native service and set EDAP_UID/EDAP_GID to the non-root owner and EDAP_PORT to the loopback port. Activate the API venv when running the smoke script.

```bash
export EDAP_UID="$(id -u)" EDAP_GID="$(id -g)" EDAP_PORT=8000
docker compose -f infra/compose.yml config --quiet
docker compose -f infra/compose.yml up --build --wait --wait-timeout 120
python scripts/smoke_service.py --governed-root "$EDAP_GOVERNED_ROOT" --port "$EDAP_PORT"
docker compose -f infra/compose.yml images
docker compose -f infra/compose.yml down
```

Record actual image IDs/digests, process user, read-only mounts, capabilities and limits before release. The .github/workflows/edap-ci.yml hosted run verified actual container restrictions and forced failure recovery. Local native staging evidence alone does not establish container or CI behavior.

## Documentation references

- DuckDB 2.0 installation: https://duckdb.org/docs/2.0/installation
- DuckDB S3 API: https://duckdb.org/docs/2.0/core_extensions/httpfs/s3api
- DuckDB Iceberg writing: https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg
- Airflow 3.4.1 CLI: https://airflow.apache.org/docs/apache-airflow/3.4.1/cli-and-env-variables-ref.html
- Airflow install/constraints: https://airflow.apache.org/docs/apache-airflow/stable/installation.html

## Hosted isolated acceptance profiles

The manually dispatched **EDAP live service CI** workflow is an additional
acceptance harness, not a substitute for the individual chapter instructions.
On an authorized Linux Docker runner, select `all` to exercise the four
independent jobs, or select one profile for focused diagnosis. Each job uses
a fresh generated seed-42 fixture, exact lock, unique disposable Compose
project and generated loopback credentials. The same commands can be
reproduced on a fresh disposable checkout with core/extension prerequisites
(and the separate Airflow lock for the scheduler):

```bash
EDAP_DISPOSABLE_CI=1 bash scripts/ci_service_profile.sh postgres
# Use a new disposable checkout for each of the following commands:
EDAP_DISPOSABLE_CI=1 bash scripts/ci_service_profile.sh object-storage
EDAP_DISPOSABLE_CI=1 bash scripts/ci_service_profile.sh iceberg-rest
EDAP_DISPOSABLE_CI=1 bash scripts/ci_service_profile.sh airflow
```

The PostgreSQL job tests server-side SELECT-only grants, authenticated sales
extraction, exact keyset and landing parity; object-storage tests authorized S3
operations, rejection and shared catalog transaction conflict/replay; Iceberg
REST tests two committed appends and fresh-client parity; Airflow tests actual
PostgreSQL-backed scheduling, identical replay, injected schema drift with
observed retry and blocked publication, followed by service restart and exact
business-outcome recovery. Credentials and full data volumes are never
uploaded. Compact receipts and live image identities are stored in
`data/ci-evidence/` for the job; an incomplete or failed job is not a pass.
The script tears down **only its own disposable Compose project**, including its
temporary named volumes; never use it against an existing/shared deployment.
Selecting one profile does not validate the others. Production IAM, external
credentials, sustained workload, cross-host recovery and cloud services
remain distinct acceptance gates.
