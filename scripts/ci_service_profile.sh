#!/usr/bin/env bash
# Authorized disposable Linux/Compose integration lab. No external account or production target.
set -Eeuo pipefail
cd "$(dirname "$0")/.."
[[ "${EDAP_DISPOSABLE_CI:-}" == 1 ]] || { echo "Refusing: explicitly authorize disposable CI with EDAP_DISPOSABLE_CI=1" >&2; exit 2; }
profile="${1:?Choose postgres, object-storage, iceberg-rest, or airflow}"
case "$profile" in postgres|object-storage|iceberg-rest|airflow) ;; *) exit 2;; esac
[[ "$(id -u)" != 0 ]]
case "${DOCKER_HOST:-unix:///var/run/docker.sock}" in unix://*) ;; *) echo "Remote Docker endpoints are not permitted" >&2; exit 2;; esac
[[ "$(docker context inspect --format '{{.Endpoints.docker.Host}}')" == unix://* ]] || { echo "Local Docker socket required" >&2; exit 2; }
test ! -e data/raw && test ! -e data/ci-evidence || { echo "A fresh checkout is required; existing fixture/evidence not overwritten." >&2; exit 2; }
umask 077
work="$(mktemp -d "${RUNNER_TEMP:-/tmp}/edap-service-XXXXXXXX")"
project="edap-ci-$(openssl rand -hex 8)"
declare -a compose=(docker compose -p "$project")
declare -a pids=()
declare -a secret_values=()
mkdir -p data/ci-evidence
echo "Profile $profile; revision $(git rev-parse HEAD); disposable project $project"
export RUNTIME__DLTHUB_TELEMETRY=false DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_VERSION_CHECK=false POLARS_MAX_THREADS=2
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE PGHOST PGPORT PGDATABASE PGUSER PGPASSWORD PGPASSFILE
core="$PWD/.venv/bin/python"
airflow="$PWD/.venv-airflow/bin/airflow"
secret() { openssl rand -hex 24; }
mask() { secret_values+=("$1"); if [[ "${GITHUB_ACTIONS:-}" == true ]]; then printf '::add-mask::%s\n' "$1"; fi; }
stop_airflow() {
  for pid in "${pids[@]}"; do kill -TERM -- "-$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do
    for _ in {1..10}; do kill -0 -- "-$pid" 2>/dev/null || break; sleep 1; done
    kill -KILL -- "-$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  pids=()
}
cleanup() {
  rc=$?
  trap - EXIT
  set +e
  stop_airflow
  # Refuse to retain any report containing any generated credential.
  for value in "${secret_values[@]}"; do
    while IFS= read -r -d '' file; do
      if grep -Fq -- "$value" "$file"; then
        echo "Sensitive value detected in an evidence file; removing it and refusing acceptance." >&2
        rm -f -- "$file" data/ci-evidence/result.txt
        rc=1
      fi
    done < <(find data/ci-evidence -type f -print0)
  done
  if (( rc != 0 )); then
    echo "Profile failed; no passing acceptance recorded."
    if (( ${#compose[@]} > 4 )); then "${compose[@]}" ps -a; fi
    # SimpleAuthManager and service logs may contain credentials. Print only diagnostic tails
    # excluding security-sensitive lines. Never upload the raw logs or data volumes.
    for f in "$work"/airflow-*.log; do
      if [[ -f "$f" ]]; then echo "Diagnostic tail: $(basename "$f")"; grep -viE 'password|secret|token|authorization|postgresql[+:]|bearer|credential' "$f" | tail -30; fi
    done
  fi
  if (( ${#compose[@]} > 4 )); then
    "${compose[@]}" down --volumes --remove-orphans || echo "Disposable runner cleanup reported an error."
  fi
  rm -rf -- "$work"
  exit "$rc"
}
trap cleanup EXIT
docker --version
docker compose version
"$core" fixtures/generate.py --rows 100000 --seed 42 --output data/raw
"$core" scripts/verify_reference_fixture.py --input data/raw
start_compose() {
  "${compose[@]}" config --quiet
  "${compose[@]}" up -d
}
record_images() {
  "${compose[@]}" ps
  local container
  for container in $("${compose[@]}" ps -q); do
    image_id="$(docker inspect --format '{{.Image}}' "$container")"
    docker image inspect --format '{{.Id}} {{json .RepoDigests}}' "$image_id"
  done | tee data/ci-evidence/image-digests.txt
  test -s data/ci-evidence/image-digests.txt
}
wait_pg() {
  local service="$1" user="$2" db="$3"
  for _ in {1..60}; do
    if "${compose[@]}" exec -T "$service" pg_isready -q -h 127.0.0.1 -U "$user" -d "$db"; then return; fi
    sleep 2
  done
  echo "PostgreSQL $service did not become ready" >&2; return 1
}
pg_admin() {
  local service="$1" user="$2" db="$3"; shift 3
  "${compose[@]}" exec -T "$service" psql -X -v ON_ERROR_STOP=1 -U "$user" -d "$db" "$@"
}
s3_credentials() {
  export EDAP_S3_ACCESS_KEY="edap$(openssl rand -hex 8)"
  export EDAP_S3_SECRET_KEY="$(secret)"
  mask "$EDAP_S3_ACCESS_KEY"; mask "$EDAP_S3_SECRET_KEY"
  export AWS_ACCESS_KEY_ID="$EDAP_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$EDAP_S3_SECRET_KEY"
}
wait_http() {
  local url="$1"
  for _ in {1..60}; do
    if curl --silent --show-error --output /dev/null --max-time 3 "$url" 2>/dev/null; then return; fi
    sleep 2
  done
  echo "Loopback HTTP endpoint unavailable: $url" >&2; return 1
}
postgres_source() {
  export EDAP_POSTGRES_ADMIN_PASSWORD="$(secret)"; mask "$EDAP_POSTGRES_ADMIN_PASSWORD"
  local loader="$(secret)"; mask "$loader"
  compose+=(-f infra/compose.postgres.yml)
  start_compose
  wait_pg source edap_admin edap_source
  pg_admin source edap_admin edap_source <<SQL
CREATE ROLE edap_loader LOGIN PASSWORD '$loader' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT edap_source_reader TO edap_loader;
SQL
  pg_admin source edap_admin edap_source -c "COPY public.sales_lines FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')" < data/raw/sales_lines.csv
  grants="$(pg_admin source edap_admin edap_source -Atc "SELECT has_table_privilege('edap_loader','public.sales_lines','SELECT'),has_table_privilege('edap_loader','public.sales_lines','INSERT'),has_table_privilege('edap_loader','public.sales_lines','DELETE')")"
  [[ "$grants" == 't|f|f' ]]
  echo "PASS source grants SELECT, INSERT, DELETE: $grants"
  export PGHOST=127.0.0.1 PGPORT=5432 PGDATABASE=edap_source PGUSER=edap_loader PGPASSFILE="$work/source.pgpass"
  printf '%s:%s:%s:%s:%s\n' "$PGHOST" "$PGPORT" "$PGDATABASE" "$PGUSER" "$loader" > "$PGPASSFILE"
  chmod 0600 "$PGPASSFILE"
  metrics="$(pg_admin source edap_admin edap_source -Atc 'SELECT count(*),sum(quantity*unit_price-discount_amount) FROM public.sales_lines')"
  [[ "$metrics" == '100000|36336360.55' ]]
  if "${compose[@]}" exec -T -e PGPASSWORD="$loader" source psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U edap_loader -d edap_source -c 'DELETE FROM public.sales_lines WHERE false' > "$work/denied.log" 2>&1; then
    echo "Read-only PostgreSQL loader accepted write" >&2; return 1
  fi
  grep -qi 'permission denied' "$work/denied.log"
  echo "PASS PostgreSQL server denied loader write; source business metrics $metrics"
  "$core" scripts/dlt_pipeline.py postgres --batch-id pg-lab-001 --workdir data/ch05_postgres_lab
  "$core" scripts/check_ch05_postgres.py --database data/ch05_postgres_lab/ingestion.duckdb
  printf 'grants=%s\nsource_rows_and_net=%s\nserver_write_denied=true\nstatic_sales_source_parity=passed\n' "$grants" "$metrics" > data/ci-evidence/postgres-source.txt
  record_images
}
object_storage() {
  s3_credentials
  export EDAP_LAKE_ADMIN_PASSWORD="$(secret)"; mask "$EDAP_LAKE_ADMIN_PASSWORD"
  local writer="$(secret)"; mask "$writer"
  compose+=(-f infra/compose.storage.yml -f infra/compose.lakehouse.yml)
  start_compose
  wait_http http://127.0.0.1:8333/
  wait_pg lake_catalog edap_lake_admin edap_lake
  record_images
  "$core" scripts/bootstrap.py
  "$core" scripts/build_analytics.py
  mkdir -p data/ch03_lab
  "$core" - <<'PY'
import duckdb
from pathlib import Path
with duckdb.connect("data/edap.duckdb", read_only=True) as con:
    con.execute(Path("sql/03_parquet.sql").read_text())
PY
  "$core" scripts/check_ch03_s3.py
  printf 'authenticated_put_get_list=passed\nexact_row_parity=passed\ninvalid_credentials_rejected=passed\n' > data/ci-evidence/s3.txt
  pg_admin lake_catalog edap_lake_admin edap_lake <<SQL
CREATE ROLE edap_lake_writer LOGIN PASSWORD '$writer' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE edap_lake TO edap_lake_writer;
CREATE SCHEMA ducklake AUTHORIZATION edap_lake_writer;
SQL
  export PGPASSFILE="$work/lake.pgpass"
  printf '127.0.0.1:5433:edap_lake:edap_lake_writer:%s\n' "$writer" > "$PGPASSFILE"
  chmod 0600 "$PGPASSFILE"
  "$core" scripts/ducklake_concurrency.py --shared --output data/ch07_shared_concurrency
  cp data/ch07_shared_concurrency/concurrency_evidence.json data/ci-evidence/shared-ducklake.json
}
iceberg_rest() {
  s3_credentials
  compose+=(-f infra/compose.storage.yml -f infra/compose.iceberg.yml)
  start_compose
  wait_http http://127.0.0.1:8333/
  wait_http http://127.0.0.1:8181/v1/config
  record_images
  "$core" tests/test_ch06_governed.py --input data/raw --output data/ch06_governed_acceptance
  readarray -t earlier < <("$core" - <<'PY'
import hashlib, json
from pathlib import Path
receipt = Path("data/ch06_governed_acceptance/runs") / hashlib.sha256(b"edap_daily:manual__first").hexdigest() / "published.json"
data = json.loads(receipt.read_text())
print(data["release_id"])
print(data["manifest_sha256"])
PY
)
  [[ "${#earlier[@]}" == 2 ]]
  "$core" scripts/ducklake_lab.py --governed-root data/ch06_governed_acceptance/governed --previous-release "${earlier[0]}" --previous-manifest-sha256 "${earlier[1]}" --output data/ch07_ducklake_lab
  snapshot="$("$core" -c 'import json; print(json.load(open("data/ch07_ducklake_lab/snapshot_evidence.json"))["snapshots"]["correction"])')"
  [[ "$snapshot" =~ ^[0-9]+$ ]]
  "$core" scripts/iceberg_rest_lab.py --lake-dir data/ch07_ducklake_lab --snapshot "$snapshot" --output data/ch07_rest_lab
  cp data/ch07_rest_lab/rest_evidence.json data/ci-evidence/iceberg-rest.json
}
start_airflow() {
  local label="$1"
  for entry in api-server dag-processor scheduler; do
    if [[ "$entry" == api-server ]]; then
      setsid "$airflow" api-server --host 127.0.0.1 --port 8080 > "$work/airflow-$label-$entry.log" 2>&1 &
    else
      setsid "$airflow" "$entry" > "$work/airflow-$label-$entry.log" 2>&1 &
    fi
    pids+=("$!")
  done
  wait_http http://127.0.0.1:8080/
  for _ in {1..60}; do
    if "$airflow" dags list -o json > "$work/dags.json" 2>/dev/null && "$core" -c 'import json,sys; sys.exit(0 if any(r["dag_id"]=="edap_daily" for r in json.load(open(sys.argv[1]))) else 1)' "$work/dags.json"; then
      for pid in "${pids[@]}"; do kill -0 "$pid"; done
      return
    fi
    sleep 2
  done
  echo "Airflow DAG not discovered" >&2; return 1
}
airflow_live() {
  export EDAP_AIRFLOW_ADMIN_PASSWORD="$(secret)"; mask "$EDAP_AIRFLOW_ADMIN_PASSWORD"
  local metadata="$(secret)" login="$(secret)"
  mask "$metadata"; mask "$login"
  compose+=(-f infra/compose.airflow.yml)
  start_compose
  wait_pg airflow_metadata edap_airflow_admin edap_airflow
  record_images
  pg_admin airflow_metadata edap_airflow_admin edap_airflow <<SQL
CREATE ROLE edap_airflow LOGIN PASSWORD '$metadata' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE edap_airflow TO edap_airflow;
GRANT USAGE, CREATE ON SCHEMA public TO edap_airflow;
SQL
  "$core" scripts/run_pipeline.py init
  "$core" fixtures/ch05_integrated_batches.py
  "$core" scripts/run_pipeline.py run --input data/ch05_integrated_batches/batch_01
  export AIRFLOW_HOME="$PWD/data/airflow_service_ci"
  mkdir -p "$AIRFLOW_HOME"
  export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
  export AIRFLOW__CORE__EXECUTOR=LocalExecutor AIRFLOW__CORE__LOAD_EXAMPLES=False
  export AIRFLOW__CORE__PARALLELISM=2 AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=2
  export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://edap_airflow:$metadata@127.0.0.1:5434/edap_airflow"
  mask "$AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
  export AIRFLOW__API__HOST=127.0.0.1 AIRFLOW__API__BASE_URL=http://127.0.0.1:8080
  export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8080/execution/
  export AIRFLOW__API_AUTH__JWT_SECRET="$(secret)" AIRFLOW__API__SECRET_KEY="$(secret)"
  mask "$AIRFLOW__API_AUTH__JWT_SECRET"; mask "$AIRFLOW__API__SECRET_KEY"
  export AIRFLOW__CORE__FERNET_KEY="$("$PWD/.venv-airflow/bin/python" -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
  mask "$AIRFLOW__CORE__FERNET_KEY"
  export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=edap:admin
  export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$work/airflow-passwords.json"
  printf '{"edap":"%s"}\n' "$login" > "$AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"
  export EDAP_ROOT="$PWD" EDAP_PYTHON="$core"
  export EDAP_INGESTION_WORKDIR="$PWD/data/ch05_pipeline" EDAP_RUN_ROOT="$PWD/data/ch06_runs"
  export EDAP_GOVERNED_RELEASE_ROOT="$PWD/data/ch06_governed_releases"
  export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02"
  "$airflow" db migrate
  "$airflow" pools set edap_duckdb_writer 1 "EDAP native file ownership"
  "$airflow" dags list-import-errors --local -o json
  start_airflow initial
  "$core" tests/test_dag.py --airflow "$airflow" --output data/ch06_airflow_acceptance --timeout 480
  cp data/ch06_airflow_acceptance/dag_evidence.json data/ci-evidence/airflow-success-replay.json
  sha256sum "$EDAP_GOVERNED_RELEASE_ROOT/CURRENT.json" > "$work/pointer.sha256"
  stop_airflow
  export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_drift"
  start_airflow invalid
  "$core" scripts/ci_airflow_failure.py --airflow "$airflow" --output data/ch06_airflow_failure --timeout 540
  cp data/ch06_airflow_failure/failure_evidence.json data/ci-evidence/airflow-failure.json
  sha256sum -c "$work/pointer.sha256"
  stop_airflow
  export EDAP_BATCH_DIR="$PWD/data/ch05_integrated_batches/batch_02"
  start_airflow recovery
  "$core" tests/test_dag.py --airflow "$airflow" --output data/ch06_airflow_recovery --timeout 480
  sha256sum -c "$work/pointer.sha256"
  "$core" scripts/governed_release.py --root "$EDAP_GOVERNED_RELEASE_ROOT"
  "$core" - <<'PY'
import json, os
from pathlib import Path
from decimal import Decimal
import duckdb
root = Path(os.environ["EDAP_GOVERNED_RELEASE_ROOT"])
release = json.loads((root/"CURRENT.json").read_text())["release_id"]
with duckdb.connect(str(root/release/"governed.duckdb"),read_only=True) as con:
    totals = con.execute("SELECT sales_line_count, net_sales, inventory_movement_count FROM analytics.business_kpis").fetchone()
assert totals == (100001, Decimal("36336397.55"), 100323), totals
print("PASS post-recovery business metrics:", totals)
PY
  cp data/ch06_airflow_recovery/dag_evidence.json data/ci-evidence/airflow-recovery.json
  stop_airflow
}
case "$profile" in
  postgres) postgres_source ;;
  object-storage) object_storage ;;
  iceberg-rest) iceberg_rest ;;
  airflow) airflow_live ;;
esac
printf 'profile=%s\ncommit=%s\nstatus=passed\n' "$profile" "$(git rev-parse HEAD)" > data/ci-evidence/result.txt
echo "PASS live profile $profile; production authorization remains separate."
