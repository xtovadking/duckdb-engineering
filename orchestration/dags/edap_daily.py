"""Manual local EDAP workflow; configured Airflow worker owns the POSIX filesystem."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="edap_daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries":2, "retry_delay":timedelta(minutes=2),
                  "execution_timeout":timedelta(minutes=30)},
) as dag:
    def stage(name):
        return BashOperator(
            task_id=name,
            bash_command='set -eu; exec "$EDAP_PYTHON" "$EDAP_ROOT/scripts/workflow_step.py" '+name,
            env={"EDAP_RUN_ID":"{{ run_id }}"},
            append_env=True,
            pool="edap_duckdb_writer",
            pool_slots=1,
            do_xcom_push=False,
            skip_on_exit_code=None,
        )

    ingest=stage("ingest")
    prepare=stage("prepare")
    transform=stage("transform")
    validate=stage("validate")
    publish=stage("publish")
    ingest >> prepare >> transform >> validate >> publish
