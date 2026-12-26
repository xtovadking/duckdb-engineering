"""Validate the installed Airflow DAG graph; intentionally not a scheduler test."""
from importlib.metadata import version
from pathlib import Path
import runpy

ROOT = Path(__file__).resolve().parents[1]
TASKS = ("ingest", "prepare", "transform", "validate", "publish")

assert version("apache-airflow") == "3.4.1"
dag = runpy.run_path(str(ROOT / "orchestration/dags/edap_daily.py"))["dag"]
assert dag.dag_id == "edap_daily"
assert tuple(dag.task_ids) == TASKS
assert dag.max_active_runs == 1
assert all(dag.get_task(t).pool == "edap_duckdb_writer" for t in TASKS)
for first, second in zip(TASKS, TASKS[1:]):
    assert dag.get_task(first).downstream_task_ids == {second}
assert not dag.get_task(TASKS[-1]).downstream_task_ids
print("PASS Airflow 3.4.1 DAG graph, five tasks, pool, ordering and active-run limit; scheduler not tested")
