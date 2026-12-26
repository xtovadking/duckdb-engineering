"""Assert real scheduler retry/rejection of invalid input and immutable publication."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
import uuid

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from test_dag import TASKS, cli


def verify(airflow: Path, output: Path, timeout: int) -> None:
    root = Path(os.environ["EDAP_GOVERNED_RELEASE_ROOT"])
    run_root = Path(os.environ["EDAP_RUN_ROOT"])
    pointer = root / "CURRENT.json"
    before = pointer.read_bytes()
    run_id = "manual__edap_invalid_" + uuid.uuid4().hex
    cli(airflow, "dags", "trigger", "edap_daily", "--run-id", run_id)
    deadline = time.monotonic() + timeout
    history: list[dict[str, str]] = []
    while time.monotonic() < deadline:
        rows = json.loads(cli(airflow, "tasks", "states-for-dag-run", "edap_daily", run_id, "-o", "json"))
        states = {row["task_id"]: row["state"] for row in rows}
        if not history or states != history[-1]:
            history.append(states)
            print("Actual scheduler states:", states, flush=True)
        assert pointer.read_bytes() == before, "Invalid candidate advanced the publication pointer"
        assert states.get("publish") != "success", "Invalid candidate published"
        if set(states) == TASKS and states.get("ingest") == "failed" and all(
            states[t] == "upstream_failed" for t in TASKS - {"ingest"}
        ):
            break
        time.sleep(3)
    else:
        raise TimeoutError("Expected ingest failure and all downstream tasks upstream_failed")
    assert any(state.get("ingest") == "up_for_retry" for state in history), "No actual scheduler retry was observed"
    receipt = run_root / hashlib.sha256(("edap_daily:" + run_id).encode()).hexdigest() / "published.json"
    assert not receipt.exists(), "An invalid run produced a published receipt"
    output.mkdir(parents=True, exist_ok=False)
    (output / "failure_evidence.json").write_text(
        json.dumps({"run_id": run_id, "states": history, "pointer_sha256": hashlib.sha256(before).hexdigest(),
                    "publication_unchanged": True, "retry_observed": True}, indent=2) + "\n"
    )
    print("PASS actual scheduler retry and failure, no publication, pointer unchanged")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--airflow", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=540)
    args = parser.parse_args()
    verify(args.airflow.resolve(), args.output, args.timeout)
