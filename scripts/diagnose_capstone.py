"""Read-only diagnosis of a completed or interrupted local capstone."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from lakehouse_release import current as lake_current
from governed_release import current as governed_current
from publish_files import read_current, sha256

REQUIRED = {"core_lock","api_lock","core_dependencies","api_dependencies","extension_preflight",
            "fixture","fixture_quality","pipeline","cross_engine_lineage","lakehouse","performance",
            "engine_security","api","pinned_readers","alerts","service_diagnostics","recovery",
            "upgrade","reliability","staged_serving"}

def diagnose(root, max_age_seconds=86400, as_of=None, record=None):
    clock = as_of or datetime.now(timezone.utc)
    if clock.tzinfo is None or max_age_seconds <= 0:
        raise ValueError("Use timezone-aware clock and positive age budget")
    result = {"profile":"local_synthetic_capstone","clock":clock.isoformat(),
              "clock_mode":"simulated" if as_of else "system_utc"}
    try:
        r = record if record is not None else json.loads((root/"capstone_report.json").read_text())
        states = {s["name"]:s["status"] for s in r["stages"]}
        result["stage_status"] = states
        result["pending_service_gates"] = r["pending_service_gates"]
        if (r["status"] != "passed_local" or set(states) != REQUIRED
                or len(states) != len(r["stages"]) or any(s != "passed" for s in states.values())):
            result.update(status="incomplete_or_failed", next_action="Inspect the recorded failed or unfinished stages; preserve current releases.")
            return result
        p, pm = read_current(root/"pipeline/ingestion/parquet_releases")
        g, gm = governed_current(root/"pipeline/governed")
        l, lm = lake_current(root/"lakehouse_checks/lakehouse")
        expected = r["reconciliation"]
        if not (expected["parquet_release"] == p.name
                and expected["parquet_manifest_sha256"] == sha256(p/"manifest.json")
                and expected["governed_release"] == g.name
                and expected["governed_manifest_sha256"] == sha256(g/"manifest.json")
                and gm["identity"]["input_release_id"] == p.name
                and gm["identity"]["input_manifest_sha256"] == sha256(p/"manifest.json")
                and lm["source"]["release_id"] == g.name
                and lm["source"]["manifest_sha256"] == sha256(g/"manifest.json")
                and r["lakehouse"]["release_id"] == l.name
                and r["lakehouse"]["manifest_sha256"] == sha256(l/"manifest.json")
                and pm["metrics"] == gm["metrics"] == lm["metrics"] == expected["metrics"]
                and pm["watermark"] == gm["watermark"] == lm["source"]["watermark"] == expected["watermark"]):
            raise ValueError("Release lineage, watermark or business metrics differ")
        age = (clock-datetime.fromisoformat(gm["watermark"])).total_seconds()
        result.update(status="verified_local_artifacts", watermark=gm["watermark"],
                      freshness_age_seconds=age, max_age_seconds=max_age_seconds,
                      freshness="future_watermark" if age < 0 else "stale" if age > max_age_seconds else "within_budget",
                      governed_release=g.name, lakehouse_release=l.name)
    except Exception as exc:
        result.update(status="invalid_or_unavailable", error_type=type(exc).__name__,
                      next_action="Inspect release manifests and access; do not bypass integrity validation.")
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-root",type=Path,required=True)
    p.add_argument("--max-age-seconds",type=int,default=86400)
    p.add_argument("--as-of",type=datetime.fromisoformat)
    a=p.parse_args()
    result=diagnose(a.run_root.resolve(),a.max_age_seconds,a.as_of)
    print(json.dumps(result,indent=2,sort_keys=True))
    raise SystemExit(0 if result["status"]=="verified_local_artifacts" and result["freshness"]=="within_budget"
                     else 2 if result["status"]=="verified_local_artifacts" else 1)
