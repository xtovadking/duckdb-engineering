"""Operator-only preflight; fixed SQL, no secret values or raw errors in output."""
import argparse
import json
from pathlib import Path
import sys

import duckdb
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from api.auth import load_key
from governed_release import current
from secure_analytics import load_policy,open_restricted_release

EXPECTED={"access_mode":"read_only","enable_external_access":"false","lock_configuration":"true",
          "allow_unsigned_extensions":"false","allow_community_extensions":"false",
          "allow_extension_repositories":"forbidden","autoinstall_known_extensions":"false",
          "autoload_known_extensions":"false","allow_persistent_secrets":"false",
          "allow_unredacted_secrets":"false","threads":"2"}

def diagnose(root,scratch,check_key=False):
    result={"duckdb_version":duckdb.__version__,"status":"failed"}
    stage="policy"
    try:
        load_policy()
        if check_key:
            stage="signing_key"
            load_key()
        stage="release_verification"
        release,manifest=current(root)
        result.update(release_id=release.name,watermark=manifest["watermark"])
        stage="restricted_reader"
        with open_restricted_release(root,scratch) as session:
            if session.release_id!=release.name:raise ValueError("Publication changed during preflight; retry")
            c=session.connection
            settings=dict(c.execute("SELECT name,value FROM duckdb_settings() WHERE name IN (SELECT unnest(?)) ORDER BY name",[list(EXPECTED)]).fetchall())
            if settings!=EXPECTED:raise ValueError("Unexpected serving settings")
            result["settings"]=settings
            # Catalog enumeration may itself require extension-directory access.
            # Keep this serving connection restricted and inspect inventory
            # separately in a trusted operator environment.
            result["extension_inventory"]="inspect_separately_in_operator_environment"
            stage="query"
            count=c.execute("SELECT COUNT(*) FROM analytics.fact_sales").fetchone()[0]
            if count!=manifest["metrics"]["sales_line_count"]:raise ValueError("Row count mismatch")
            result["sales_line_count"]=count
        result["status"]="ready"
        return 0,result
    except Exception:
        result["failed_stage"]=stage
        return 1,result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--scratch",type=Path,required=True)
    p.add_argument("--check-key",action="store_true",help="Also validate provisioned JWT key file without displaying it")
    a=p.parse_args()
    status,report=diagnose(a.governed_root.resolve(),a.scratch.resolve(),a.check_key)
    print(json.dumps(report,indent=2))
    raise SystemExit(status)
