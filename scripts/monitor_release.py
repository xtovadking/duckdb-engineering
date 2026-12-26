"""Observe verified governed release freshness and data counts; fail without leaking errors."""
import argparse
from datetime import datetime,timezone
import logging
from pathlib import Path
from time import perf_counter
from governed_release import current
from telemetry import emit

def observe(root,logger,limit_seconds,as_of=None):
    if limit_seconds<=0 or (as_of is not None and as_of.utcoffset() is None):
        raise ValueError("Positive freshness limit and timezone-aware clock required")
    start=perf_counter()
    try:
        release,m=current(root)
        watermark=datetime.fromisoformat(m["watermark"])
        now=as_of if as_of is not None else datetime.now(timezone.utc)
        age=(now-watermark).total_seconds()
        if age<0:raise ValueError("Watermark in future")
        record={"run_id":m["run_id"],"batch_id":m["identity"]["input_release_id"].removeprefix("batch-"),
                "release_id":release.name,"sales_line_count":m["metrics"]["sales_line_count"],
                "inventory_movement_count":m["metrics"]["inventory_movement_count"],
                "watermark":watermark.isoformat(),"watermark_age_seconds":age,
                "duration_ms":round((perf_counter()-start)*1000,3),"outcome":"verified"}
        emit(logger,"release_observed",**record)
        active=age>limit_seconds
        emit(logger,"release_freshness_alert",active=active,watermark_age_seconds=age,
             limit_seconds=limit_seconds,simulated_clock=as_of is not None)
        return 2 if active else 0
    except Exception:
        emit(logger,"release_check_failed",outcome="error",duration_ms=round((perf_counter()-start)*1000,3),
             error_code="RELEASE_VERIFICATION_FAILED")
        return 1

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--max-age-seconds",type=int,default=86400)
    p.add_argument("--as-of",type=datetime.fromisoformat,help="Synthetic replay clock; explicitly labeled")
    a=p.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(message)s")
    raise SystemExit(observe(a.governed_root,logging.getLogger("edap.monitor"),a.max_age_seconds,a.as_of))
