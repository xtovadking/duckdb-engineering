"""Allow-listed structured JSON events; never emit raw SQL, claims, headers or exceptions."""
import json
from datetime import datetime,timezone

FIELDS={
    "http_request": {"request_id","route","status","duration_ms","release_id"},
    "query_completed": {"request_id","release_id","outcome","duration_ms","result_rows"},
    "alert_transition": {"alert","active"},
    "release_observed": {"run_id","batch_id","release_id","sales_line_count","inventory_movement_count","watermark","watermark_age_seconds","duration_ms","outcome"},
    "release_check_failed": {"outcome","duration_ms","error_code"},
    "release_freshness_alert": {"active","watermark_age_seconds","limit_seconds","simulated_clock"},
}
def emit(logger,event,**fields):
    if event not in FIELDS or set(fields)-FIELDS[event]:
        raise ValueError("Unapproved telemetry fields")
    logger.info(json.dumps({"timestamp":datetime.now(timezone.utc).isoformat(),"event":event,**fields},
                           sort_keys=True,separators=(",",":"),allow_nan=False))
