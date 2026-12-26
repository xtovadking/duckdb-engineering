"""Chapter 5 full-domain local release; preserves the Chapter 3 reader contract."""
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import tempfile

import duckdb

from analytics_validation import calculate, require_clean, GOLDEN
from publish_files import (
    DATASETS, valid_id, source_name, export_dataset, schema, read_expr,
    verify_release, compare_source, sha256,
)

CUTOFF = json.loads(GOLDEN.read_text())["exclusive_cutoff_utc"]

def metric_document(con):
    return {k: str(v) if isinstance(v, Decimal) else v for k,v in calculate(con, CUTOFF).items()}

def publish_full(con, root, release_id, batch_id, fence, base_hash, failpoint=None):
    valid_id(release_id)
    require_clean(con)
    root.mkdir(parents=True, exist_ok=True)
    final = root / release_id
    expected = {
        "manifest_version": 1, "release_id": release_id,
        "pipeline_kind": "edap_incremental_v1",
        "source_contract_version": "1.0",
        "source_manifest_sha256": batch_id or base_hash,
        "base_manifest_sha256": base_hash,
        "commit_batch_id": batch_id,
        "watermark": fence.isoformat(),
        "duckdb_version": duckdb.__version__,
        "metrics": metric_document(con),
    }
    candidate = None
    try:
        if not final.exists():
            candidate = Path(tempfile.mkdtemp(prefix=".candidate-",dir=root))
            manifest = {**expected,"created_at":datetime.now(timezone.utc).isoformat(),"datasets":{}}
            for name,(partition,_) in DATASETS.items():
                cols = schema(con,f"SELECT * FROM {source_name(name)}")
                rows = con.sql(f"SELECT COUNT(*) FROM {source_name(name)}").fetchall()[0][0]
                files = export_dataset(con,candidate,name)
                layout = read_expr(partition)
                manifest["datasets"][name] = {
                    "schema":cols,"rows":rows,"partition_by":[partition] if partition else [],
                    "files":[{"path":p.relative_to(candidate).as_posix(),"bytes":p.stat().st_size,
                              "sha256":sha256(p),"rows":con.execute(f"SELECT COUNT(*) FROM {layout}",[str(p)]).fetchall()[0][0]} for p in files],
                }
            (candidate/"manifest.json").write_text(json.dumps(manifest,sort_keys=True,indent=2)+"\n")
            verify_release(candidate,con)
            compare_source(con,candidate,manifest)
            candidate.rename(final)
        else:
            if final.is_symlink():
                raise ValueError("Unexpected release symlink")
            manifest = verify_release(final,con)
            if any(manifest.get(k)!=v for k,v in expected.items()):
                raise ValueError("Existing incremental release does not match committed state")
            compare_source(con,final,manifest)
        if failpoint=="after_rename":
            raise RuntimeError("Injected failure after full release rename")
        pointer = {"release_id":release_id,"manifest_sha256":sha256(final/"manifest.json")}
        fd,path = tempfile.mkstemp(prefix=".current-",dir=root)
        try:
            with os.fdopen(fd,"w",encoding="utf-8") as f:
                json.dump(pointer,f,sort_keys=True)
                f.write("\n"); f.flush(); os.fsync(f.fileno())
            os.replace(path,root/"CURRENT.json")
        finally:
            Path(path).unlink(missing_ok=True)
        if failpoint=="after_pointer":
            raise RuntimeError("Injected failure after full pointer replacement")
        return pointer
    finally:
        if candidate is not None:
            shutil.rmtree(candidate,ignore_errors=True)
