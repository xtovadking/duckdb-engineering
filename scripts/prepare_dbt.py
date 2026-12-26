"""Create a private dbt candidate from a fully published Chapter 5 snapshot."""
import argparse
import json
from pathlib import Path
import shutil

from run_pipeline import writer_lock, connect, checkpoint
from full_release import metric_document
from publish_files import read_current, compare_source, sha256

def prepare(workdir, candidate):
    workdir, candidate = workdir.resolve(), candidate.resolve()
    if candidate == workdir or workdir in candidate.parents:
        raise ValueError("Candidate must be outside the ingestion workdir")
    with writer_lock(workdir):
        with connect(workdir, True) as con:
            base, fence, last = checkpoint(con)
            pending = con.execute("""SELECT count(*) FROM edap_meta.pipeline_batches
                WHERE status IN ('landing','landed','committed')""").fetchone()[0]
            if pending:
                raise ValueError("Complete or recover pending ingestion first")
            release, manifest = read_current(workdir / "parquet_releases")
            if (manifest.get("pipeline_kind") != "edap_incremental_v1"
                    or manifest["base_manifest_sha256"] != base
                    or manifest["commit_batch_id"] != last
                    or manifest["watermark"] != fence.isoformat()
                    or manifest["metrics"] != metric_document(con)):
                raise ValueError("Published release does not match checkpoint")
            compare_source(con, release, manifest)
            if last and con.execute("SELECT status FROM edap_meta.pipeline_batches WHERE batch_id=?", [last]).fetchone() != ("published",):
                raise ValueError("Checkpoint not marked published")
        source = workdir / "ingestion.duckdb"
        if source.with_suffix(".duckdb.wal").exists():
            raise ValueError("Source still has a WAL; close and checkpoint writer")
        record = {"release_id": release.name,
                  "manifest_sha256": sha256(release / "manifest.json"),
                  "source_database_sha256": sha256(source),
                  "metrics": manifest["metrics"]}
        candidate.mkdir(parents=True, exist_ok=False)
        try:
            db = candidate / "edap.duckdb"
            shutil.copyfile(source, db)
            if sha256(db) != record["source_database_sha256"]:
                raise ValueError("Snapshot copy hash mismatch")
            (candidate / "input_release.json").write_text(json.dumps(record, sort_keys=True, indent=2)+"\n")
        except Exception:
            shutil.rmtree(candidate)
            raise
    return db

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workdir", type=Path, required=True)
    p.add_argument("--candidate", type=Path, required=True)
    a = p.parse_args()
    print(prepare(a.workdir, a.candidate))
