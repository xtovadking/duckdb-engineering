"""Local, isolated sales-only publication. One coordinated writer, not Chapter 3."""
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import tempfile

from publish_files import valid_id, sha256
from dlt_pipeline import TABLES

FIELDS = ", ".join(TABLES["sales_lines"]["columns"])

def metrics(con):
    return con.sql("""SELECT COUNT(*),
                       COALESCE(SUM(quantity * unit_price - discount_amount), 0)
                       FROM staging.sales_lines""").fetchall()[0]

def verify_candidate(con, directory, release_id, batch_id, watermark):
    manifest = json.loads((directory / "manifest.json").read_text())
    file = directory / "sales_lines.parquet"
    if set(p.name for p in directory.iterdir()) != {"manifest.json", "sales_lines.parquet"}:
        raise ValueError("Unexpected release file set")
    if (manifest["kind"], manifest["release_id"], manifest["batch_id"], manifest["watermark"]) != (
        "edap_sales_delta_lab", release_id, batch_id, watermark.isoformat()
    ):
        raise ValueError("Release identity mismatch")
    if file.is_symlink() or manifest["sha256"] != sha256(file) or manifest["bytes"] != file.stat().st_size:
        raise ValueError("Release file integrity failure")
    actual = con.execute("""SELECT COUNT(*), COALESCE(SUM(quantity*unit_price-discount_amount), 0)
                             FROM read_parquet(?)""", [str(file)]).fetchall()[0]
    if actual != metrics(con) or actual != (manifest["rows"], Decimal(manifest["net_sales"])):
        raise ValueError("Candidate metric mismatch")
    schema = con.execute(f"DESCRIBE SELECT {FIELDS} FROM read_parquet(?)", [str(file)]).fetchall()
    actual_schema = [[row[0],row[1]] for row in schema]
    source_schema = [[row[0],row[1]] for row in con.sql(f"DESCRIBE SELECT {FIELDS} FROM staging.sales_lines").fetchall()]
    if actual_schema != source_schema or manifest["schema"] != source_schema:
        raise ValueError("Candidate schema mismatch")
    differences = con.execute(f"""
        SELECT COUNT(*) FROM (
          (SELECT {FIELDS} FROM staging.sales_lines
           EXCEPT ALL SELECT {FIELDS} FROM read_parquet(?))
          UNION ALL
          (SELECT {FIELDS} FROM read_parquet(?)
           EXCEPT ALL SELECT {FIELDS} FROM staging.sales_lines)
        )
    """, [str(file), str(file)]).fetchall()[0][0]
    if differences:
        raise ValueError("Candidate row mismatch")
    return manifest

def publish_sales(con, root: Path, release_id, batch_id, watermark, failpoint=None):
    valid_id(release_id)
    root.mkdir(parents=True, exist_ok=True)
    final = root / release_id
    candidate = None
    try:
        if not final.exists():
            candidate = Path(tempfile.mkdtemp(prefix=".candidate-", dir=root))
            file = candidate / "sales_lines.parquet"
            con.execute(f"COPY (SELECT {FIELDS} FROM staging.sales_lines ORDER BY order_id,line_number) TO ? (FORMAT parquet, COMPRESSION zstd)", [str(file)])
            rows, net = metrics(con)
            schema = [[r[0],r[1]] for r in con.sql(f"DESCRIBE SELECT {FIELDS} FROM staging.sales_lines").fetchall()]
            manifest = {"kind": "edap_sales_delta_lab", "release_id": release_id,
                        "batch_id": batch_id, "watermark": watermark.isoformat(),
                        "rows": rows, "net_sales": str(net), "schema": schema,
                        "sha256": sha256(file), "bytes": file.stat().st_size}
            (candidate / "manifest.json").write_text(json.dumps(manifest, sort_keys=True, indent=2)+"\n")
            verify_candidate(con, candidate, release_id, batch_id, watermark)
            candidate.rename(final)
        else:
            if final.is_symlink():
                raise ValueError("Unexpected release symlink")
            verify_candidate(con, final, release_id, batch_id, watermark)
        if failpoint == "after_rename":
            raise RuntimeError("Injected failure after candidate rename")
        pointer = {"release_id": release_id, "manifest_sha256": sha256(final / "manifest.json")}
        fd, path = tempfile.mkstemp(prefix=".current-", dir=root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(pointer, f, sort_keys=True)
                f.write("\n"); f.flush(); os.fsync(f.fileno())
            os.replace(path, root / "CURRENT.json")
        finally:
            Path(path).unlink(missing_ok=True)
        if failpoint == "after_pointer":
            raise RuntimeError("Injected failure after pointer replacement")
        return pointer
    finally:
        if candidate is not None:
            shutil.rmtree(candidate, ignore_errors=True)

def read_sales_pointer(root):
    """Validate the local pointer/digest/file before reading, without staging."""
    pointer = json.loads((root / "CURRENT.json").read_text())
    release = root / valid_id(pointer["release_id"])
    manifest_path = release / "manifest.json"
    if sha256(manifest_path) != pointer["manifest_sha256"]:
        raise ValueError("Pointer manifest checksum mismatch")
    manifest = json.loads(manifest_path.read_text())
    file = release / "sales_lines.parquet"
    if manifest["kind"] != "edap_sales_delta_lab" or manifest["release_id"] != pointer["release_id"]:
        raise ValueError("Pointer release identity mismatch")
    if file.stat().st_size != manifest["bytes"] or sha256(file) != manifest["sha256"]:
        raise ValueError("Published file checksum mismatch")
    return manifest, file
