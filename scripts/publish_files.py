"""Publish one validated, immutable local EDAP dimensional Parquet snapshot."""
import argparse
import hashlib
import json
import os
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

import duckdb
from bootstrap import ROOT, reconcile
from validate_fixture import validate
from analytics_validation import load_golden, calculate, compare, require_clean, validate_reports

DATASETS = {
    "fact_sales": ("store_id", "store_id, sales_date, order_id, line_number"),
    "fact_inventory_movements": ("store_id", "store_id, movement_date, movement_id"),
    "dim_product": (None, "product_id"),
    "dim_store": (None, "store_id"),
    "dim_customer": (None, "customer_id"),
    "dim_date": (None, "date_key"),
}

def sha256(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def valid_id(release_id):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", release_id):
        raise ValueError("Invalid release id")
    return release_id

def schema(con, query, args=None):
    return [[r[0], r[1]] for r in con.execute("DESCRIBE " + query, args or []).fetchall()]

def canonical_projection(columns):
    # Only names from the trusted source/manifest schema are used; identifiers are escaped.
    return ", ".join('"' + col[0].replace('"', '""') + '"' for col in columns)

def source_name(name):
    if name not in DATASETS:
        raise ValueError(f"Unknown dataset: {name}")
    return f"analytics.{name}"

def export_dataset(con, candidate, name):
    partition, order = DATASETS[name]
    dest = candidate / name
    if partition:
        target = dest
        options = f"FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384, PARTITION_BY ({partition})"
    else:
        dest.mkdir()
        target = dest / "data.parquet"
        options = "FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 16384"
    con.execute(f"COPY (SELECT * FROM {source_name(name)} ORDER BY {order}) TO ? ({options})", [str(target)])
    return sorted(dest.rglob("*.parquet"))

def verified_paths(release, name, files):
    paths = []
    for item in files:
        relative = PurePosixPath(item["path"])
        if (relative.is_absolute() or ".." in relative.parts or
            not relative.parts or relative.parts[0] != name or relative.suffix != ".parquet"):
            raise ValueError("Invalid manifest file path")
        path = release.joinpath(*relative.parts)
        if path.is_symlink() or any(p.is_symlink() for p in path.parents if p != release.parent):
            raise ValueError("Symlink not permitted in a release")
        if not path.is_file() or path.stat().st_size != item["bytes"] or sha256(path) != item["sha256"]:
            raise ValueError(f"Missing or corrupt file: {relative}")
        paths.append(str(path))
    if not paths or len(paths) != len(set(paths)):
        raise ValueError(f"Empty or duplicate file list: {name}")
    return paths

def read_expr(partition):
    return f"read_parquet(?, hive_partitioning={'true' if partition else 'false'})"

def verify_release(release, con=None, expected_hash=None):
    release = release.resolve()
    manifest_file = release / "manifest.json"
    if expected_hash is not None and sha256(manifest_file) != expected_hash:
        raise ValueError("Manifest hash mismatch")
    manifest = json.loads(manifest_file.read_text())
    if manifest["manifest_version"] != 1 or set(manifest["datasets"]) != set(DATASETS):
        raise ValueError("Invalid release manifest")
    entries = [item["path"] for d in manifest["datasets"].values() for item in d["files"]]
    actual = {p.relative_to(release).as_posix() for p in release.rglob("*") if p.is_file() or p.is_symlink()}
    if len(entries) != len(set(entries)) or actual != set(entries) | {"manifest.json"}:
        raise ValueError("Release file set differs from manifest")
    own = con is None
    if own:
        con = duckdb.connect(":memory:")
    try:
        for name, d in manifest["datasets"].items():
            if d["partition_by"] != ([DATASETS[name][0]] if DATASETS[name][0] else []):
                raise ValueError(f"Unexpected partition specification: {name}")
            files = verified_paths(release, name, d["files"])
            expr = read_expr(bool(d["partition_by"]))
            total = 0
            for path, item in zip(files, d["files"]):
                actual_schema = schema(con, f"SELECT * FROM {expr}", [path])
                if sorted(actual_schema) != sorted(d["schema"]):
                    raise ValueError(f"Schema mismatch: {item['path']}")
                count = con.execute(f"SELECT COUNT(*) FROM {expr}", [path]).fetchone()[0]
                if count != item["rows"]:
                    raise ValueError(f"Row count mismatch: {item['path']}")
                total += count
            if total != d["rows"]:
                raise ValueError(f"Dataset row count mismatch: {name}")
        return manifest
    finally:
        if own:
            con.close()

def compare_source(con, release, manifest):
    for name, item in manifest["datasets"].items():
        fields = canonical_projection(item["schema"])
        expr = read_expr(bool(item["partition_by"]))
        paths = verified_paths(release, name, item["files"])
        # Compare multiset values both ways; no dependence on file row order.
        differences = con.execute(f"""
            SELECT COUNT(*) FROM (
                (SELECT {fields} FROM {source_name(name)}
                 EXCEPT ALL SELECT {fields} FROM {expr})
                UNION ALL
                (SELECT {fields} FROM {expr}
                 EXCEPT ALL SELECT {fields} FROM {source_name(name)})
            )
        """, [paths, paths]).fetchone()[0]
        if differences:
            raise ValueError(f"Source/release differences: {name}: {differences}")

def publish(database, directory, root, release_id):
    database, directory, root = database.resolve(), directory.resolve(), root.resolve()
    release_id = valid_id(release_id)
    if not database.is_file():
        raise FileNotFoundError(database)
    root.mkdir(parents=True, exist_ok=True)
    final = root / release_id
    if final.exists() or final.is_symlink():
        raise FileExistsError(f"Immutable release already exists: {release_id}")
    golden = load_golden(directory)
    validate(directory)
    source_manifest = json.loads((directory / "manifest.json").read_text())
    candidate = Path(tempfile.mkdtemp(prefix=".candidate-", dir=root))
    try:
        with duckdb.connect(str(database), read_only=True) as con:
            con.execute("SET threads=1; SET TimeZone='UTC'; SET memory_limit='512MB'")
            marker = con.execute("SELECT contract_version, manifest_sha256 FROM edap_meta.foundation WHERE singleton=1").fetchone()
            if marker != (source_manifest["contract_version"], golden["manifest_sha256"]):
                raise ValueError("Source manifest does not match foundation")
            reconcile(con, source_manifest)
            metrics = calculate(con, golden["exclusive_cutoff_utc"])
            compare(metrics, golden["metrics"])
            require_clean(con)
            validate_reports(con, directory)
            manifest = {
                "manifest_version": 1, "release_id": release_id,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "source_contract_version": marker[0], "source_manifest_sha256": marker[1],
                "duckdb_version": duckdb.__version__, "metrics": golden["metrics"],
                "datasets": {},
            }
            for name, (partition, _) in DATASETS.items():
                columns = schema(con, f"SELECT * FROM {source_name(name)}")
                rows = con.execute(f"SELECT COUNT(*) FROM {source_name(name)}").fetchone()[0]
                paths = export_dataset(con, candidate, name)
                expr = read_expr(partition)
                files = [{"path": p.relative_to(candidate).as_posix(), "bytes": p.stat().st_size,
                          "sha256": sha256(p), "rows": con.execute(f"SELECT COUNT(*) FROM {expr}", [str(p)]).fetchone()[0]}
                         for p in paths]
                manifest["datasets"][name] = {
                    "schema": columns, "rows": rows, "partition_by": [partition] if partition else [],
                    "files": files,
                }
            (candidate / "manifest.json").write_text(json.dumps(manifest, sort_keys=True, indent=2)+"\n")
            verify_release(candidate, con)
            compare_source(con, candidate, manifest)
        # Single coordinated writer; same local filesystem. Never overwrite a release.
        if final.exists():
            raise FileExistsError(final)
        candidate.rename(final)
        pointer = {"release_id": release_id, "manifest_sha256": sha256(final / "manifest.json")}
        fd, tmp_name = tempfile.mkstemp(prefix=".current-", dir=root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(pointer, f, sort_keys=True)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, root / "CURRENT.json")
        finally:
            Path(tmp_name).unlink(missing_ok=True)
        print("PUBLISHED", release_id, {k: v["rows"] for k,v in manifest["datasets"].items()})
        return manifest
    finally:
        shutil.rmtree(candidate, ignore_errors=True)

def read_current(root):
    root = root.resolve()
    pointer = json.loads((root / "CURRENT.json").read_text())
    path = root / valid_id(pointer["release_id"])
    manifest = verify_release(path, expected_hash=pointer["manifest_sha256"])
    if manifest["release_id"] != pointer["release_id"]:
        raise ValueError("Manifest release identity mismatch")
    return path, manifest

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=ROOT / "data/edap.duckdb")
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    parser.add_argument("--output", type=Path, default=ROOT / "data/parquet_releases")
    parser.add_argument("--release-id", default="seed42-v1")
    parser.add_argument("--verify-current", action="store_true")
    args = parser.parse_args()
    if args.verify_current:
        path, manifest = read_current(args.output)
        print("VERIFIED", path.name, {k:v["rows"] for k,v in manifest["datasets"].items()})
    else:
        publish(args.database, args.input, args.output, args.release_id)
