"""Chapter 3 integration, immutable local release and file-failure controls."""
import argparse
import json
import os
import shutil
import tempfile
from pathlib import Path
from unittest.mock import patch

import duckdb

from bootstrap import bootstrap, ROOT
from build_analytics import build_analytics
import publish_files as pub

def expect_failure(operation, expected, label):
    try:
        operation()
    except (ValueError, FileExistsError, duckdb.Error) as exc:
        if expected.lower() not in str(exc).lower():
            raise
        print("PASS", label, ":", str(exc)[:180])
    else:
        raise AssertionError(f"{label} accepted")

def run(directory):
    directory = directory.resolve()
    original_cwd = Path.cwd()
    with tempfile.TemporaryDirectory(prefix="edap-ch03-release-") as tmp:
        work = Path(tmp)
        db = work / "data/edap.duckdb"
        root = work / "data/parquet_releases"
        (work / "data/ch03_lab").mkdir(parents=True)
        bootstrap(db, directory)
        build_analytics(db, directory)
        initial = pub.publish(db, directory, root, "seed42-v1")
        release, verified = pub.read_current(root)
        assert initial == verified
        assert sum(len(d["files"]) for d in verified["datasets"].values()) == 12
        old_pointer = (root / "CURRENT.json").read_bytes()
        expect_failure(lambda: pub.publish(db, directory, root, "seed42-v1"), "already exists", "immutable ID")
        original_export = pub.export_dataset

        def corrupt_candidate(con, candidate, name):
            paths = original_export(con, candidate, name)
            if name == "fact_sales":
                target = paths[0]
                altered = target.with_name("replacement.parquet")
                con.execute("""
                    COPY (
                        SELECT * REPLACE (
                            CAST(net_sales + 0.01 AS DECIMAL(19,2)) AS net_sales
                        )
                        FROM read_parquet(?, hive_partitioning=false)
                    ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
                """, [str(target), str(altered)])
                os.replace(altered, target)
            return paths

        with patch.object(pub, "export_dataset", corrupt_candidate):
            expect_failure(lambda: pub.publish(db, directory, root, "failed-v2"),
                           "Source/release differences", "same-schema altered sales rejected")
        assert (root / "CURRENT.json").read_bytes() == old_pointer
        assert not (root / "failed-v2").exists()
        assert not list(root.glob(".candidate-*"))
        assert pub.read_current(root)[0] == release
        print("PASS rejected candidate leaves old release and pointer unchanged")

        # Reader-side checks on independent copies, not the valid release.
        original_file = verified["datasets"]["fact_sales"]["files"][0]["path"]
        for label in ("missing", "extra", "corrupt"):
            copied = work / f"{label}-copy"
            shutil.copytree(release, copied)
            p = copied / original_file
            if label == "missing":
                p.unlink()
            elif label == "extra":
                shutil.copyfile(p, p.with_name("duplicate.parquet"))
            else:
                with p.open("r+b") as f:
                    f.seek(10)
                    value = f.read(1)
                    f.seek(10)
                    f.write(bytes([value[0] ^ 1]))
            expect_failure(lambda: pub.verify_release(copied), "file set" if label != "corrupt" else "corrupt file",
                           f"{label} file")
        copied = work / "drift-copy"
        shutil.copytree(release, copied)
        p = copied / original_file
        drift = p.with_name("replacement.parquet")
        with duckdb.connect() as con:
            con.execute("""
                COPY (SELECT * REPLACE (CAST(net_sales AS VARCHAR) AS net_sales)
                      FROM read_parquet(?, hive_partitioning=false))
                TO ? (FORMAT PARQUET)
            """, [str(p), str(drift)])
        os.replace(drift, p)
        # Even if the file hash and size are updated, schema validation rejects drift.
        manifest_path = copied / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        for f in manifest["datasets"]["fact_sales"]["files"]:
            if f["path"] == original_file:
                f["sha256"] = pub.sha256(p)
                f["bytes"] = p.stat().st_size
        manifest_path.write_text(json.dumps(manifest))
        expect_failure(lambda: pub.verify_release(copied), "Schema mismatch", "rehashed incompatible type")
        expect_failure(lambda: pub.verify_release(release, expected_hash="0"*64), "Manifest hash mismatch", "manifest checksum")

        second = pub.publish(db, directory, root, "seed42-v2")
        assert pub.read_current(root)[0].name == "seed42-v2"
        assert initial["metrics"] == second["metrics"]
        assert pub.verify_release(release) == initial
        print("PASS distinct new release, old release still valid")

        try:
            os.chdir(work)
            with duckdb.connect(str(db), read_only=True) as con:
                rows = con.execute((ROOT / "sql/03_schema_evolution_lab.sql").read_text()).fetchall()
                assert len(rows) == 6 and sum(r[3] is None for r in rows) == 3
                print("PASS union_by_name: six lines, three old rows have NULL channel")
                expect_failure(lambda: con.execute("SELECT * FROM read_parquet('data/ch03_lab/missing.parquet')").fetchall(),
                               "No files found", "missing path")
                result = con.execute("SELECT name, type FROM parquet_schema('data/ch03_lab/schema_v2.parquet')").fetchall()
                assert any(n == "channel" for n, _ in result)
                print("PASS parquet_schema exposes added channel")
                bad_csv = work / "data/ch03_lab/bad.csv"
                bad_csv.write_text("quantity,unit_price\n1,12.50\nnot_an_int,5.00\n2,7.00\n")
                options = "header=true, columns={'quantity':'INTEGER','unit_price':'DECIMAL(18,2)'}"
                expect_failure(lambda: con.execute(f"SELECT * FROM read_csv(?, {options})",[str(bad_csv)]).fetchall(),
                               "Conversion Error", "strict CSV type")
                loaded = con.execute(f"SELECT * FROM read_csv(?, {options}, store_rejects=true)",[str(bad_csv)]).fetchall()
                rejects = con.execute("SELECT COUNT(*) FROM reject_errors").fetchone()[0]
                assert len(loaded) == 2 and rejects == 1
                print("PASS reject diagnostics: two accepted rows and one rejected row")
        finally:
            os.chdir(original_cwd)
        print("PASS Chapter 3 release integration and failure diagnostics")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
