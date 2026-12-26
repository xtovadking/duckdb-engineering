"""Chapter 1 acceptance checks, isolated from the live EDAP database."""
import argparse
import csv
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
from bootstrap import bootstrap, reconcile, ROOT

def require(condition, message):
    if not condition:
        raise AssertionError(message)

def probe(db, read_only):
    # A separate interpreter prevents DuckDB's in-process database cache
    # from substituting for an OS-level cross-process file-lock test.
    code = """
import sys, duckdb
try:
    with duckdb.connect(sys.argv[1], read_only=sys.argv[2] == 'True') as con:
        print(con.execute('SELECT COUNT(*) FROM staging.sales_lines').fetchone()[0])
except duckdb.IOException as exc:
    print(type(exc).__name__, str(exc))
    sys.exit(10)
"""
    return subprocess.run([sys.executable, "-c", code, str(db), str(read_only)],
                          capture_output=True, text=True, timeout=30)

def run(directory):
    directory = directory.resolve()
    manifest = json.loads((directory / "manifest.json").read_text())
    with tempfile.TemporaryDirectory(prefix="edap-ch01-acceptance-") as tmp:
        work = Path(tmp)
        db = work / "foundation.duckdb"
        try:
            duckdb.connect(str(db), read_only=True).close()
        except duckdb.IOException as exc:
            require("does not exist" in str(exc), str(exc))
            print("PASS: missing read-only path rejected")
        else:
            raise AssertionError("Missing database opened in read-only mode")
        status, counts, metrics = bootstrap(db, directory)
        require(status == "INITIALIZED", "initial build failed")
        require(bootstrap(db, directory) == ("UNCHANGED", counts, metrics), "replay changed state")
        require(bootstrap(work / "second.duckdb", directory) == ("INITIALIZED", counts, metrics),
                "independent build differs")
        with duckdb.connect(str(db), read_only=True) as reader:
            require(reconcile(reader, manifest) == (counts, metrics), "reopen mismatch")
            try:
                reader.execute("CREATE TABLE forbidden(i INTEGER)")
            except duckdb.InvalidInputException as exc:
                require("read-only" in str(exc), str(exc))
                print("PASS: read-only DDL rejected")
            else:
                raise AssertionError("Read-only connection accepted DDL")
            other_reader = probe(db, True)
            require(other_reader.returncode == 0 and int(other_reader.stdout.strip()) == counts["sales_lines"],
                    f"Second reader failed: {other_reader.stdout} {other_reader.stderr}")
            writer = probe(db, False)
            require(writer.returncode == 10 and "lock" in writer.stdout.lower(), f"Writer not rejected: {writer}")
            print("PASS: concurrent read-only processes; writer rejected while reader owns file")
        with duckdb.connect(str(db)) as owner:
            for mode in (False, True):
                blocked = probe(db, mode)
                require(blocked.returncode == 10 and "lock" in blocked.stdout.lower(),
                        f"Competing process not rejected: {blocked}")
                print("PASS: competing read_only=", mode, "rejected:", blocked.stdout.strip())
            try:
                duckdb.connect(str(db), read_only=True).close()
            except duckdb.ConnectionException as exc:
                print("PASS: incompatible same-process connection:", exc)
            else:
                raise AssertionError("Conflicting connection configuration accepted")
        require(probe(db, False).returncode == 0, "Writer could not reconnect after close")
        print("PASS: writer reconnects after owner closes")

        # Generate a different, valid fixture. The same database must reject it.
        alternate = work / "alternate"
        subprocess.run([sys.executable, str(ROOT / "fixtures/generate.py"), "--rows", "30",
                        "--seed", "43", "--output", str(alternate)], check=True)
        try:
            bootstrap(db, alternate)
        except ValueError as exc:
            require("Different or incomplete foundation" in str(exc), str(exc))
        else:
            raise AssertionError("Different snapshot accepted")
        with duckdb.connect(str(db), read_only=True) as reader:
            require(reconcile(reader, manifest) == (counts, metrics), "Original foundation modified")
        print("PASS: different snapshot rejected; previous metrics retained")

        # Re-hash a syntactically valid but semantically bad dimension.
        # The dimension source_version CHECK is enforced by physical DDL.
        path = alternate / "products.csv"
        with path.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        rows[0]["source_version"] = "0"
        with path.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        modified = json.loads((alternate / "manifest.json").read_text())
        modified["files"][path.name] = {
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "bytes": path.stat().st_size,
        }
        (alternate / "manifest.json").write_text(json.dumps(modified))
        failed_db = work / "failed.duckdb"
        try:
            bootstrap(failed_db, alternate)
        except duckdb.ConstraintException as exc:
            require("source_version" in str(exc), str(exc))
            print("PASS: physical CHECK rejects invalid dimension version:", exc)
        else:
            raise AssertionError("Invalid source version accepted")
        with duckdb.connect(str(failed_db), read_only=True) as reader:
            count = reader.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema IN ('staging', 'analytics', 'edap_meta')
            """).fetchone()[0]
            require(count == 0, "Failed build left partial objects")
        print("PASS: failed bootstrap leaves no partial schema objects")
    print("PASS: Chapter 1 foundation acceptance checks")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    run(parser.parse_args().input)
