"""Fail fast on mismatched core versions or a broken DuckDB runtime."""
import sys
from importlib.metadata import version
from pathlib import Path
import duckdb

root = Path(__file__).resolve().parents[1]
if sys.version_info[:2] != (3, 12):
    raise SystemExit("EDAP requires Python 3.12")
for requirement in (root / 'requirements.in').read_text().splitlines():
    name, expected = requirement.split('==')
    name = name.split('[')[0]
    actual = version(name)
    if actual != expected:
        raise SystemExit(f"{name}: expected {expected}, found {actual}")
    print(f"{name}=={actual}")
with duckdb.connect(':memory:') as con:
    result = con.execute(
        'SELECT version(), SUM(i) FROM range(1, 4) AS t(i)'
    ).fetchone()
    if result != ('v2.0.1', 6):
        raise SystemExit(f"Unexpected DuckDB runtime result: {result}")
print(f"PASS: DuckDB {result[0]}, aggregate={result[1]}")
