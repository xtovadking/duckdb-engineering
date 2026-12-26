"""Create disjoint workshop shards from a verified immutable source fixture."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

from validate_fixture import ROOT, validate

def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def make_shards(directory, output, rows_per_file):
    if rows_per_file <= 0:
        raise ValueError("rows_per_file must be positive")
    directory, output = directory.resolve(), output.resolve()
    validate(directory)
    source_manifest = json.loads((directory / "manifest.json").read_text())
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("Use a new empty shard output directory")
    (output / "sales").mkdir()
    (output / "inventory").mkdir()
    files = {}
    sales_total = 0
    with (directory / "sales_lines.csv").open(newline="", encoding="utf-8") as stream:
        reader = csv.reader(stream)
        header = next(reader)
        from itertools import islice
        for idx in range(0, source_manifest["row_counts"]["sales_lines"], rows_per_file):
            path = output / "sales" / f"part-{idx // rows_per_file:03}.csv"
            batch = list(islice(reader, rows_per_file))
            with path.open("w", newline="", encoding="utf-8") as out:
                writer = csv.writer(out, lineterminator="\n")
                writer.writerow(header)
                writer.writerows(batch)
            sales_total += len(batch)
            files[path.relative_to(output).as_posix()] = {
                "rows": len(batch), "bytes": path.stat().st_size, "sha256": sha256(path),
            }

    inventory_total = 0
    from itertools import islice
    with (directory / "inventory_movements.jsonl").open("rb") as stream:
        for idx in range(0, source_manifest["row_counts"]["inventory_movements"], rows_per_file):
            path = output / "inventory" / f"part-{idx // rows_per_file:03}.jsonl"
            batch = list(islice(stream, rows_per_file))
            path.write_bytes(b"".join(batch))
            inventory_total += len(batch)
            files[path.relative_to(output).as_posix()] = {
                "rows": len(batch), "bytes": path.stat().st_size, "sha256": sha256(path),
            }
    manifest = {
        "source_manifest_sha256": sha256(directory / "manifest.json"),
        "rows_per_file": rows_per_file,
        "row_counts": {"sales_lines": sales_total, "inventory_movements": inventory_total},
        "files": files,
    }
    for entity, count in manifest["row_counts"].items():
        if count != source_manifest["row_counts"][entity]:
            raise ValueError(f"Shard count differs from source: {entity}")
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    verify_shards(output)
    print(f"PASS: generated {len(files)} disjoint files, {manifest['row_counts']}")
    return manifest

def verify_shards(output):
    manifest = json.loads((output / "manifest.json").read_text())
    actual = {p.relative_to(output).as_posix() for p in output.rglob("*") if p.is_file()}
    if actual != set(manifest["files"]) | {"manifest.json"}:
        raise ValueError("Unexpected or missing shard file")
    for rel, expected in manifest["files"].items():
        path = output / rel
        if path.stat().st_size != expected["bytes"] or sha256(path) != expected["sha256"]:
            raise ValueError(f"Shard integrity error: {rel}")
    return manifest

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw")
    parser.add_argument("--output", type=Path, default=ROOT / "data/ch03_lab/input")
    parser.add_argument("--rows-per-file", type=int, default=50000)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    if args.verify_only:
        verify_shards(args.output.resolve())
        print("PASS: exact shard set and hashes")
    else:
        make_shards(args.input, args.output, args.rows_per_file)
