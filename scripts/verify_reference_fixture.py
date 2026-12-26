"""Verify the fixed seed-42 100k fixture against the checked-in manifest."""
import argparse
import json
from pathlib import Path
from validate_fixture import validate

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "fixtures/reference/retail_v1_seed42_100k_manifest.json"

def verify(directory):
    directory = Path(directory)
    reference = json.loads(REFERENCE.read_text())
    expected_names = set(reference["files"]) | {"manifest.json"}
    entries = list(directory.iterdir())
    if {p.name for p in entries} != expected_names or any(
        p.is_symlink() or not p.is_file() for p in entries
    ):
        raise ValueError("Unexpected or non-regular fixture artifacts")
    observed = json.loads((directory / "manifest.json").read_text())
    if observed != reference:
        raise ValueError("Fixture manifest differs from the reference baseline")
    # Verifies actual file bytes and typed SQL metrics, not just manifest equality.
    validate(directory)
    print("PASS: exact reference manifest, all six source file hashes and five KPIs")
    return observed

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    args = parser.parse_args()
    verify(args.input)
