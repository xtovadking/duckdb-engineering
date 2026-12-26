"""Run against a fresh standard fixture; negative cases use a temporary copy."""
import argparse
import json
from pathlib import Path
import shutil
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from verify_reference_fixture import verify

def run(source):
    verify(source)
    with tempfile.TemporaryDirectory(prefix="edap-ref-") as temp:
        copy = Path(temp) / "raw"
        shutil.copytree(source, copy)
        manifest = copy / "manifest.json"
        original = manifest.read_bytes()
        wrong = json.loads(original)
        wrong["seed"] = 43
        manifest.write_text(json.dumps(wrong))
        try:
            verify(copy)
        except ValueError as exc:
            assert "reference baseline" in str(exc), str(exc)
        else:
            raise AssertionError("Altered manifest was accepted")
        manifest.write_bytes(original)
        sales = copy / "sales_lines.csv"
        # Same byte count, different contents; manifest equality alone cannot detect it.
        with sales.open("r+b") as stream:
            stream.seek(-1, 2)
            stream.write(b" ")
        try:
            verify(copy)
        except ValueError as exc:
            assert "Hash mismatch" in str(exc), str(exc)
        else:
            raise AssertionError("Modified source bytes accepted")
        shutil.copyfile(source / sales.name, sales)
        extra = copy / "unexpected.csv"
        extra.write_text("unexpected\n")
        try:
            verify(copy)
        except ValueError as exc:
            assert "Unexpected" in str(exc), str(exc)
        else:
            raise AssertionError("Unexpected file accepted")
        extra.unlink()
        verify(copy)
    print("PASS: reference match, altered manifest, same-size modified source, unexpected file, restored copy")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    run(parser.parse_args().input)
