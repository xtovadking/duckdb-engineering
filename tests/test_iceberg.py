"""Exact fixture acceptance for 7.4 local Iceberg derivative."""
import argparse
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from iceberg_lab import run
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake-dir",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    result=run(a.lake_dir,1,2,a.output)
    assert result["metrics"]==[[100001,"36336399.55"],[100001,"36336397.55"]]
    print("PASS exact 100k fixture acceptance")
