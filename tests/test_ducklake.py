"""Exact Chapter 6 two-release -> DuckLake 7.2 workshop acceptance."""
import argparse
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from ducklake_lab import run

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--previous-release",required=True)
    p.add_argument("--previous-manifest-sha256",required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    evidence=run(a.governed_root,a.previous_release,a.previous_manifest_sha256,a.output)
    assert evidence["changes"]=={"fact_sales":{"inserts":0,"updates":1},"fact_inventory_movements":{"inserts":0,"updates":1}}
    assert evidence["snapshots"]=={"initial":1,"correction":2,"schema":3},evidence
    assert evidence["net_sales"]==["36336399.55","36336397.55"]
    assert evidence["inventory"]==[21714,21713]
    assert evidence["logical_counts"]=={"fact_sales":100001,"fact_inventory_movements":100323}
    assert evidence["raw_file_counts"]=={"fact_sales":100002,"fact_inventory_movements":100324}
    print("PASS exact two-release fixture acceptance")
