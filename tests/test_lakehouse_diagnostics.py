"""Negative controls and safe maintenance preview on a new disposable catalog."""
import argparse
import json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from lakehouse_release import connect,current,one,product_query,lake_query
from diagnose_lakehouse import diagnose
from test_lakehouse_release import must_fail
from publish_files import sha256

def run(root,output):
    output.mkdir(parents=True,exist_ok=False)
    folder,m=current(root)
    before=(sha256(root/"CURRENT.json"),sha256(folder/"manifest.json"))
    evidence={"read_only_diagnostics":diagnose(root)}
    sid=m["ducklake_snapshot"]
    with connect() as c:
        c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(folder/"metadata.ducklake")])
        evidence["unknown_snapshot"]=must_fail(lambda:c.execute(lake_query("fact_sales",sid+999)).fetchall(),"snapshot")
        missing=output/"unknown.metadata.json"
        evidence["missing_metadata"]=must_fail(lambda:c.execute("SELECT COUNT(*) FROM iceberg_scan(?)",[str(missing)]).fetchall(),"file")
    # Separate, freshly created, never-published writable catalog for mutation/retention probes.
    with connect() as c:
        c.execute("ATTACH ? AS lake (DATA_PATH ?, DUCKLAKE_VERSION '1.1',DATA_INLINING_ROW_LIMIT 0)",
                  ["ducklake:"+str(output/"metadata.ducklake"),str(output/"files")+"/"])
        c.execute("BEGIN; CREATE SCHEMA lake.analytics; CREATE TABLE lake.analytics.daily_store_sales(units_sold HUGEINT); INSERT INTO lake.analytics.daily_store_sales VALUES (9223372036854775808::HUGEINT); COMMIT")
        start=one(c,"SELECT id FROM lake.current_snapshot()")[0]
        evidence["overflow"]=must_fail(lambda:product_query(c,"daily_store_sales",start),"overflow")
        c.execute("UPDATE lake.analytics.daily_store_sales SET units_sold=1")
        latest=one(c,"SELECT id FROM lake.current_snapshot()")[0]
        versions=c.execute("SELECT snapshot_id FROM lake.snapshots() ORDER BY snapshot_id").fetchall()
        preview=c.execute(f"CALL ducklake_expire_snapshots('lake',dry_run=>true,versions=>[{start}])").fetchall()
        evidence["expiration_dry_run"]={"preview":[[str(x) for x in r] for r in preview],"retained_versions":[r[0] for r in versions]}
        assert versions==c.execute("SELECT snapshot_id FROM lake.snapshots() ORDER BY snapshot_id").fetchall()
        assert one(c,lake_query("daily_store_sales",start))[0]==9223372036854775808
        assert one(c,lake_query("daily_store_sales",latest))[0]==1
    assert before==(sha256(root/"CURRENT.json"),sha256(folder/"manifest.json"))
    current(root)
    evidence["release_unchanged"]=True
    (output/"diagnostic_evidence.json").write_text(json.dumps(evidence,indent=2,sort_keys=True)+"\n")
    print("PASS unknown snapshot, missing metadata, overflow rejection and dry-run expiration; source release unchanged")
    return evidence

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.root.resolve(),a.output.resolve())
