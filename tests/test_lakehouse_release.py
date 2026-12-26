"""Chapter 7 integrated local release, replay, negative controls and source retention."""
import argparse
import json
from pathlib import Path
import shutil
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from governed_release import atomic_pointer, doc, verify_release as verify_governed
from publish_files import sha256
from run_pipeline import writer_lock
from lakehouse_release import publish,current,verify,connect,one,lake_query,PRODUCTS

def must_fail(fn,match):
    try: fn()
    except Exception as e:
        if match.lower() not in str(e).lower(): raise
        print("EXPECTED REJECTION",str(e).splitlines()[0],flush=True)
        return str(e).splitlines()[0]
    raise AssertionError("Expected rejection: "+match)

def run(governed,output):
    output.mkdir(parents=True,exist_ok=False)
    # Copy only Chapter 6 governed roots for a race-free, disposable old -> new pointer sequence.
    clone=output/"governed"; root=output/"lakehouse"
    shutil.copytree(governed,clone)
    source_files={p.relative_to(governed).as_posix():sha256(p) for p in governed.rglob("*") if p.is_file() and p.name!=".writer.lock"}
    final_ptr=doc(clone/"CURRENT.json")
    valid=[]
    for folder in clone.glob("gov-*"):
        if folder.is_dir():valid.append((verify_governed(folder)["watermark"],folder))
    valid.sort()
    assert len(valid)==2
    first=valid[0][1]
    old_ptr={"release_id":first.name,"manifest_sha256":sha256(first/"manifest.json")}
    atomic_pointer(clone,old_ptr)
    p1=publish(clone,root); f1,m1=current(root); original=doc(root/"CURRENT.json")
    assert m1["metrics"]["net_sales"]=="36336399.55" and m1["metrics"]["inventory_on_hand"]==21714
    assert publish(clone,root)==original and len(list(root.glob("lake-*")))==1
    before_count=len(list(root.glob("lake-*")))
    atomic_pointer(clone,final_ptr)
    errors={}
    with connect() as reader:
        reader.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(f1/"metadata.ducklake")])
        q=lake_query("fact_sales",m1["ducklake_snapshot"])
        old_amount=one(reader,f"SELECT SUM(net_sales) FROM ({q})")[0]
        errors["partial_product"]=must_fail(lambda:publish(clone,root,"after_first_product"),"Injected failure")
        assert doc(root/"CURRENT.json")==p1
        errors["before_pointer"]=must_fail(lambda:publish(clone,root,"before_pointer"),"Injected failure")
        assert doc(root/"CURRENT.json")==p1
        with writer_lock(root):
            errors["contention"]=must_fail(lambda:publish(clone,root),"Another EDAP")
        errors["after_pointer"]=must_fail(lambda:publish(clone,root,"after_pointer"),"Injected failure")
        p2=doc(root/"CURRENT.json"); f2,m2=current(root)
        assert p2!=p1 and publish(clone,root)==p2
        assert len(list(root.glob("lake-*")))==before_count+3 # two failed invisible attempts and current
        assert one(reader,f"SELECT SUM(net_sales) FROM ({q})")[0]==old_amount
        assert verify(f1,p1["manifest_sha256"])["metrics"]==m1["metrics"]
    assert m2["metrics"]["net_sales"]=="36336397.55" and m2["metrics"]["inventory_on_hand"]==21713
    assert len(m2["datasets"])==11 and len(m2["metrics"])==15 and set(m2["products"])==set(PRODUCTS)
    assert {k:v["rows"] for k,v in m2["products"].items()}=={"fact_sales":100001,"fact_inventory_movements":100323,"daily_store_sales":96}
    # Test only on disposable release. Restore exact bytes before further checks.
    artifact=f2/m2["products"]["fact_sales"]["metadata"]
    raw=artifact.read_bytes()
    try:
        artifact.write_bytes(raw+b" ")
        errors["tampered_metadata"]=must_fail(lambda:current(root),"file inventory/hash mismatch")
    finally: artifact.write_bytes(raw)
    missing=next(p for p in (f2/"ducklake_data").rglob("*.parquet"))
    held=missing.with_suffix(".held")
    try:
        missing.rename(held)
        errors["missing_data"]=must_fail(lambda:current(root),"file inventory/hash mismatch")
    finally: held.rename(missing)
    assert current(root)[1]==m2
    atomic_pointer(clone,old_ptr)
    errors["stale_source"]=must_fail(lambda:publish(clone,root),"Stale or competing")
    assert doc(root/"CURRENT.json")==p2
    atomic_pointer(clone,final_ptr)
    assert source_files=={p.relative_to(governed).as_posix():sha256(p) for p in governed.rglob("*") if p.is_file() and p.name!=".writer.lock"}
    result={"source_unchanged":True,"initial":m1,"current":m2,"initial_pointer":p1,"current_pointer":p2,"rejections":errors,
            "replay_idempotent":True,"old_reader_stable":True,"orphan_attempts_invisible":True}
    (output/"acceptance.json").write_text(json.dumps(result,sort_keys=True,indent=2)+"\n")
    print("PASS 11 marts, 15 metrics, 3 Iceberg products, replay, two unpublished failed attempts, committed retry, old-reader stability, stale-source and corrupt/missing data rejection")
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
