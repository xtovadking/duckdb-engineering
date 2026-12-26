"""Real local EDAP security checks: trusted query authorization and connection restrictions."""
import argparse
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import sys
import duckdb
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from governed_release import current
from publish_files import sha256
from secure_analytics import load_policy,open_restricted_release,store_sales,STORE_SALES_SQL

def reject(fn,kind):
    try:fn()
    except kind as e:return type(e).__name__
    raise AssertionError("Expected request rejection")

def run(governed_root,output):
    output.mkdir(parents=True,exist_ok=False)
    release,_=current(governed_root)
    before=(sha256(governed_root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    policy=load_policy()
    start,end=date(2026,1,15),date(2026,1,22)
    marker=output/"probe.csv";marker.write_text("demo\n1\n")
    dest=output/"denied.csv";db=output/"denied.duckdb"
    failures={}
    with open_restricted_release(governed_root,output/"scratch") as session:
        con=session.connection
        allowed=store_sales(session,"analyst-north","S01",start,end,policy)
        assert (allowed.sales_lines,allowed.net_sales)==(7461,Decimal("2749671.69"))
        assert store_sales(session,"retail-manager","S01",start,end,policy)==allowed
        zeros=store_sales(session,"analyst-north","S01",date(2025,1,1),date(2025,1,2),policy)
        assert (zeros.sales_lines,zeros.net_sales)==(0,Decimal("0.00"))
        failures["cross_store"]=reject(lambda:store_sales(session,"analyst-north","S02",start,end,policy),PermissionError)
        failures["unknown_subject"]=reject(lambda:store_sales(session,"unknown","S01",start,end,policy),PermissionError)
        injected="S01' OR '1'='1"
        failures["injection_store"]=reject(lambda:store_sales(session,"analyst-north",injected,start,end,policy),PermissionError)
        assert con.execute(STORE_SALES_SQL,[injected,start,end]).fetchone()==(0,Decimal("0.00"))
        failures["reversed_dates"]=reject(lambda:store_sales(session,"analyst-north","S01",end,start,policy),ValueError)
        failures["overlong_dates"]=reject(lambda:store_sales(session,"analyst-north","S01",start,date(2026,3,1),policy),ValueError)
        # Controlled probes are fixed by engineers. None are exposed through the service.
        probes=[
            ("persistent_write","CREATE TABLE analytics.security_probe(i INTEGER)",[]),
            ("file_read","SELECT * FROM read_csv(?)",[str(marker.resolve())]),
            ("file_export","COPY (SELECT 1) TO ?",[str(dest.resolve())]),
            ("attach","ATTACH ? AS probe",[str(db.resolve())]),
            ("extension_load","LOAD httpfs",[]),
            ("resource_change","SET threads=4",[]),
            ("external_access_change","SET enable_external_access=true",[])]
        for name,sql,params in probes:failures[name]=reject(lambda:con.execute(sql,params).fetchall(),duckdb.Error)
        assert not dest.exists() and not db.exists()
        settings=dict(con.execute("""SELECT name,value FROM duckdb_settings()
              WHERE name IN ('access_mode','allow_unsigned_extensions','allow_community_extensions',
              'autoinstall_known_extensions','autoload_known_extensions','allow_extension_repositories',
              'allow_persistent_secrets','allow_unredacted_secrets','enable_external_access',
              'lock_configuration','threads','memory_limit','max_temp_directory_size')""").fetchall())
        expected={"access_mode":"read_only","allow_unsigned_extensions":"false","allow_community_extensions":"false",
            "autoinstall_known_extensions":"false","autoload_known_extensions":"false","allow_extension_repositories":"forbidden",
            "allow_persistent_secrets":"false","allow_unredacted_secrets":"false","enable_external_access":"false",
            "lock_configuration":"true","threads":"2"}
        assert all(settings[k]==v for k,v in expected.items()),settings
        # The engine itself does not enforce subject/store mapping; prove why the API boundary matters.
        assert con.execute(STORE_SALES_SQL,["S02",start,end]).fetchone()[0]>0
    assert before==(sha256(governed_root/"CURRENT.json"),sha256(release/"governed.duckdb"))
    result={"release":release.name,"manifest_sha256":sha256(release/"manifest.json"),
            "duckdb":duckdb.__version__,"authorized_result":[allowed.sales_lines,str(allowed.net_sales)],
            "empty_result":[zeros.sales_lines,str(zeros.net_sales)],"rejections":failures,
            "settings":settings,"bound_injection_returned_zero":True,
            "raw_engine_not_per_subject_authorized":True,"source_unchanged":True,"created_external_files":False}
    (output/"security_evidence.json").write_text(json.dumps(result,indent=2)+"\n")
    print("PASS authorized exact result, 12 negative controls, bound input, restricted settings, immutable source")
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--governed-root",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.governed_root.resolve(),a.output.resolve())
