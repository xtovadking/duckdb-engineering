"""Controlled temporary-space exhaustion and recovery on the disposable 8.4 scale DB."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import shutil
import duckdb
from publish_files import sha256

ROOT=Path(__file__).resolve().parents[1]
SQL=(ROOT/"sql/08_spill.sql").read_text().strip()
EXPECTED=[(1000010,1000010,Decimal("363363975.50"))]

def snapshot(c,spill):
    return {"settings":dict(c.execute("""SELECT name,value FROM duckdb_settings()
          WHERE name IN ('threads','memory_limit','temp_directory','max_temp_directory_size','preserve_insertion_order')
          ORDER BY name""").fetchall()),
            "memory_by_tag":c.execute("""SELECT tag,memory_usage_bytes,temporary_storage_bytes FROM duckdb_memory()
          WHERE memory_usage_bytes>0 OR temporary_storage_bytes>0 ORDER BY memory_usage_bytes DESC""").fetchall(),
            "temporary_files":c.execute("SELECT path,size FROM duckdb_temporary_files() ORDER BY size DESC").fetchall(),
            "disk_free_bytes":shutil.disk_usage(spill).free}

def run(db,output):
    db,output=db.resolve(),output.resolve()
    if not db.is_file() or db.name!="scale.duckdb":
        raise ValueError("Use only the private Chapter 8.4 scale.duckdb")
    output.mkdir(parents=True,exist_ok=False)
    spill=output/"temp";spill.mkdir()
    if shutil.disk_usage(spill).free<2*1024**3: raise OSError("Insufficient scratch space")
    before=sha256(db)
    with duckdb.connect(str(db),read_only=True) as c:
        c.execute("SET temp_directory = ?",[str(spill)])
        c.execute("SET threads=1; SET memory_limit='64MB'; SET max_temp_directory_size='0B'")
        if c.execute("SELECT COUNT(*),SUM(net_sales) FROM scaled_sales").fetchall()!=[(1000010,Decimal("363363975.50"))]:
            raise ValueError("Wrong scale fixture")
        (output/"plan.txt").write_text(c.execute("EXPLAIN "+SQL).fetchall()[0][1])
        try:
            c.execute(SQL).fetchall()
        except duckdb.OutOfMemoryException as e:
            if "max_temp_directory_size" not in str(e): raise
            failure=str(e)
        else: raise AssertionError("Expected controlled spill-cap rejection")
        blocked=snapshot(c,spill)
        c.execute("SET max_temp_directory_size='1GB'")
        profile=output/"recovery_profile.json"
        c.execute("CALL enable_profiling(format := 'json',save_location := ?)",[str(profile)])
        try:
            rows=c.execute(SQL).fetchall()
            if rows!=EXPECTED: raise ValueError("Recovery changed result")
        finally:c.execute("CALL disable_profiling()")
        p=json.loads(profile.read_text())
        if p["system"]["total_bytes_spilled"]<=0: raise ValueError("Expected observed spilling in fixed lab")
        recovered=snapshot(c,spill)
        c.execute("SET preserve_insertion_order=false")
        if c.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is not False:
            raise ValueError("Setting not applied")
        c.execute("RESET preserve_insertion_order")
    if sha256(db)!=before: raise ValueError("Scale DB modified")
    report={"duckdb":duckdb.__version__,"source_sha256":before,"failure":failure,"blocked":blocked,
            "recovery":recovered,"result":list(map(str,rows[0])),"system":p["system"],"profile_sha256":sha256(profile),
            "source_unchanged":True,"insertion_order_setting_verified":True}
    (output/"diagnostics.json").write_text(json.dumps(report,indent=2)+"\n")
    print("PASS controlled spill-cap failure, exact recovery, observed spilling and unchanged private DB")
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args();run(a.database,a.output)
