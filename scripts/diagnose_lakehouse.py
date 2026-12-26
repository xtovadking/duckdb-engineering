"""Read-only diagnostics for a verified local 7.5 release."""
import argparse
import json
from pathlib import Path
from lakehouse_release import current,connect,one,lake_query

def diagnose(root):
    folder,m=current(root.resolve());sid=m["ducklake_snapshot"]
    with connect() as c:
        c.execute("ATTACH ? AS lake (READ_ONLY)",["ducklake:"+str(folder/"metadata.ducklake")])
        snapshots=c.execute("SELECT snapshot_id,schema_version,snapshot_time FROM lake.snapshots() ORDER BY snapshot_id").fetchall()
        files=c.execute("SELECT data_file,delete_file FROM ducklake_list_files('lake','fact_sales',schema=>'analytics',snapshot_version=>?)",[sid]).fetchall()
        products={}
        for name,product in m["products"].items():
            path=folder/product["metadata"]
            history=c.execute("SELECT snapshot_id FROM iceberg_snapshots(?)",[str(path)]).fetchall()
            count=one(c,"SELECT COUNT(*) FROM iceberg_scan(?)",[str(path)])[0]
            products[name]={"snapshots":[i[0] for i in history],"rows":count}
        result={"release":m["release_id"],"ducklake_snapshot":sid,"history":[[i,v,t.isoformat()] for i,v,t in snapshots],
                "sales_files":files,"products":products,"metrics":m["metrics"]}
    print(json.dumps(result,indent=2))
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,required=True)
    a=p.parse_args();diagnose(a.root)
