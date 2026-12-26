"""Reconcile all dbt marts and metrics against the candidate's pinned input."""
import json
from decimal import Decimal
from pathlib import Path
import duckdb
from full_release import CUTOFF

MARTS=("dim_product","dim_store","dim_customer","dim_date","fact_sales",
       "fact_inventory_movements","business_kpis","daily_store_sales",
       "category_sales","inventory_balance_by_store_product","store_product_summary")

def validate(db):
    record=json.loads((db.parent/"input_release.json").read_text())
    with duckdb.connect(str(db),read_only=True) as con:
        for name in MARTS:
            old,new=f"analytics.{name}",f"dbt_analytics.{name}"
            if [r[:2] for r in con.execute(f"describe select * from {old}").fetchall()] != [r[:2] for r in con.execute(f"describe select * from {new}").fetchall()]:
                raise ValueError(f"Name/type mismatch: {name}")
            diff=con.execute(f"""select count(*) from (
                (select * from {old} except all select * from {new})
                union all
                (select * from {new} except all select * from {old}))""").fetchone()[0]
            if diff: raise ValueError(f"Row differences: {name}: {diff}")
        cur=con.execute("select * from dbt_analytics.business_kpis")
        metrics=dict(zip((c[0] for c in cur.description),cur.fetchone()))
        for store,amount in con.execute("select store_id,sum(net_sales) from dbt_analytics.fact_sales group by store_id").fetchall():
            metrics[f"store_{store}_net"]=amount
        metrics["sales_before_cutoff"]=con.execute("select sum(net_sales) from dbt_analytics.fact_sales where sold_at<cast(? as timestamptz)",[CUTOFF]).fetchone()[0]
        metrics["inventory_before_cutoff"]=con.execute("select sum(quantity_delta) from dbt_analytics.fact_inventory_movements where movement_at<cast(? as timestamptz)",[CUTOFF]).fetchone()[0]
        expected={k:Decimal(v) if isinstance(v,str) else v for k,v in record["metrics"].items()}
        if metrics!=expected: raise ValueError("Input release metric reconciliation failed")
    print("PASS",len(MARTS),"marts,",len(metrics),"metrics",metrics)
    return metrics

if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database",type=Path,required=True)
    validate(p.parse_args().database)
