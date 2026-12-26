"""Arrow streaming utilities using the DuckDB 2.0 relation APIs."""
from contextlib import contextmanager
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc

from db import ReleaseSession

@contextmanager
def sales_batches(session: ReleaseSession, batch_size: int = 8192):
    """Own the Arrow reader's lifetime; never return a reader past its session."""
    if not isinstance(batch_size, int) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    relation = session.connection.sql("""
        SELECT order_id, line_number, store_id, customer_id,
               sold_at, quantity, net_sales
        FROM fact_sales
    """)
    with relation.to_arrow_reader(batch_size=batch_size) as reader:
        yield reader

def validate_arrow_schema(schema: pa.Schema):
    expected = pa.schema([
        ("order_id", pa.string()),
        ("line_number", pa.int32()),
        ("store_id", pa.string()),
        ("customer_id", pa.string()),
        ("sold_at", pa.timestamp("us", tz="UTC")),
        ("quantity", pa.int32()),
        ("net_sales", pa.decimal128(19, 2)),
    ])
    if not schema.equals(expected, check_metadata=False):
        raise ValueError(f"Unexpected Arrow schema: {schema}")

def summarize_batches(session: ReleaseSession, batch_size: int = 8192):
    rows = 0
    net_sales = Decimal("0.00")
    unidentified = 0
    batches = 0
    max_rows = 0
    max_batch_nbytes = 0
    with sales_batches(session, batch_size) as reader:
        validate_arrow_schema(reader.schema)
        for batch in reader:
            sales = batch.column("net_sales")
            if sales.null_count:
                raise ValueError("Unexpected NULL net_sales")
            total = pc.sum(sales).as_py()
            if total is not None:
                net_sales += total
            rows += batch.num_rows
            unidentified += batch.column("customer_id").null_count
            batches += 1
            max_rows = max(max_rows, batch.num_rows)
            max_batch_nbytes = max(max_batch_nbytes, batch.nbytes)
    return {
        "rows": rows,
        "net_sales": net_sales,
        "unidentified_sales_lines": unidentified,
        "batches": batches,
        "max_batch_rows": max_rows,
        "max_batch_nbytes": max_batch_nbytes,
    }
