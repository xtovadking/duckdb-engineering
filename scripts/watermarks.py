"""Read-only keyset pagination workshop for one bounded EDAP timestamp window."""
from datetime import datetime

def sales_page(con, start, end, after=None, limit=1000):
    """Read raw sales keys; no progress/checkpoint state is committed."""
    if not all(type(t) is datetime and t.utcoffset() is not None for t in (start, end)) or start >= end:
        raise ValueError("Supply an increasing timezone-aware extraction window")
    if type(limit) is not int or not 1 <= limit <= 100000:
        raise ValueError("limit must be an integer in 1..100000")
    sql = """SELECT updated_at, order_id, line_number, source_version
             FROM raw.sales_lines
             WHERE updated_at >= ? AND updated_at < ?"""
    params = [start, end]
    if after is not None:
        if len(after) != 3 or not start <= after[0] < end:
            raise ValueError("Continuation key must be inside the window")
        sql += " AND (updated_at, order_id, line_number) > (?, ?, ?)"
        params.extend(after)
    sql += " ORDER BY updated_at, order_id, line_number LIMIT ?"
    params.append(limit)
    return con.execute(sql, params).fetchall()
