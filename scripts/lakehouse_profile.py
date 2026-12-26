"""Shared loopback service connection helpers; no persisted secrets."""
import os
from pathlib import Path
import re
import duckdb

ROOT=Path(__file__).resolve().parents[1]

def phases(filename):
    parts=re.split(r"^-- phase: (\w+)\s*$",(ROOT/"sql"/filename).read_text(),flags=re.M)
    return dict(zip(parts[1::2],parts[2::2]))

def connect(filename,rest=False):
    credentials=[os.environ["EDAP_S3_ACCESS_KEY"],os.environ["EDAP_S3_SECRET_KEY"]]
    if not all(credentials): raise ValueError("Set nonempty disposable service credentials")
    c=duckdb.connect()
    try:
        p=phases(filename)
        c.execute(p["load"])
        if rest:
            c.execute(p["storage"],credentials)
            c.execute(p["auth"],credentials)
        else:
            if not os.environ.get("PGPASSFILE") and not os.environ.get("PGPASSWORD"):
                raise ValueError("Configure a trusted libpq passfile or password")
            c.execute(p["secret"],credentials)
        c.execute(p["attach"])
        return c
    except BaseException:
        c.close()
        raise
