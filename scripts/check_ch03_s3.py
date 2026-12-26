"""Optional live SeaweedFS acceptance; requires explicitly configured lab service."""
import os
from pathlib import Path
import secrets
import uuid

import duckdb
from check_ch03_examples import check_equal

ROOT = Path(__file__).resolve().parents[1]

def credentials(access, secret):
    os.environ["AWS_ACCESS_KEY_ID"] = access
    os.environ["AWS_SECRET_ACCESS_KEY"] = secret
    os.environ.pop("AWS_SESSION_TOKEN", None)

def run():
    required = ("EDAP_S3_ACCESS_KEY", "EDAP_S3_SECRET_KEY")
    if any(not os.environ.get(name) for name in required):
        raise RuntimeError("Set disposable EDAP_S3_ACCESS_KEY and EDAP_S3_SECRET_KEY, then start the local service.")
    credentials(*(os.environ[name] for name in required))
    if Path.cwd().resolve() != ROOT:
        raise RuntimeError("Run from the EDAP repository root.")
    local = "data/ch03_lab/sales_zstd.parquet"
    if not Path(local).is_file():
        raise FileNotFoundError(local)
    sql = (ROOT / "sql/03_remote_io.sql").read_text()
    # The static endpoint and scope are intentionally limited to the local lab.
    secret_sql = sql.split("-- Write ONLY")[0]
    prefix = "s3://edap-lab/workshop/" + uuid.uuid4().hex
    remote = prefix + "/sales.parquet"
    with duckdb.connect(":memory:") as con:
        con.execute(secret_sql)
        # One exact object; glob only the fresh, unique prefix as a listing test.
        con.execute(f"COPY (SELECT * FROM read_parquet('{local}')) TO '{remote}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        result = con.execute("SELECT COUNT(*), SUM(net_sales) FROM read_parquet(?)", [remote]).fetchall()[0]
        expected = con.execute("SELECT COUNT(*), SUM(net_sales) FROM read_parquet(?)", [local]).fetchall()[0]
        listed = con.execute("SELECT file FROM glob(?)", [prefix+"/*.parquet"]).fetchall()
        assert listed == [(remote,)], listed
        if result != expected:
            raise AssertionError(f"Remote glob result mismatch: {result}, {expected}")
        check_equal(con, f"read_parquet('{local}')", f"read_parquet('{remote}')")
        print("PASS authenticated upload, listing/glob and full remote row parity", result)
        print("Disposable object retained for authorized cleanup:", remote)

    credentials("invalid-" + secrets.token_hex(12), "invalid-" + secrets.token_hex(24))
    with duckdb.connect(":memory:") as con:
        con.execute(secret_sql)
        try:
            con.execute("SELECT COUNT(*) FROM read_parquet(?)", [remote]).fetchall()
        except duckdb.Error as exc:
            message = str(exc).lower()
            if not any(term in message for term in ("403", "401", "accessdenied", "invalidaccesskeyid", "signaturedoesnotmatch")):
                raise
            print("PASS invalid local credentials rejected")
        else:
            raise AssertionError("Invalid local credentials accepted")

if __name__ == "__main__":
    run()
