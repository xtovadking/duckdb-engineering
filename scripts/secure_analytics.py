"""Trusted application query layer over a pinned, verified native EDAP release.

A subject here must come from validated authentication, not a caller-supplied header.
This module does not implement identity verification or an OS sandbox.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from governed_release import current

ROOT=Path(__file__).resolve().parents[1]
POLICY_PATH=ROOT/"config/policy.json"
STORE_SALES_SQL="""SELECT COUNT(*) AS sales_lines,
       COALESCE(SUM(net_sales), CAST(0 AS DECIMAL(38,2))) AS net_sales
FROM analytics.fact_sales
WHERE store_id = ?
  AND sales_date >= ?
  AND sales_date < ?"""

@dataclass(frozen=True)
class SalesResult:
    sales_lines:int
    net_sales:Decimal

@dataclass(frozen=True)
class SecureSession:
    release_id:str
    connection:duckdb.DuckDBPyConnection

def authorize_store(subject: str, store_id: str, policy: dict) -> None:
    """Deny by default; caller must supply an independently authenticated subject."""
    if not isinstance(subject,str) or not isinstance(store_id,str):
        raise PermissionError("Store access denied")
    if store_id not in policy["subjects"].get(subject, []):
        raise PermissionError("Store access denied")

def store_sales(session: SecureSession, subject: str, store_id: str,
                start: date, end: date, policy: dict) -> SalesResult:
    authorize_store(subject,store_id,policy)
    if type(start) is not date or type(end) is not date or not 0 < (end-start).days <= policy["max_date_span_days"]:
        raise ValueError("Invalid reporting date interval")
    rows=session.connection.execute(STORE_SALES_SQL,[store_id,start,end]).fetchall()
    return SalesResult(*rows[0])

def load_policy():
    policy=json.loads(POLICY_PATH.read_text())
    if policy.get("version")!=1 or policy.get("max_date_span_days")!=31:
        raise ValueError("Unsupported policy contract")
    if not isinstance(policy.get("subjects"),dict) or any(
        not isinstance(subject,str) or not subject or not isinstance(stores,list) or
        not all(isinstance(s,str) and s for s in stores)
        for subject,stores in policy["subjects"].items()):
        raise ValueError("Invalid store policy")
    return policy

def restrict(con, temp_dir:Path):
    """Apply service settings before exposure; never accept user SQL or setting overrides."""
    con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='512MB'")
    con.execute("SET temp_directory = ?",[str(temp_dir)])
    con.execute("SET max_temp_directory_size='256MB'")
    con.execute("""SET allow_community_extensions=false;
        SET autoload_known_extensions=false;
        SET autoinstall_known_extensions=false;
        SET allow_extension_repositories='forbidden';
        SET allow_persistent_secrets=false;
        SET allow_unredacted_secrets=false;
        SET allowed_configs=[];
        SET enable_external_access=false;
        SET lock_configuration=true""")

@contextmanager
def open_restricted_release(governed_root:Path, scratch:Path):
    """Trusted startup verifies the release and opens it read-only; use one owning thread at a time."""
    release,_=current(governed_root.resolve())
    scratch=scratch.resolve()
    if scratch.is_relative_to(governed_root.resolve()) or governed_root.resolve().is_relative_to(scratch):
        raise ValueError("Separate private scratch root required")
    scratch.mkdir(parents=True,exist_ok=True)
    with TemporaryDirectory(prefix="edap-reader-",dir=scratch) as d:
        private=Path(d)
        secrets=private/"secrets";secrets.mkdir(mode=0o700)
        spill=private/"spill";spill.mkdir(mode=0o700)
        with duckdb.connect(str(release/"governed.duckdb"),read_only=True,
                            config={"allow_unsigned_extensions":"false","secret_directory":str(secrets)}) as con:
            restrict(con,spill)
            yield SecureSession(release.name,con)
