"""Local no-network workshop: connection-scoped temporary S3 secret using synthetic values."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import secrets
import duckdb

def configure_ingestion_secret(con,key_id,secret_value,session_token=None):
    """Trusted ingestion worker only; use a dedicated process distinct from serving."""
    # Bind confidential values; never log the statement's parameters or secret_string.
    if session_token:
        con.execute("""CREATE SECRET edap_ingest IN connection (
            TYPE s3, PROVIDER config, KEY_ID ?, SECRET ?, SESSION_TOKEN ?,
            REGION 'us-east-1', SCOPE 's3://edap-raw/orders/'
        )""",[key_id,secret_value,session_token])
    else:
        con.execute("""CREATE SECRET edap_ingest IN connection (
            TYPE s3, PROVIDER config, KEY_ID ?, SECRET ?,
            REGION 'us-east-1', SCOPE 's3://edap-raw/orders/'
        )""",[key_id,secret_value])

def run(output:Path):
    output=output.resolve();output.mkdir(parents=True,exist_ok=False)
    with TemporaryDirectory(prefix="edap-secret-",dir=output) as d:
        secret_dir=Path(d)/"secrets";secret_dir.mkdir(mode=0o700)
        with duckdb.connect(config={"allow_unsigned_extensions":"false","secret_directory":str(secret_dir)}) as con:
            con.execute("""SET allow_community_extensions=false;
                        SET autoinstall_known_extensions=false;
                        SET autoload_known_extensions=false;
                        SET allow_extension_repositories='forbidden';
                        SET allow_persistent_secrets=false;
                        SET allow_unredacted_secrets=false""")
            # The administrator has already installed vetted httpfs for this DuckDB build.
            con.execute("LOAD httpfs")
            extension=con.execute("SELECT extension_name,loaded,extension_version FROM duckdb_extensions() WHERE extension_name='httpfs'").fetchall()
            fake_key="EDAP_TEST_"+secrets.token_hex(8)
            fake_secret=secrets.token_hex(24)
            fake_token=secrets.token_hex(12)
            configure_ingestion_secret(con,fake_key,fake_secret,fake_token)
            meta=con.execute("""SELECT name,type,provider,persistent,storage,scope
                  FROM duckdb_secrets() WHERE name='edap_ingest'""").fetchall()
            assert meta==[("edap_ingest","s3","config",False,"connection",["s3://edap-raw/orders/"])]
            matched=con.execute("FROM which_secret('s3://edap-raw/orders/day.parquet','s3')").fetchall()
            unmatched=con.execute("FROM which_secret('s3://edap-raw/other/day.parquet','s3')").fetchall()
            assert matched==[("edap_ingest","TEMPORARY","connection")] and unmatched==[]
            with con.cursor() as other:
                absent=other.execute("SELECT name FROM duckdb_secrets() WHERE name='edap_ingest'").fetchall()
                assert absent==[]
            # Check default redaction without retaining or printing the secret_string.
            redacted=con.execute("SELECT secret_string FROM duckdb_secrets() WHERE name='edap_ingest'").fetchone()[0]
            assert fake_secret not in redacted and fake_token not in redacted
            try:
                con.execute("""CREATE PERSISTENT SECRET edap_persist_probe (
                    TYPE s3, KEY_ID ?, SECRET ?, REGION 'us-east-1'
                )""",[fake_key,fake_secret])
            except duckdb.Error as exc:
                # Never preserve raw exception strings that might include input values.
                assert "persistent" in str(exc).lower()
                rejected=type(exc).__name__
            else: raise AssertionError("Persistent secret was accepted")
            con.execute("DROP SECRET edap_ingest")
            assert con.execute("SELECT name FROM duckdb_secrets() WHERE name='edap_ingest'").fetchall()==[]
            assert list(secret_dir.iterdir())==[]
        report={"duckdb":duckdb.__version__,"extension":extension,"metadata":meta,
                "matching_scope":matched,"outside_scope":unmatched,"other_connection":absent,
                "redaction_verified":True,"persistent_rejected":rejected,"drop_verified":True,
                "secret_directory_empty":True,"synthetic_credentials":True,"network_requests":False}
        payload=json.dumps(report,indent=2)
        assert fake_key not in payload and fake_secret not in payload and fake_token not in payload
    (output/"secret_evidence.json").write_text(payload+"\n")
    print("PASS connection-scoped secret, scope matching, redaction, persistence rejection, drop and no network")
    return report

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,required=True)
    run(p.parse_args().output)
