"""Run a local dbt command in a fresh process with network access disabled."""
import os
import sys

os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
os.environ["DBT_VERSION_CHECK"] = "false"

def offline(event, args):
    if event in ("socket.connect", "socket.getaddrinfo"):
        raise RuntimeError("Network is disabled for this local dbt run")

sys.addaudithook(offline)
from dbt.cli.main import dbtRunner

result = dbtRunner().invoke(sys.argv[1:])
if result.exception:
    print(result.exception, file=sys.stderr)
sys.exit(0 if result.success else 1)
