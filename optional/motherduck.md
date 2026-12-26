# Optional MotherDuck lab (Chapter 10.1)
Not a dependency of EDAP. Use a separate client environment, a currently
supported signed MotherDuck extension for DuckDB 2.0.1 / Linux amd64,
an approved isolated lab database, network access, access tokens and
an approved usage/billing policy. Confirm provider compatibility and
the current account's quotas, regions and permissions before enabling
the lab. Never reuse the serving JWT key or relax API external-access
restrictions. No account, token, network connection or billed operation
was supplied or executed in the companion validation.

Prepare only the Chapter 6 seed-42 synthetic fixture (no production
data). This command writes a local fact projection of store/date/net
sales plus a separate release receipt and verifies exact local parity:

```bash
python optional/motherduck_smoke.py --governed-root "$EDAP_GOVERNED_ROOT" \
    --prepare data/cloud_lab
```

An authorized operator must provision an empty MotherDuck database (for
example edap_lab) and use approved write credentials in a separate
client to import these two local Parquet files as analytics.fact_sales
and analytics.edap_release_receipt. The following candidate provisioning
SQL assumes the supported hybrid client can read the specified local
paths (use absolute paths, no confidential data, no overwrite):

```sql
-- Run only with explicit approval in the isolated lab database.
CREATE SCHEMA analytics;
CREATE TABLE analytics.fact_sales AS
SELECT * FROM read_parquet('/absolute/path/cloud_lab/fact_sales.parquet');
CREATE TABLE analytics.edap_release_receipt AS
SELECT * FROM read_parquet('/absolute/path/cloud_lab/edap_release_receipt.parquet');
```

These remote statements are planned, not executed. Use account-approved
import methods if hybrid local reads are unavailable. Give the smoke
client a read-only credential scoped to the lab; securely provision
MOTHERDUCK_TOKEN, never print it or add it to source code. Confirm the
provider supports the pinned version; if not, use a separately approved
compatible client profile, never silently upgrade the EDAP core. Inspect
and approve costs/data handling before any upload or query.

```bash
python optional/motherduck_smoke.py --governed-root "$EDAP_GOVERNED_ROOT" \
    --cloud-database edap_lab --approve-cloud-query
```

The probe connects to md:edap_lab, compares the release receipt, exact
store interval KPI (7461 lines, 2749671.69), and complete synthetic
fact count/total with the verified local snapshot. It performs only
SELECT statements. Account permission enforcement, actual cloud receipt
and results, provider compatibility and costs remain pending; this
is not a verified cloud deployment. Retire the dedicated lab using
the provider-approved cleanup procedure when finished.
