# EDAP local analytical service and DataOps operations

## Access and identity
- Only the trusted operator provisions local HMAC signing keys and signs
  local test tokens. Never expose the signer/key or enable raw access logs.
  Production requires independent TLS and managed signing-key validation.
- 401: verify token expiry, issuer/audience, clock and signature. Do not
  paste tokens into incident logs. 403: review server-side authorization
  mapping; do not bypass the policy.
- /healthz indicates that verified snapshot startup completed, not that
  the upstream data is fresh. /metrics is restricted to edap-monitor.

## Performance and availability
- 503 capacity busy means one admitted query is already active. Back off
  using Retry-After; do not submit unbounded concurrent requests.
- Scrape HTTP and query duration, request status, in-flight and Linux
  process RSS/CPU from the monitor-only registry. Compare with validated
  Chapter 8 budgets. Retain release/request IDs in restricted logs only.
- Local alert state changes: error fraction >= 5% or sample-nearest-rank
  P95 > 250 ms for last up to 100 eligible sales responses (2xx,5xx),
  with >=10 samples. Investigate release, query duration and resource
  conditions. Alert history is not durable in-memory.

## Publication and freshness
- Schedule monitor_release.py against verified governed root. Exit code
  1 means verify artifacts/pointer/permissions; keep the last verified
  reader running if safe. Never mutate its release. Exit 2 means check
  upstream batch/watermark lag against business SLA; avoid republishing
  incomplete material. Exit 0 means verified and within stated age limit.
- The fixture watermark is Jan 27, 2026. Use --as-of only in labeled
  synthetic checks; omit for the real schedule. Distinguish release age
  from business-data watermark age.
- A service instance is pinned until restart; coordinate rolling
  replacement only after new manifest acceptance. Do not delete readers'
  retained files or automatically advance a failed candidate.
- External collector, alert delivery, authentication, process isolation
  and production load/cancellation testing remain deployment checks.

## Chapter 9 integrated service triage and rollback
- Run scripts/diagnose_service.py with the approved governed root, a
  separate scratch root and --check-key (uses EDAP_JWT_KEY_FILE).
  Exit 0 confirms a separate restricted reader and fact count; exit 1
  reports the failed stage without secrets. This does not probe an
  existing process or establish data freshness.
- 401: check signature, issuer/audience and issue/expiry/not-before
  timestamps with the trusted identity issuer. 403: verify identity
  mapping and store/monitor privilege in config/policy.json. Never
  broaden permissions to make a denial disappear. 422: validate date
  interval and format. 503: back off; 500: correlate the request ID
  against protected logs and check release, engine and resource budgets.
- Inspect extension inventory with a separate trusted operator engine:
  SELECT version(); PRAGMA platform; SELECT extension_name, installed,
  loaded, extension_version FROM duckdb_extensions(); do not relax the
  restricted API connection merely to make an inventory query succeed.
  Use only approved, compatible signed extensions in ingestion/lakehouse
  workers. Keep native serving release and service extension restrictions.
- If a candidate cannot start, preserve the old reader and its immutable
  database. Verify the candidate pointer, manifest, owners/permissions,
  available private scratch and expected settings. An authorized operator
  can select a known-good retained verified release using atomic pointer
  publication under the existing single-writer coordination, then start
  a replacement service. The pointer alone does not switch a running
  reader; validate its returned release ID before routing traffic.
  Monitor deployment health and freshness separately, and retain old
  releases until all consumers are retired.

## Chapter 10.2 deployment preflight
- Check supported Linux amd64 and Compose v2; verify approved image
  digest and lock versions. Never run the lab container as root.
  Ensure the UID/GID and read-only key/release mount permissions match
  the approved reader, separate private scratch, free loopback port and
  sufficient disk/memory. Do not globally relax permissions.
- Validate configuration with docker compose -f infra/compose.yml config
  --quiet; start with up --build --wait --wait-timeout 120. Readiness is
  not freshness. Run scripts/smoke_service.py against the known fixture,
  verify expected release ID and exact result, 401/403 and metrics
  enforcement. Inspect structured logs and run freshness monitor.
- CI delivery produces a commit-tagged candidate archive only on an
  explicitly dispatched successful run. Verify provenance independently
  and artifact checksums, load the candidate, compare image ID with
  the reviewed workflow record, stage separately using EDAP_API_IMAGE,
  up --no-build --pull never --wait, and test before traffic routing.
  Retain old data and candidate service until approved; do not mistake
  image tags or local readiness for production certification.
- Docker runtime, network/IAM/identity/TLS, real cgroup enforcement,
  signed artifact release and traffic switching still need live evidence.

## 10.3–10.4 recovery/reliability operator checks
- Retain the last verified governed release across the backup operation.
  Run restore.py backup and securely retain its checksum independently.
  Restore into a new private root, validate receipt and source artifact
  identity, and only after successful final validation start a new
  service against that root. Never overwrite the active root or point
  traffic at an incomplete copy. Schedule encrypted, off-host copies and
  separate mutable ingestion/catalog/object/storage/scheduler backups.
- Rehearse engine migrations on independent copies using
  upgrade_rehearsal.py and the exact target engine + extensions; check
  full schema/row parity, KPI/regression and release identity policy.
  Do not publish the scratch database or assume an older engine can
  read a file merely from the storage tag.
- Run test_ch10_reliability.py on the synthetic release only, in its
  isolated process. Review normal-load p95 and success rate, all
  status counts, successful throughput, RSS samples and alert state.
  503 is an intentional capacity refusal but a user-visible failure
  unless a client successfully retries within its budget. Do not treat
  fast 503 responses as increased analytical capacity. Back off and
  size independent read-only replicas for the workload.
- Abrupt process interruption: existing immutable release is intact;
  confirm service unavailable, start approved replacement, verify release
  ID, auth and exact result, and check for stranded private scratch
  only after confirming the original process is gone. Process-local
  counters reset on restart; external collection is required for
  durable evidence. Actual off-host and full platform DR, production
  load/SLO and Docker/CI remain pending.

### Capstone triage

Run `scripts/diagnose_capstone.py --run-root data/ch10_capstone` in the
locked core environment, preserving all existing releases. Inspect
`capstone_report.json` and the private log of the first failed stage.
Never re-run an interrupted capstone in the same directory. In a deployed
pipeline, use the recorded batch/run identity for safe stage replay;
verify the existing committed pointer before retrying a publication.
If a validation failure is deterministic, quarantine the candidate and
repair the source/schema contract before replay. If an artifact hash or
lineage differs, stop promotion; use an independently verified backup
and authorized recovery procedure. Do not regenerate a checksum to
legitimize changed data. A healthy reader may still serve stale data;
check watermark separately against the freshness budget. The local
diagnostic cannot verify external services or production availability.

### Production approval boundary (Appendix C)

Use ops/production_readiness.md for the target deployment checklist.
Run the read-only local evidence review only after the clean capstone.
Confirm external authentication, authorization, data freshness, workload
SLOs, backups and recovery on the real system; do not infer them from
the synthetic clock, file checks or passing local evidence. Obtain
authorized review and preserve rollback identity and audit evidence.
