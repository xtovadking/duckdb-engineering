# EDAP local acceptance and production readiness checklist

This is an operational approval template, not proof of production readiness.
Local synthetic acceptance is reproducible with a clean capstone followed
by scripts/verify_readiness.py. The existing reference profile passed all
20 local stages. Do not promote unverified artifacts or treat local
benchmark results as production service-level objectives.

## Required production approval record

Record release ID and manifest digest, approved configuration and image
digest, environment, workload, evidence location, check owner, time of
review, rollback target, reviewer and final promotion decision. Optional
services require documented applicability and approval; they are not
silently converted into mandatory dependencies or marked passed.

- [ ] Dependency/extension/image provenance verified; reviewed immutable
  CI action revisions, vulnerability scan, signed release and deployment
  artifacts, and secret-free source confirmed.
- [ ] Intended production source and shared catalog connections,
  object storage, REST catalog writes and actual Airflow execution (when
  in scope) tested with service identities and least privilege.
- [ ] External identity provider/token verification, TLS, scoped
  authorization, OS/cgroup/network limits, and extension/file access
  restrictions verified against allowed and denied requests.
- [ ] Data-contract, key, watermark, quality and manifest reconciliation
  tests pass on representative authorized data; failed gate cannot
  advance a publication pointer; safe replay and old-reader continuity.
- [ ] CI/container start, versioned mounts, health/ready checks, release
  switching and rollback rehearsed in target infrastructure.
- [ ] Sustained representative workload meets availability, latency,
  successful throughput, memory, CPU and spill budgets. Count 503 and
  transport errors, not only successful-query latency.
- [ ] Durable telemetry, alert routing, ownership, escalation, freshness
  threshold, backup schedules and retention configured and exercised.
- [ ] Off-host encrypted full-platform recovery verified against
  organization-approved RPO/RTO; restore mutable ingestion, metadata,
  orchestration, storage objects, and immutable serving artifacts.
- [ ] Version upgrade/rollback independently tested on target runtime
  and extension versions; permissions and recovery instructions recorded.
- [ ] Optional managed cloud separately approved and tested if included.
- [ ] Authorized reviewer signs promotion and incident/rollback runbook.

## Local-only evidence review

From the project root with the core environment active, use the capstone run
directory and the synthetic clock specified internally:

```bash
python scripts/verify_readiness.py --run-root data/ch10_capstone
python tests/test_readiness.py --run-root data/ch10_capstone
python scripts/verify_readiness.py --run-root data/ch10_capstone --require-production
```

The first command returns 0 only for verified local evidence. The last
command intentionally returns 2 even if local evidence is valid: this tool
cannot authorize production. Missing or inconsistent local evidence exits 1.
It checks current artifacts plus existing recorded evidence, not fresh service
execution or externally signed attestation. The reference reports were produced
in the same local environment, not independently witnessed. The actual system
clock must be used for live freshness checks. Do not use the simulated
fixture clock for production alerts.

Reference restore plus authenticated HTTP smoke: 1.1786 seconds.
Reference restart plus first correct query: 0.5889 seconds.
These cover the immutable serving release on a local lab, not off-host
or full-platform recovery. Latest backed-up release is the lab recovery
point; real business RPO must be agreed and measured.

At 4 and 8 concurrent closed-loop clients the local test observed
94/120 and 97/120 HTTP 503 responses. Correct rejection behavior protects
resources but fails any ordinary high-availability target. Capacity sizing,
backpressure, bounded client retries, multiple replicas and realistic
sustained load must be validated separately.
