# DuckDB Engineering — first edition candidate v1.0.0-rc.2

Xto Vadking. Proposed candidate asset `EDAP-Companion-Engineering-v1.0.0-rc.2.zip`.
Not a public release or stable tag. The previous rc.1 archive is preserved.

- All 20 local capstone stages and the principal 69-command local walkthrough passed in the corrected rc.1 setup; retained prior verification.
- On revision b45380ccfa98d70da5af9ceea5eb9175104d7bdc, both hosted serving jobs and all four real live-service jobs succeeded. Actual container limits, read-only mounts, forced failure/restart, PostgreSQL source grants, S3 access denial, shared DuckLake concurrency, authenticated Iceberg REST writes and PostgreSQL-backed Airflow scheduler retry, failed publication and recovery were verified.
- Airflow recovery reconciled 100,001 sales facts, 100,323 inventory movements and USD 36,336,397.55 net sales. Four compact hosted evidence archives downloaded and matched GitHub artifact digests.
- Node.js 24-compatible Actions; exact dependency locks and service profiles retained.
- No real production environment, off-site failover, representative sustained SLA, independent engine migration or remote MotherDuck account validated. Read VERIFICATION.md for revision-specific evidence and reproduction. Release assets and approval still pending.

MIT applies only to original companion code. The book and third-party dependencies retain their own rights.
