# PROGRESS.md

Single source of truth for build state. Spec: design doc. Per-session context: `CONTEXT.md`.
Slices follow the phased plan (§9). One slice per session.

## Slice map

| Slice | Scope | Phase | Status |
|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | - | Files written, gate not yet run |
| S1 | Core model: Postgres schema, task/DAG-run state enums, Kotlin DSL (§14), dependency resolution + unit tests | 1 | Not started |
| S2 | Single-node scheduler + one worker; 3-task DAG (ingest, transform, store) end to end; survives restart mid-run | 1 | Not started |
| S3 | Leases, heartbeats, fencing tokens (jOOQ/JDBC claim queries); retries with backoff | 2 | Not started |
| S4 | Multiple workers via Redis Streams consumer groups; `XCLAIM` reclaim; worker-kill chaos test (no duplicate writes) | 2 | Not started |
| S5 | Two-source pipeline (weather + OpenAQ): ingest, validate, transform, store to TimescaleDB, natural-key upserts, dead-letter | 2 | Not started |
| S6 | JWT auth, three roles (`ADMIN`/`OPERATOR`/`VIEWER`), `@PreAuthorize`, audit log (DD-2) | 3 | Not started |
| S7 | DAG-run state aggregation (incl. `PARTIALLY_FAILED`, cancel), status + data-serving endpoints | 3 | Not started |
| S8 | Delivery: README (with out-of-scope table), GitHub Actions CI, full-stack Compose, per-endpoint role checks | 3 | Not started |

## Next
S0: run the gate (`./gradlew check`) and confirm it is green, then start S1.

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.
- Stretch: scheduler leader election + failover chaos test (DD-4, §6.4).
- Stretch: Prometheus + Grafana observability; Grafana dashboard.
- Stretch: Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.
- Before S5: verify OpenAQ's current API access/auth requirements.
- Before S1: choose a schema-migration approach (not specified in the design doc); record it below.
- When a module needs them: add jOOQ/JDBC, JPA, Redis client, web, and security dependencies to the relevant module only.
- CI image pull: consider pinning the TimescaleDB image tag once the stack is stable.

## Decisions not in the design doc
_(none yet)_
