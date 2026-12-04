# PROGRESS.md

Single source of truth for build state. Spec: design doc (`docs/design.md`). Per-session context: `CONTEXT.md`.
One slice per session. Commit to `main` only when `./gradlew check` is green.

## Slice map

| Slice | Scope | Design ref | Test mode | Status |
|---|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | §4, §14 | n/a | Done (gate green) |
| S1 | DAG model, Kotlin DSL, dependency resolution, cycle detection (pure Kotlin in `core`, no DB) | §14, §6.1 | Tests-led | Not started |
| S2 | Postgres schema + persistence + task/DAG-run state transitions (illegal transitions rejected, state survives restart) | §6.1, §6.2, DD-5 | Tests-led (Testcontainers) | Not started |
| S3 | Single scheduler + one worker + 3-task DAG end to end. **Phase 1 DoD:** runs end to end, transitions visible in Postgres, survives mid-run restart | §9 Phase 1 | Alongside | Not started |
| S4 | Redis Streams, multiple workers, leases + heartbeats + fencing tokens (jOOQ/JDBC): stale-token write rejected, expired lease reclaimed | §6.3, DD-5 | Red-green | Not started |
| S5 | Retries/backoff, dead-letter handling, worker-kill chaos test. **Phase 2 DoD:** kill a worker mid-task, another completes it, no duplicate writes | §9 Phase 2, §11 | Red-green (chaos test first) | Not started |
| S6 | Weather + OpenAQ ingestors, transform, store (TimescaleDB, natural-key UPSERTs), quarantine | §10, §14 | Alongside | Not started |
| S7 | API: JWT auth, three roles, `@PreAuthorize`, audit log, status + data-serving endpoints (DD-2) | DD-2, §9 Phase 3 | Alongside | Not started |
| S8 | README (with out-of-scope table), GitHub Actions CI, full-stack Compose, per-endpoint role checks | §8, §9 Phase 3 | n/a | Not started |

Milestone reviews (independent, Template 3) at the end of S3, S5, S8. Tag after each phase DoD is verified:
`phase1-done` (S3), `phase2-done` (S5), `phase3-done` (S8).

## Next
S1: DAG model, Kotlin DSL, dependency resolution, cycle detection.

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.
- Stretch: scheduler leader election + failover chaos test (DD-4, §6.4).
- Stretch: Prometheus + Grafana observability; Grafana dashboard.
- Stretch: Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.
- Before S6: verify OpenAQ's current API access/auth requirements.
- Before S2: choose a schema-migration approach (not specified in the design doc); record it below.
- When a module needs them: add jOOQ/JDBC, JPA, Redis client, web, and security dependencies to the relevant module only.
- CI image pull: consider pinning the TimescaleDB image tag once the stack is stable.

## Decisions not in the design doc
- Versions pinned at S0: JDK 21, Kotlin 2.3.10, Spring Boot 4.1.2, Gradle 9.0.0 (wrapper), Kotest 6, Testcontainers 2.
- Base package: `dev.baton.<module>`.
- S0 slice map was renumbered to match the agreed slice map (schema/persistence is S2, not part of S1).