# PROGRESS.md

Single source of truth for build state. Spec: design doc (`docs/design.md`). Per-session context: `CONTEXT.md`.
One slice per session. Commit to `main` only when `./gradlew check` is green.

## Slice map

| Slice | Scope | Design ref | Test mode | Status |
|---|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | §4, §14 | n/a | Done (gate green) |
| S1 | DAG model, Kotlin DSL, dependency resolution, cycle detection (pure Kotlin in `core`, no DB) | §14, §6.1 | Tests-led | Done (gate green) |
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
S2: Postgres schema + persistence + task/DAG-run state transitions (§6.1, §6.2, DD-5).
Choose the schema-migration approach first (see Later).

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.
- Stretch: scheduler leader election + failover chaos test (DD-4, §6.4).
- Stretch: Prometheus + Grafana observability; Grafana dashboard.
- Stretch: Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.
- Before S6: verify OpenAQ's current API access/auth requirements.
- S2: choose a schema-migration approach (not specified in the design doc) and record it below.
- S2: define DAG-run FAILED vs PARTIALLY_FAILED precisely (they overlap when one branch dead-letters beside a
  successful one). Pin a definition version/hash per run (input: `DagDefinition.canonicalForm()`) so editing a
  DAG cannot change a run in flight. Decide rows vs JSONB for stored definitions (lean: rows) and the
  code-to-Postgres sync mechanism.
- S3: decide where pipeline declarations live. Scheduler/API need only `DagDefinition` and must not depend on
  worker code. A task whose handler is missing in the worker (deploy skew) must fail or quarantine, never skip.
- S4: extend `TaskContext` with attempt number and fencing token.
- S5: blocked-task ("can never run") logic. Downstream tasks of a dead-lettered task stay PENDING forever, and
  DAG-run completion needs to know they are blocked.
- S7: revisit design wording on DAG registration. DD-2/§4/§5 say the API registers DAGs, but pipelines are
  code-defined (handlers are lambdas); registration means structure synced to Postgres, not code upload.
- Handle-based dependency references (typo-proof `dependsOn`) instead of strings.
- When a module needs them: add jOOQ/JDBC, JPA, Redis client, web, and security dependencies to the relevant module only.
- CI image pull: consider pinning the TimescaleDB image tag once the stack is stable.

## Decisions not in the design doc
- Versions pinned at S0: JDK 21, Kotlin 2.3.10, Spring Boot 4.1.2, Gradle 9.0.0 (wrapper), Kotest 6, Testcontainers 2.
- Base package: `dev.baton.<module>`.
- S0 slice map was renumbered to match the agreed slice map (schema/persistence is S2, not part of S1).
- S1: `maxRetries` = retries after the first attempt (attempts = 1 + `maxRetries`), default 0, non-negative.
- S1: a pipeline is `DagDefinition` (persistable, no lambdas) plus handlers (in-process). `dag { }` returns a
  `Pipeline` holding both. `execute { }` is required on every DSL task.
- S1: handlers are `TaskHandler.handle(TaskContext(dagName, taskName))`. The section 14 call site
  `execute { X.run() }` compiles unchanged via the implicit `it`.
- S1: DAG and task names must be non-blank with no leading/trailing whitespace; no other character rules (S2 may
  add DB constraints). `dependsOn` is a set, stored de-duplicated and sorted. A self-dependency is a cycle.
  Dependencies may point at tasks declared later.
- S1: resolution rules. Topological order breaks ties by declaration order. A task is ready when it is PENDING and
  every dependency is SUCCEEDED; a state map missing any task throws.
- S1: `DagDefinition.canonicalForm()` (format `baton-dag/v1`) is independent of declaration and dependency order,
  and uses length-prefixed strings so it is unambiguous. It is the input for S2's version hash.
- S1: `dependenciesOf`/`dependentsOf` are members of `DagDefinition` (they use a precomputed reverse index);
  `topologicalOrder`/`readyTasks` are extensions in `DagResolution.kt`.