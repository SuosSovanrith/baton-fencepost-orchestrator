# CONTEXT.md: Baton (baton-fencepost-orchestrator)

Read this first, every session. Spec: `docs/design.md` (§ refs below). Current state: `PROGRESS.md`.

## What this is
Baton is a minimal distributed task-orchestration engine in Kotlin/Spring Boot, built around one hard problem:
running tasks reliably when workers crash, stall, or return late (leases, heartbeats, fencing tokens, idempotent
writes). A real two-source pipeline (Cambodia weather + OpenAQ air quality) runs on it as proof. It is a
distributed system of three separately deployable processes (API, scheduler, worker pool) sharing one Postgres
and one Redis. Do not call it "microservices".

- **Core scope (Phases 1-3, §9/§12):** DAG resolution; task leasing with fencing-token crash recovery; two-source
  pipeline; JWT RBAC + audit log; basic CI; full-stack Compose.
- **Stretch (only after core ships):** scheduler leader election (DD-4); Prometheus + Grafana; Terraform
  single-VM (DD-3); Grafana dashboard.

## Tech stack
JDK 21, Kotlin 2.3.10, Spring Boot 4.1.2, Gradle 9 (Kotlin DSL), Postgres via TimescaleDB, Redis Streams
(consumer groups: `XREADGROUP` + `XCLAIM`), jOOQ or plain JDBC (lease/claim), Spring Data JPA (CRUD),
Kotest 6 + Testcontainers 2 (real Postgres/Redis, no mocks), GitHub Actions, Docker Compose.
Roles: `ADMIN` (DAGs, users), `OPERATOR` (trigger/retry/cancel), `VIEWER` (read-only); self-issued JWT.

## Modules (one Gradle multi-module repo)
- `core`: entities, DB access, leasing/fencing logic, DAG model + Kotlin DSL (§14). Library, not an app.
- `api`: control plane. JWT auth, RBAC, DAG registration, status/data endpoints, audit log.
- `scheduler`: finds ready tasks (deps satisfied) and pushes task IDs to Redis. Single instance in core scope.
- `worker`: claims tasks from the Redis consumer group, executes, writes results to Postgres. Horizontally scalable.

Entry points follow `dev.baton.<module>.<Module>ApplicationKt` (bootJar `mainClass` is preconfigured).

## Commands
```
./gradlew check                       # THE GATE: compile + all tests
./gradlew build                       # check + assemble
./gradlew :core:test                  # single module
cp .env.example .env                  # first time only
docker compose up -d --wait           # TimescaleDB + Redis, waits for healthchecks
docker compose down                   # add -v to wipe data
./gradlew :api:bootRun                # needs infra up; service main classes arrive in later slices
./gradlew :scheduler:bootRun
./gradlew :worker:bootRun
```

## Conventions (non-negotiable)
- jOOQ/plain JDBC for lease/claim queries (`SELECT ... FOR UPDATE SKIP LOCKED` style); Spring Data JPA for CRUD
  only (DAG definitions, users/roles). (DD-5)
- All expiry comparisons use Postgres `NOW()`, never a local clock. (split-brain / clock skew)
- Every task's real write is an UPSERT on a natural key: ingest `(source, timestamp)`, store
  `(source, metric, timestamp)`; transform is a pure function.
- Every task-result write carries its fencing token; storage rejects a token lower than the highest accepted
  for that task. Fencing rejects stale writes; upserts prevent duplicate writes. Two mechanisms, two problems.
- Each resilience mechanism gets a chaos test (e.g. kill a worker mid-task: another reclaims, no duplicate writes).
- Integration tests use Testcontainers 2 APIs (artifacts prefixed `testcontainers-`; e.g.
  `org.testcontainers.postgresql.PostgreSQLContainer`, non-generic). Take image tags from
  `ComposeImages.of("<service>")` so tests run the same images as `docker-compose.yml`. Share one container per spec.
- Malformed data goes to dead-letter/quarantine; never retry forever, never crash the pipeline.
- Pipeline = `DagDefinition` (persisted: names, deps, `maxRetries`; no lambdas) + handlers (in-process, looked up
  by (dag, task)). Scheduler/API use only `DagDefinition`. Pipelines are code-defined and synced to Postgres;
  no lambda upload. S2 hashes `DagDefinition.canonicalForm()` for per-run versioning.
- `maxRetries` = retries after the first attempt (attempts = 1 + `maxRetries`), default 0, non-negative.
- Handlers receive `TaskContext(dagName, taskName)`; S4 adds attempt + fencing token. Missing handler = fail/quarantine.

## State machines
```
Task attempt:  PENDING -> QUEUED -> LEASED -> RUNNING -> SUCCEEDED
                                              RUNNING -> FAILED -> retries left?  QUEUED (retry)
                                                                -> none left?     DEAD_LETTERED
DAG run:       CREATED -> RUNNING -> SUCCEEDED
                                  -> FAILED            (a task exhausted its retries)
                                  -> PARTIALLY_FAILED  (some branches succeeded, others didn't)
                                  -> CANCELLED         (OPERATOR cancels manually)
Lease:         ACTIVE -(heartbeat on time)-> ACTIVE
               ACTIVE -(heartbeat missed past timeout)-> EXPIRED -> RECLAIMED by a different worker
               Each grant carries a monotonically increasing fencing token (zombie worker defence).
```

## Out of scope (state in README as a deliberate boundary)
- Airflow/Temporal/Dagster feature parity: backfills, dynamic task mapping, SLA alerting, complex trigger rules.
- Custom frontend/React dashboard (Grafana is the stretch visualization).
- Separate identity provider, third-party OAuth2 login, refresh-token rotation, multi-tenant orgs.
- Full cloud topology: Kubernetes, managed DB, load balancers, autoscaling, secrets manager.

## Workflow rules
- Never claim tests pass without seeing real output. If a command was not run, say so.
- Plan before code. One slice per session. Stay in scope: park extras in `PROGRESS.md` under "Later".
- Follow the slice's test mode in `PROGRESS.md` (Tests-led, Alongside, Red-green; S5 writes the chaos test first).
- Commit to `main` only when `./gradlew check` is green. Milestone reviews and `phaseN-done` tags are listed in `PROGRESS.md`.
- Anything decided that the design doc does not cover goes in `PROGRESS.md` under "Decisions not in the design doc".
- Return packet at the end of every session: full file paths (from repo root) + deleted files + commit message.