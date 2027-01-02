# CONTEXT.md: Baton (baton-fencepost-orchestrator)

Read this first, every session. Spec: `docs/design.md` (§ refs below). State: `PROGRESS.md`. History: `docs/decisions.md`.

## What this is
Baton is a minimal distributed task-orchestration engine in Kotlin/Spring Boot, built around one hard problem:
running tasks reliably when workers crash, stall, or return late (leases, heartbeats, fencing tokens, idempotent
writes). A two-source pipeline (Cambodia weather + OpenAQ air quality) proves it. Three separately deployable
processes (API, scheduler, worker pool) share one Postgres and one Redis. Do not call it "microservices".

- **Core scope (Phases 1-3, §9/§12):** DAG resolution; task leasing with fencing-token crash recovery; two-source
  pipeline; JWT RBAC + audit log; basic CI; full-stack Compose.
- **Stretch (only after core ships):** leader election (DD-4); Prometheus + Grafana dashboard; Terraform VM (DD-3).

## Tech stack
JDK 21, Kotlin 2.3.10, Spring Boot 4.1.2, Gradle 9 (Kotlin DSL), Postgres via TimescaleDB, Redis Streams
(consumer groups: `XREADGROUP` + `XAUTOCLAIM`, Jedis), plain JDBC in `core`, Flyway
(schema migrations), Spring Data JPA (users/roles in `api` only, S7),
Kotest 6 + Testcontainers 2 (real Postgres/Redis, no mocks), GitHub Actions, Docker Compose.
Roles: `ADMIN` (DAGs, users), `OPERATOR` (trigger/retry/cancel), `VIEWER` (read-only); self-issued JWT.

## Modules (one Gradle multi-module repo)
- `core`: DAG model + DSL (§14), state rules, persistence, leasing/fencing, `TaskQueue` (Redis), `PollingLoop`; test fixtures.
  Library with no Spring dependency. `dag` is pure Kotlin; `persistence` is plain JDBC and depends on `dag`, never back.
- `definitions`: every pipeline's `DagDefinition` (`Dags.all`). No handlers. Used by scheduler and worker.
- `api`: control plane. JWT auth, RBAC, DAG registration, status/data endpoints, audit log.
- `scheduler`: sole migration + sync owner; reclaims leases, queues and publishes tasks, settles runs. Single instance.
- `worker`: handlers; claims and executes tasks; any number of instances. `e2e`: tests only.

Entry points follow `dev.baton.<module>.<Module>ApplicationKt` (bootJar `mainClass` is preconfigured).

## Commands
```
./gradlew check                       # THE GATE (needs Docker). `build` also assembles. Windows: .\gradlew.bat
cp .env.example .env                  # first time only
docker compose up -d --wait           # TimescaleDB + Redis, waits for healthchecks
docker compose down                   # add -v to wipe data
java -jar scheduler/build/libs/scheduler-0.1.0-SNAPSHOT.jar [--baton.trigger=toy-etl]
java -jar worker/build/libs/worker-0.1.0-SNAPSHOT.jar [--baton.toy.delay=20s]   # run several
```

## Conventions (non-negotiable)
- Persistence in `core` is plain JDBC: DAG definitions, runs, guarded state transitions, and lease/claim queries
  (`SELECT ... FOR UPDATE SKIP LOCKED` style). Spring Data JPA is for users/roles in the `api` module (S7) only.
  (DD-5, narrowed in S2.)
- Schema changes are Flyway migrations in `core/src/main/resources/db/migration` (`V<n>__name.sql`). Never edit a
  migration that has been committed; add the next one. States are `text` + CHECK; every timestamp is `timestamptz`.
- Every state change goes through `RunRepository`: the pure table check first, then ONE guarded statement
  (`UPDATE ... WHERE state = :expected`, row count checked) that writes `transition_log` in the same statement via a CTE.
  A loser or illegal move writes nothing and gets `StaleTransitionException` / `RetryGuardException` /
  `IllegalTransitionException` / `NotFoundException`. Never UPDATE `dag_run.state` or `task_run.state` anywhere else.
- Apps use `spring-boot-starter` only and build their own Hikari pool: no web server, Flyway or DataSource auto-config.
- All expiry comparisons use Postgres `NOW()`, never a local clock. (split-brain / clock skew)
- Every task's real write is an UPSERT on a natural key: ingest `(source, timestamp)`, store
  `(source, metric, timestamp)`; transform is a pure function.
- Every task-result write carries its fencing token; storage requires the CURRENT one. Fencing rejects stale writes;
  upserts prevent duplicates. S4 fences task state only; S6 must fence pipeline data.
- Each resilience mechanism gets a chaos test (e.g. kill a worker mid-task: another reclaims, no duplicate writes).
- Integration tests use Testcontainers 2 APIs (artifacts prefixed `testcontainers-`; e.g.
  `org.testcontainers.postgresql.PostgreSQLContainer`, non-generic). Take image tags from
  `ComposeImages.of("<service>")` so tests run the same images as `docker-compose.yml`. Share one container per spec.
- Malformed data goes to dead-letter/quarantine; never retry forever, never crash the pipeline.
- Pipeline = `DagDefinition` (persisted: names, deps, `maxRetries`; no lambdas) + handlers (in-process, looked up
  by (dag, task)). Scheduler/API use only `DagDefinition`. Pipelines are code-defined and synced to Postgres;
  no lambda upload. Each stored version is identified by the SHA-256 of `DagDefinition.canonicalForm()`; runs pin a version.
- `maxRetries` = retries after the first attempt (attempts = 1 + `maxRetries`), default 0, non-negative. A retry waits until `not_before` (5s doubling to 60s; claim and publish check it).
- Handlers receive `TaskContext(dagName, taskName, attempt, fencingToken)`. Handler/definition mismatch
  fails worker startup; an unknown task at run time is FAILED. Execution is at-least-once.

## State machines
```
Task attempt:  PENDING -> QUEUED -> LEASED -> RUNNING -> SUCCEEDED
                                              RUNNING -> FAILED -> retries left?  QUEUED (retry, after backoff)
                                                                -> none left?     DEAD_LETTERED
DAG run:       CREATED -> RUNNING -> SUCCEEDED
                                  -> FAILED            (a task exhausted its retries)
                                  -> PARTIALLY_FAILED  (some branches succeeded, others didn't)
                                  -> CANCELLED         (OPERATOR cancels manually)
               CREATED -> CANCELLED                    (added in S2)
Lease:         ACTIVE -(heartbeat on time)-> ACTIVE
               ACTIVE -(heartbeat missed past timeout)-> EXPIRED -> RECLAIMED (LEASED/RUNNING -> QUEUED, no backoff)
               Each grant carries a monotonically increasing fencing token (zombie worker defence).
```
Rules live in `dev.baton.core.dag` (`TaskTransitions`, `RunTransitions`, `RunOutcome`). Run FAILED vs
PARTIALLY_FAILED: settled with a dead-lettered task, and PARTIALLY_FAILED only if some SUCCEEDED task is not upstream
of any dead-lettered task. A PENDING task downstream of a dead-lettered one is "blocked" and does not hold the run open.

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
- Anything decided that the design doc does not cover goes in `docs/decisions.md` (append at the bottom).
- Return packet at the end of every session: full file paths (from repo root) + deleted files + commit message.
