# PROGRESS.md

Single source of truth for build state. Spec: design doc (`docs/design.md`). Per-session context: `CONTEXT.md`.
One slice per session. Commit to `main` only when `./gradlew check` is green.

## Slice map

| Slice | Scope | Design ref | Test mode | Status |
|---|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | §4, §14 | n/a | Done (gate green) |
| S1 | DAG model, Kotlin DSL, dependency resolution, cycle detection (pure Kotlin in `core`, no DB) | §14, §6.1 | Tests-led | Done (gate green) |
| S2 | Postgres schema + persistence + task/DAG-run state transitions (illegal transitions rejected, state survives restart). Two packets: **A** pure rules + V1 migration + `DagRepository.sync`; **B** run lifecycle, guarded transitions, transition log, race + restart tests | §6.1, §6.2, DD-5 | Tests-led (Testcontainers) | Done (gate green) |
| S3 | Single scheduler + one worker + 3-task DAG end to end. **Phase 1 DoD:** runs end to end, transitions visible in Postgres, survives mid-run restart | §9 Phase 1 | Alongside | Not started |
| S4 | Redis Streams, multiple workers, leases + heartbeats + fencing tokens (jOOQ/JDBC): stale-token write rejected, expired lease reclaimed | §6.3, DD-5 | Red-green | Not started |
| S5 | Retries/backoff, dead-letter handling, worker-kill chaos test. **Phase 2 DoD:** kill a worker mid-task, another completes it, no duplicate writes | §9 Phase 2, §11 | Red-green (chaos test first) | Not started |
| S6 | Weather + OpenAQ ingestors, transform, store (TimescaleDB, natural-key UPSERTs), quarantine | §10, §14 | Alongside | Not started |
| S7 | API: JWT auth, three roles, `@PreAuthorize`, audit log, status + data-serving endpoints (DD-2) | DD-2, §9 Phase 3 | Alongside | Not started |
| S8 | README (with out-of-scope table), GitHub Actions CI, full-stack Compose, per-endpoint role checks | §8, §9 Phase 3 | n/a | Not started |

Milestone reviews (independent, Template 3) at the end of S3, S5, S8. Tag after each phase DoD is verified:
`phase1-done` (S3), `phase2-done` (S5), `phase3-done` (S8).

## Next
S3: single scheduler + one worker + a 3-task DAG end to end (Phase 1 DoD). Start by choosing the migration owner and the
process that runs `DagRepository.sync` (see Later). The S2 building blocks are `DagRepository`, `RunRepository`
(`createRun`, guarded `transitionTask`/`transitionRun`, `taskStates`, `transitionLog`), `readyTasks` and `RunOutcome`.

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.
- Stretch: scheduler leader election + failover chaos test (DD-4, §6.4).
- Stretch: Prometheus + Grafana observability; Grafana dashboard.
- Stretch: Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.
- Before S6: verify OpenAQ's current API access/auth requirements.
- S3: decide where pipeline declarations live. Scheduler/API need only `DagDefinition` and must not depend on
  worker code. A task whose handler is missing in the worker (deploy skew) must fail or quarantine, never skip.
- S3: choose ONE migration owner and one process that runs `DagRepository.sync`. Spring Boot's Flyway auto-config would
  run core's migrations in any service that has a DataSource: disable auto-migration everywhere except the owner.
  Two code versions syncing during a rolling deploy would flip `dag.current_version_id` back and forth.
- S3: a DAG that is removed from code stays stored and current; decide whether it needs a deactivate flag.
- S4: extend `TaskContext` with attempt number and fencing token.
- S4: the lease-expiry edge (LEASED/RUNNING -> QUEUED) is not in §6.1; add it to `TaskTransitions` and decide whether a
  reclaim counts as an attempt (does it increment `attempt` and spend a retry?). Lease tables arrive by their own migration.
- S5: blocked-task ("can never run") handling. S2 only classifies them (`RunOutcome.blockedTasks`); S5 owns persisting
  or surfacing them and deciding what the run shows while it settles.
- S5: the transition table is only enforced inside the repository; nothing stops raw SQL from skipping it
  (no DB trigger, by decision). Revisit if a second writer ever appears.
- S5/S7: what cancelling a run does to its non-terminal task rows (S2 only moves the run row). Also: task transitions
  do not look at the run's state, and run transitions do not check that the tasks agree; the scheduler must enforce both.
- S3: `RunRepository` opens a transaction per call. If the scheduler needs "transition + enqueue" atomically, add
  a variant that takes a Connection rather than re-implementing the statements.
- S7: revisit design wording on DAG registration. DD-2/§4/§5 say the API registers DAGs, but pipelines are
  code-defined (handlers are lambdas); registration means structure synced to Postgres, not code upload.
- Handle-based dependency references (typo-proof `dependsOn`) instead of strings.
- When a module needs them: add jOOQ, JPA, Redis client, web, and security dependencies to the relevant module only.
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
- S2: migrations use Flyway (versioned plain SQL in `core/src/main/resources/db/migration`, applied by
  `Migrations.migrate(DataSource)`). Chosen over Liquibase (abstraction over Postgres-specific SQL, no gain) and a
  hand-rolled runner (checksums and locking to rewrite). Which process runs it is decided in S3.
- S2: JDBC only in `core` persistence. This narrows DD-5: JPA is for users/roles in the `api` module (S7); DAG
  definitions, runs, task rows and guarded transitions are plain JDBC. `core` stays Spring-free.
- S2: stored definitions are rows, not JSONB (`dag`, `dag_version`, `dag_version_task` with `ordinal` = declaration order,
  `dag_version_dependency`), so FKs and CHECKs enforce structure in the database. Versions are insert-only. Hash =
  SHA-256 hex of `canonicalForm()`; the canonical text is stored too and every load re-verifies it and the hash.
- S2: `dag` <-> `dag_version` is circular; resolved with a nullable `dag.current_version_id` added after both tables and
  set last (dag row, version, tasks, dependencies, then the pointer UPDATE, one transaction). A composite FK keeps a DAG
  from pointing at another DAG's version.
- S2: sync semantics. Per DAG name, one transaction, serialized by `pg_advisory_xact_lock`. Same hash as current: no-op.
  New hash: new version, repoint. Hash of an older version: repoint to it (code rollback). Runs in flight keep their
  `version_id`, so they never change. No auto-cancel. A stored DAG missing from code is left alone. A reorder-only edit
  has the same hash, so it is a no-op and the first stored declaration order stays (order only breaks ties).
- S2: one `task_run` row per (run, task) with a 1-based `attempt` counter; a retry moves the same row FAILED -> QUEUED and
  increments `attempt`. (§6.1 is titled "task-attempt" but models retry as an edge on one entity.) `task_run` carries
  `version_id` so composite FKs stop a task row naming a task outside its run's version.
- S2: task transitions are exactly the seven edges of §6.1. Retry guard: FAILED -> QUEUED needs `attempt <= maxRetries`,
  FAILED -> DEAD_LETTERED needs `attempt > maxRetries`. Violations throw `RetryGuardException` (an
  `IllegalTransitionException`).
- S2: run transitions are the six legal edges (§6.2 plus CREATED -> CANCELLED, which is not drawn in §6.2).
- S2: run outcome rule (`RunOutcome`). Blocked = PENDING with a DEAD_LETTERED ancestor (transitive). Settled = every task
  SUCCEEDED, DEAD_LETTERED or blocked. All SUCCEEDED -> SUCCEEDED; some SUCCEEDED task not upstream of any dead-lettered
  task -> PARTIALLY_FAILED; otherwise FAILED. Pure classification; nothing calls it until S3.
- S2: states are `text` + CHECK (not Postgres enums); every timestamp is `timestamptz` defaulting to `NOW()`.
  No DB trigger duplicates the transition table (S4 would have to change it).
- S2: `transition_log` is append-only by convention (the repository only inserts). Its timestamp column is
  `occurred_at` (`at` is awkward as a SQL identifier). RUN rows have NULL `task_name`/`attempt`; TASK rows carry both.
- S2: `core` gains `flyway-core` and `flyway-database-postgresql` (runtime) in main, and `HikariCP` in test. Versions
  come from the Boot BOM.
- S2 (packet B): `RunRepository` is the only writer of `dag_run.state` / `task_run.state`. Each transition is one
  statement: `WITH upd AS (UPDATE ... WHERE <key> AND state = :from [AND retry guard] RETURNING ...) INSERT INTO
  transition_log ... SELECT ... FROM upd`. A win is "the INSERT returned a row"; on no row the repository re-reads and
  throws `NotFoundException`, `StaleTransitionException` (carries the actual state) or `RetryGuardException`.
  Illegal edges throw `IllegalTransitionException` before any DB call. READ COMMITTED is enough: a loser blocks on the
  winner's row lock and re-evaluates its WHERE after the commit. The retry guard reads `max_retries` through the run's
  pinned version row in the same UPDATE.
- S2 (packet B): `createRun` is not a transition and is not logged; `transition_log` starts at the first state change.
  A TASK log row's `attempt` is the attempt after the move (a retry logs the incremented number).
- S2 (packet B): "state survives restart" is proven at the connection-pool level (new pool, same database), not by
  restarting the Postgres process. The S3 DoD (survive a mid-run restart of the processes) builds on it.