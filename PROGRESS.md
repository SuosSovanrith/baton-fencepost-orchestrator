# PROGRESS.md

Single source of truth for build state. Spec: design doc (`docs/design.md`). Per-session context: `CONTEXT.md`.
One slice per session. Commit to `main` only when `./gradlew check` is green.

## Slice map

| Slice | Scope | Design ref | Test mode | Status |
|---|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | §4, §14 | n/a | Done (gate green) |
| S1 | DAG model, Kotlin DSL, dependency resolution, cycle detection (pure Kotlin in `core`, no DB) | §14, §6.1 | Tests-led | Done (gate green) |
| S2 | Postgres schema + persistence + task/DAG-run state transitions (illegal transitions rejected, state survives restart). Two packets: **A** pure rules + V1 migration + `DagRepository.sync`; **B** run lifecycle, guarded transitions, transition log, race + restart tests | §6.1, §6.2, DD-5 | Tests-led (Testcontainers) | Done (gate green) |
| S3 | Single scheduler + one worker + 3-task DAG end to end. **Phase 1 DoD:** runs end to end, transitions visible in Postgres, survives mid-run restart | §9 Phase 1 | Alongside | Done (gate green) |
| S4 | Redis Streams, multiple workers, leases + heartbeats + fencing tokens (jOOQ/JDBC): stale-token write rejected, expired lease reclaimed | §6.3, DD-5 | Red-green | Not started |
| S5 | Retries/backoff, dead-letter handling, worker-kill chaos test. **Phase 2 DoD:** kill a worker mid-task, another completes it, no duplicate writes | §9 Phase 2, §11 | Red-green (chaos test first) | Not started |
| S6 | Weather + OpenAQ ingestors, transform, store (TimescaleDB, natural-key UPSERTs), quarantine | §10, §14 | Alongside | Not started |
| S7 | API: JWT auth, three roles, `@PreAuthorize`, audit log, status + data-serving endpoints (DD-2) | DD-2, §9 Phase 3 | Alongside | Not started |
| S8 | README (with out-of-scope table), GitHub Actions CI, full-stack Compose, per-endpoint role checks | §8, §9 Phase 3 | n/a | Not started |

Milestone reviews (independent, Template 3) at the end of S3, S5, S8. Tag after each phase DoD is verified:
`phase1-done` (S3), `phase2-done` (S5), `phase3-done` (S8).

## Next
Phase 1 milestone: independent review (Template 3), resolve any MUST-FIX, then tag phase1-done. Then S4.
Then S4: Redis Streams, multiple workers, leases, heartbeats, fencing tokens.

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.
- Stretch: scheduler leader election + failover chaos test (DD-4, §6.4).
- Stretch: Prometheus + Grafana observability; Grafana dashboard.
- Stretch: Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.
- Before S6: verify OpenAQ's current API access/auth requirements.
- A DAG that is removed from code stays stored and current; decide whether it needs a deactivate flag.
- S4: extend `TaskContext` with attempt number and fencing token.
- S4: the lease-expiry edge (LEASED/RUNNING -> QUEUED) is not in §6.1; add it to `TaskTransitions` and decide whether a
  reclaim counts as an attempt (does it increment `attempt` and spend a retry?). Lease tables arrive by their own migration.
- S5: blocked-task ("can never run") handling. S2 only classifies them (`RunOutcome.blockedTasks`); S5 owns persisting
  or surfacing them and deciding what the run shows while it settles.
- S5: the transition table is only enforced inside the repository; nothing stops raw SQL from skipping it
  (no DB trigger, by decision). Revisit if a second writer ever appears.
- S5/S7: what cancelling a run does to its non-terminal task rows (S2 only moves the run row). Also: task transitions
  do not look at the run's state, and run transitions do not check that the tasks agree; the scheduler must enforce both.
- S7: revisit design wording on DAG registration. DD-2/§4/§5 say the API registers DAGs, but pipelines are
  code-defined (handlers are lambdas); registration means structure synced to Postgres, not code upload.
- Handle-based dependency references (typo-proof `dependsOn`) instead of strings.
- When a module needs them: add jOOQ, JPA, Redis client, web, and security dependencies to the relevant module only.
- CI image pull: consider pinning the TimescaleDB image tag once the stack is stable.

- S4: replace the polling handoff with `XADD` / `XREADGROUP`. Enqueue cannot be atomic with the state change, so
  re-publish QUEUED tasks whose message was lost; Postgres stays the source of truth.
- S4: remove `WorkerLock` and the orphan rule (`WorkerLoop.failOrphans`). Until then a worker that loses its lock
  session mid-task can be overtaken by a second one; fencing tokens are the real fix.
- S6: revisit the §14 DSL for production wiring; give `TaskContext` a run identity / logical time for the ingestors.
- Persist a task failure's cause (S3 only logs it).
- S4/S5: Error handling. Today an Error from a handler halts the worker. Treat non-VM Errors (NotImplementedError,
  AssertionError, LinkageError) as task failures, keep VirtualMachineError fatal, simulate crashes differently in tests.
- S8: POSTGRES_HOST instead of hardcoded 127.0.0.1; compose depends_on healthy / restart policy (scheduler pool fails
  fast if Postgres is down); README notes the local default credentials.
- After phase1-done: move "Decisions not in the design doc" from PROGRESS.md to docs/decisions.md.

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
- S3: handoff is Postgres only. `task_run.state = 'QUEUED'` is the queue; the guarded QUEUED -> LEASED is the claim.
  Claim order: a LEASED (never started) task first, then oldest run, then declaration order. RUNNING runs only.
- S3: new modules `definitions` (structure only; scheduler and worker depend on it) and `e2e` (tests only). Handlers
  live in `worker`, bound by `Pipeline(definition, handlers)`; any missing or extra DAG or task fails startup.
  The §14 `dag { execute { } }` DSL is therefore unused in production wiring for now; revisit in S6.
- S3: the scheduler alone runs `Migrations.migrate` and `DagRepository.syncAll`, at startup. The worker polls until
  the schema exists. No Boot Flyway/DataSource auto-configuration; each app builds its own Hikari pool.
- S3: `--baton.trigger=<dag>` creates one run at scheduler startup. A stand-in until the API can (S7).
- S3: toy tasks use `maxRetries = 1` (§9 says no retries yet) so an orphaned task can run again. They log and sleep.
- S3 STOPGAP, superseded by S4's lease-expiry edge: a task found RUNNING by the only worker is orphaned and moves
  RUNNING -> FAILED, then the normal retry rule applies. This does NOT decide S4's open question of whether a
  reclaim spends an attempt. A LEASED orphan never started, so it is simply run.
- S3: one worker, enforced by `pg_try_advisory_lock` on a dedicated connection, retrying for
  `baton.worker.lock-window` (30s) and re-checked before every claim.
- S3: execution is at-least-once. A task can run twice after a crash, or if its result could not be written
  (it is then treated as an orphan and spends a retry). S6's natural-key upserts make re-runs safe.
- S3: the worker catches `Exception` (task FAILED), never `Error`; an Error halts the process. Database errors are
  logged and polling continues. Shutdown stops claiming and waits up to `baton.worker.shutdown-timeout` (30s).
- S3: the scheduler caches definitions by `version_id` (versions are immutable).
