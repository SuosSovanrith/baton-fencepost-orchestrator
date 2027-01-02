# Decisions not in the design doc

Decisions made while building that `docs/design.md` does not cover, oldest first. Newest go at the bottom.
Attach this file only to sessions that need the history (for example S4 builds on the S2 and S3 entries).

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
- S4: the lease is columns on `task_run` (`fencing_token`, `lease_owner`, `lease_expires_at`), not a lease table, so
  state and token are checked on one locked row. The claim increments the token in the granting statement. Start,
  renew and finish require the current token; renewal also needs an unexpired lease; a finish is accepted after the
  TTL if nobody reclaimed. `transitionTask` refuses all six lease edges (`LeaseRequiredException`).
- S4: reclaiming LEASED spends no attempt; reclaiming RUNNING spends one, and with none left the task goes
  RUNNING -> FAILED and dead-letters. So a `maxRetries = 0` task dies on the first worker crash, and a task that
  kills workers cannot loop for ever. Only tasks of RUNNING runs are reclaimed. A NULL expiry counts as expired.
- S4: Redis carries wake-ups only, through Jedis behind `TaskQueue` in `core` (stream `baton:tasks`, group
  `baton-workers`). Only the scheduler publishes: QUEUED tasks with `published_at` NULL (reset on every entry to
  QUEUED) or older than `baton.scheduler.republish-after`. Workers read one message, claim, XACK + XDEL, then run;
  idle pending entries are taken over with XAUTOCLAIM. Duplicates are harmless.
- S4: fencing protects task state only. A late handler can still write its own data; S6 must fence pipeline-data
  writes (natural-key upserts prevent duplicates, not stale values).
- S4: a failed renewal never aborts the handler or skips the finish; the fenced finish decides. A handler throwable
  fails the task except `VirtualMachineError`, which stays fatal. Supersedes the S3 stopgap, single-worker lock and
  Postgres polling handoff.
- S5: retry backoff is 5s after the first failed attempt, doubling to 60s, scheduler-wide
  (`baton.scheduler.retry-initial` / `retry-max`), not per task, so definition hashes do not change. No jitter. It is
  stored as `task_run.not_before`, set from NOW() in the FAILED -> QUEUED statement. The claim enforces it, so a
  duplicate or early message does nothing; publishing also skips the task until it is due.
- S5: a lease reclaim does not back off. The lease TTL has already delayed the task, and `maxRetries` bounds a task
  that keeps killing workers.
- S5: a failure cause lives on the log row (`transition_log.cause`), so each attempt keeps its own. It is written in
  the same statement as the transition: the handler's throwable or "no handler" on RUNNING -> FAILED, and "lease
  expired" on every reclaim. NULL otherwise. The repository cuts it to 2000 characters.
- S5: the chaos test kills a child JVM running a real `WorkerLoop`, not the packaged worker jar. Its duplicate-write
  proof covers an upsert in a test handler; pipeline writes are S6's to prove and fence.
- S5: `phase2-done` covers the definition-of-done sentence of §9 Phase 2 only. The two-source pipeline and dead-letter
  handling of malformed data, also listed under Phase 2, are S6.
