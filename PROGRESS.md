# PROGRESS.md

Single source of truth for build state. Spec: design doc (`docs/design.md`). Per-session context: `CONTEXT.md`.
One slice per session. Commit to `main` only when `./gradlew check` is green.

## Slice map

| Slice | Scope | Design ref | Test mode | Status |
|---|---|---|---|---|
| S0 | Bootstrap: Gradle multi-module build, Compose (TimescaleDB + Redis), CONTEXT.md, PROGRESS.md, green `./gradlew check` | §4, §14 | n/a | Done (gate green) |
| S1 | DAG model, Kotlin DSL, dependency resolution, cycle detection (pure Kotlin in `core`, no DB) | §14, §6.1 | Tests-led | Done (gate green) |
| S2 | Postgres schema + persistence + task/DAG-run state transitions (illegal transitions rejected, state survives restart). Two packets: **A** pure rules + V1 migration + `DagRepository.sync`; **B** run lifecycle, guarded transitions, transition log, race + restart tests | §6.1, §6.2, DD-5 | Tests-led (Testcontainers) | Done (gate green) |
| S3 | Single scheduler + one worker + 3-task DAG end to end. **Phase 1 DoD:** runs end to end, transitions visible in Postgres, survives mid-run restart | §9 Phase 1 | Alongside | Done (gate green; `phase1-done` tagged) |
| S4 | Redis Streams, multiple workers, leases + heartbeats + fencing tokens (jOOQ/JDBC): stale-token write rejected, expired lease reclaimed | §6.3, DD-5 | Red-green | Not started |
| S5 | Retries/backoff, dead-letter handling, worker-kill chaos test. **Phase 2 DoD:** kill a worker mid-task, another completes it, no duplicate writes | §9 Phase 2, §11 | Red-green (chaos test first) | Not started |
| S6 | Weather + OpenAQ ingestors, transform, store (TimescaleDB, natural-key UPSERTs), quarantine | §10, §14 | Alongside | Not started |
| S7 | API: JWT auth, three roles, `@PreAuthorize`, audit log, status + data-serving endpoints (DD-2) | DD-2, §9 Phase 3 | Alongside | Not started |
| S8 | README (with out-of-scope table), GitHub Actions CI, full-stack Compose, per-endpoint role checks | §8, §9 Phase 3 | n/a | Not started |

Milestone reviews (independent, Template 3) at the end of S3, S5, S8. Tag after each phase DoD is verified:
`phase1-done` (S3), `phase2-done` (S5), `phase3-done` (S8).

**Phase 1 is complete.** Independent review (Template 3) found no MUST-FIX items. Tag `phase1-done` is at `1f309ab`
(the S3 commit). Decisions made so far are in `docs/decisions.md`.

## Next
S4: Redis Streams, multiple workers, leases, heartbeats, fencing tokens. Red-green: packet A is tests only, then packet B.
Plan first. Attach `docs/decisions.md` to the session (it builds on the S2 and S3 entries).

## Later
Parked ideas and reminders. Do not work on these until pulled into a slice.

Stretch (only after the core ships):
- Scheduler leader election + failover chaos test (DD-4, §6.4).
- Prometheus + Grafana observability; Grafana dashboard.
- Terraform single VM + remote state (DD-3); check provider free-tier terms right before provisioning.

S4:
- Replace the polling handoff with `XADD` / `XREADGROUP`. Enqueue cannot be atomic with the state change, so re-publish
  QUEUED tasks whose message was lost; Postgres stays the source of truth.
- Remove `WorkerLock` and the orphan rule (`WorkerLoop.failOrphans`); lease expiry replaces them, and fencing tokens are
  the real defence against an overtaken worker. The expiry reaper must handle each task on its own, so one failing or
  stale task never blocks the rest (S3 review: `failOrphans` aborts the whole pass on one failure). The untested
  `ensureHeld` case where another process took the lock (S3 review) goes away with the lock.
- Add the lease-expiry edge (LEASED/RUNNING -> QUEUED) to `TaskTransitions` (update the "exactly seven edges" test) and
  decide whether a reclaim spends an attempt. Lease tables arrive by their own migration.
- Extend `TaskContext` with attempt number and fencing token. Keep the claim query limited to RUNNING runs.
- Rewrite `WorkerLoopTest` to share one container per spec (S3 review: a second container breaks the convention).
- Error handling (S4/S5): today an `Error` from a handler halts the worker. Treat non-VM Errors (`NotImplementedError`,
  `AssertionError`, `LinkageError`) as task failures, keep `VirtualMachineError` fatal, simulate crashes differently.

S5:
- Blocked-task ("can never run") handling. S2 only classifies them (`RunOutcome.blockedTasks`); S5 owns persisting or
  surfacing them and what the run shows while it settles.
- Tick tests (S3 review): show that a stale or failing run leaves other runs advancing, and produce `PARTIALLY_FAILED`
  through a two-branch DAG with one dead-lettered branch (the toy DAG is linear).
- Persist a task failure's cause (S3 only logs it).
- The transition table is only enforced inside the repository; nothing stops raw SQL from skipping it (no DB trigger,
  by decision). Revisit if a second writer ever appears.

S5/S7:
- What cancelling a run does to its non-terminal task rows (S2 only moves the run row). Task transitions do not look at
  the run's state, and run transitions do not check that the tasks agree; the scheduler must enforce both.

S6:
- Verify OpenAQ's current API access/auth requirements before starting.
- Revisit the §14 DSL for production wiring; give `TaskContext` a run identity / logical time for the ingestors.

S7:
- Revisit design wording on DAG registration. DD-2/§4/§5 say the API registers DAGs, but pipelines are code-defined
  (handlers are lambdas); registration means structure synced to Postgres, not code upload.
- A DAG removed from code stays stored and current; decide whether it needs a deactivate flag.

S8:
- `POSTGRES_HOST` instead of the hardcoded `127.0.0.1`; compose `depends_on` healthy / restart policy (the scheduler's
  pool fails fast if Postgres is down); README notes the local default credentials.
- Optional: script the packaged-jar kill-and-restart check, which is manual today (S3 review: the e2e tests restart
  inside one JVM and never kill a process or run the jars).
- Consider pinning the TimescaleDB image tag once the stack is stable.

Anytime:
- Handle-based dependency references (typo-proof `dependsOn`) instead of strings.
- When a module needs them: add jOOQ, JPA, Redis client, web, and security dependencies to that module only.

## Decisions
Not repeated here. See `docs/decisions.md`; append new ones at the bottom.
