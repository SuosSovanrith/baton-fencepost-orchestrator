# Baton: Design Document

A minimal distributed task-orchestration engine in Kotlin/Spring Boot, running a real multi-source public-data pipeline.

**Status:** design complete, implementation in progress. This document is the spec for the project; see `PROGRESS.md` for current state.

---

## 1. Overview

Baton is a small, purpose-built workflow orchestrator (in the spirit of Airflow or Temporal, at a fraction of the scope) designed around one hard problem: **running tasks reliably when workers crash, stall, or come back late.** It schedules DAGs of tasks, distributes them to a pool of workers, recovers from worker failure via leases and fencing tokens, and prevents duplicate writes.

To prove the engine works under real conditions, it runs a genuine two-source data pipeline (weather and air quality across Cambodia) from ingestion through validation, transformation, and storage.

---

## 2. TL;DR

Build a minimal distributed task-orchestration engine, then run a real multi-source public-data pipeline on top of it. The orchestrator is the systems-design depth; the pipeline is the proof it works on messy real data. Built in Kotlin + Spring Boot. Deliberately scoped to "one well-designed hard problem solved properly"; Section 8 lists what is intentionally excluded and why.

---

## 3. Goals and Non-Goals

**The project must demonstrate:**
- Handling of distributed-systems failure modes (crash recovery, duplicate work, split-brain), not just happy-path CRUD.
- Real data-engineering fundamentals: ingestion, validation, transformation, storage, serving.
- Engineering practice: automated testing (including deliberate failure/chaos tests), CI, containerization, clear documentation.

**The project does NOT need to:**
- Compete with Airflow, Dagster, Temporal, or Prefect on feature completeness.
- Be a production-ready, multi-tenant, horizontally scaled commercial system.
- Cover every distributed-systems concept; depth on a few well-chosen problems beats shallow coverage of many.

---

## 4. System Architecture

**Three separately deployable processes sharing one Postgres instance and one Redis instance:**

- **API service:** control-plane front door. Handles authentication, DAG registration, status/metrics queries, and RBAC enforcement.
- **Scheduler service:** watches DAG and task state in Postgres, determines which tasks are ready (all dependencies satisfied), and pushes them onto the Redis Streams queue. **Core scope: a single scheduler instance.** Multiple replicas with leader election is a stretch goal (Section 12, DD-4).
- **Worker pool:** a horizontally scalable set of processes that claim ready tasks from the Redis Streams queue, execute them, and report results to Postgres.

**Data flow:** DAG definitions and task state live in Postgres → scheduler reads state and decides what is runnable → pushes task IDs to Redis Streams → workers claim tasks via consumer groups, execute, and write results to Postgres → the API reads Postgres for status queries.

**Naming precision:** this is a *distributed system of separately deployable processes*, not "microservices." All three processes share one Postgres store and one Redis instance, which is the right choice at this scale but would be an overclaim under the microservices label (database-per-service, service discovery, independent versioning). The accurate description: **API, scheduler, and worker pool communicating via Redis Streams and sharing durable Postgres state.**

---

## 5. Tech Stack

| Choice | Rationale |
|---|---|
| **Kotlin + Spring Boot** | Industry-standard JVM stack. Kotlin's type system enables a type-safe DAG-definition DSL (Section 14), and Spring provides mature security, persistence, and testing support. |
| **Postgres** (core state store) | Provides `SELECT ... FOR UPDATE SKIP LOCKED`-style concurrency primitives needed for leasing and claiming. |
| **jOOQ or plain JDBC** (leasing/claiming queries) | JPA makes fine-grained locking queries awkward; the concurrency-sensitive core deserves raw SQL control (DD-5). |
| **Spring Data JPA** (simple CRUD) | Appropriate for less concurrency-sensitive parts: DAG definitions, users/roles CRUD in the `api` module (S7); `core` persistence is plain JDBC (DD-5). |
| **Redis Streams** (queue/coordination) | The consumer-group model (`XREADGROUP` + `XCLAIM`) maps directly onto the claim/reclaim pattern needed for crash recovery, without the weight of a broker like Kafka. |
| **TimescaleDB** (pipeline data) | Postgres extension suited to time-series-shaped data; reuses Postgres tooling. |
| **Kotest + Testcontainers** | Kotlin-native testing; Testcontainers provides real Postgres/Redis in integration tests instead of mocks, which is necessary to test concurrency and timing behavior honestly. |
| **GitHub Actions** | CI: build and test on every push. |
| **Docker Compose** | Local development and the full-stack runtime. |
| *Stretch:* **Prometheus + Grafana** | Observability (success/failure rates, retries, latency, throughput). See Section 12. |
| *Stretch:* **Terraform** | Provisioning a single VM plus remote state. See Section 12, DD-3. |

---

## 6. State Machines (three layers)

**6.1 Task-attempt state machine (core):**
```
PENDING → QUEUED → LEASED → RUNNING → SUCCEEDED
                                    ↘ FAILED → (retries remaining?) → QUEUED (retry)
                                             → (no retries remaining) → DEAD_LETTERED

Lease expiry:  LEASED  → QUEUED   (spends no attempt: the handler never started)
               RUNNING → QUEUED   (spends one attempt; with none left it is RUNNING → FAILED instead)
```
Transitions are automatic, driven by scheduler decisions, worker results, timers, and lease expiry.

**6.2 DAG-run state machine (aggregates task states):**
```
CREATED → RUNNING → SUCCEEDED
                  → FAILED (a task exhausted its retries)
                  → PARTIALLY_FAILED (some branches succeeded, others didn't)
                  → CANCELLED (an OPERATOR-role user manually cancels)
```

**6.3 Lease state (task claiming), including the "zombie worker" problem:**
```
ACTIVE → (heartbeat renewed on schedule) → ACTIVE
       → (heartbeat missed past timeout) → EXPIRED → RECLAIMED (task re-queued; any live worker may claim it)
```
**The subtle bug:** a worker's heartbeat can stop *without the worker being dead* (it may be slow or network-partitioned). If its lease expires and another worker reclaims the task, but the original "zombie" later finishes and writes its result, two workers could write the same task's outcome.

**The fix: fencing tokens.** Every lease grant carries a monotonically increasing number. Every write to shared state includes the token it was issued under, and the storage layer requires the **current** token: the last one granted for that task. "Reject anything lower than the highest token already accepted" is not enough, because a zombie can write before the new holder has written anything; at that moment its old token is still the highest one accepted. A write with the current token is accepted even after the TTL if nobody has reclaimed the task, whereas renewal needs an unexpired lease. In S4 this protects **task state** only; writes of pipeline data are not fenced until S6.

**6.4 Scheduler leadership lease (stretch, Section 12).** If built, the same primitive is reused at a different level:
```
holder claims lease → (heartbeat renewed) → holder retains leadership
                    → (heartbeat missed past timeout) → lease expires → another replica claims it
```

---

## 7. Core Design Decisions

Each entry: **Decision → Context → Rationale → Alternatives considered → Trade-offs accepted.**

### DD-1: Build a custom orchestrator instead of using Airflow/Temporal/Dagster

- **Context:** an existing orchestrator could simply run the pipeline.
- **Decision:** build a minimal orchestration engine from scratch, then run the pipeline on it.
- **Rationale:** using an existing tool demonstrates calling an API; building the underlying mechanism demonstrates understanding of the failure-recovery and concurrency-control problems orchestrators exist to solve. Running a real pipeline on top proves the engine holds up on messy, real data.
- **Alternatives considered:** use Airflow directly (rejected: no systems-design depth); build the engine with toy tasks and no real pipeline (rejected: doesn't prove it works under real conditions).
- **Trade-offs accepted:** more build time than either alternative; explicitly not competing with mature tools on feature breadth (Section 8).

### DD-2: RBAC as a self-issued light version

- **Context:** an API key alone is too thin to demonstrate access control; a full identity-provider service (Keycloak-equivalent) would bloat scope.
- **Decision:** self-issued JWT auth. A login endpoint validates credentials and issues a JWT carrying role claims. Three domain-specific roles: `ADMIN` (register/modify DAGs, manage users), `OPERATOR` (trigger/retry/cancel runs), `VIEWER` (read-only status/metrics). Enforced via Spring Security `@PreAuthorize` backed by a JWT validation filter. Privileged actions (trigger/cancel a run, modify a DAG) are audit-logged.
- **Rationale:** domain-specific roles read as purpose-built, and implementing both token issuing and validation exposes the mechanics an identity provider normally abstracts away.
- **Alternatives considered:** bare API key (too thin); separate identity-provider service with OAuth2 flows (redundant scope).
- **Trade-offs accepted:** no separate IdP, no third-party OAuth2 login, no refresh-token rotation, no multi-tenant org hierarchy. State this explicitly in the README as a deliberate boundary.

### DD-3: Infrastructure-as-code scope, one VM (stretch)

- **Context:** "full" IaC for a system like this would mean multi-environment workspaces, VPC networking, managed Kubernetes and database, load balancers, autoscaling, and a secrets manager: a platform-engineering project of its own.
- **Decision (if built):** Terraform provisions exactly one small VM, a firewall/security group opening only necessary ports (SSH, API), and a remote state backend. Docker Compose runs the stack on that VM; Terraform's job ends at "the box exists with the right access." Check current free-tier terms of the chosen provider right before provisioning, or use a cheap, predictable paid VM instead.
- **Rationale:** "Terraform for the VM, Compose for what's on it" is a legitimate, common architecture for small-scale systems.
- **Alternatives considered:** Kubernetes-based multi-service deployment (rejected: scope bloat, doesn't serve the project's thesis).
- **Trade-offs accepted:** no managed Kubernetes, no managed database, no autoscaling, no secrets manager.

### DD-4: Scheduler leader election via the existing lease primitive (stretch)

- **Context:** a single scheduler is a single point of failure.
- **Decision (if built):** treat leadership as another leasable resource, using the same lease/heartbeat/fencing-token mechanism as task claiming, with one lease row (e.g., a `scheduler_leader` table: holder ID, fencing token, `expires_at`). Each replica attempts a compare-and-swap-style claim: `UPDATE scheduler_leader SET holder_id = :self, expires_at = NOW() + interval WHERE expires_at < NOW() OR holder_id = :self`. The leader renews on a heartbeat; a missed renewal lets another replica claim leadership.
- **Rationale:** not a new primitive, the same mental model as task leasing applied one level up.
- **Alternatives considered:** a dedicated coordination service (ZooKeeper/etcd/Consul), rejected as an unnecessary new dependency when Postgres suffices at this scale.
- **Non-trivial subtleties:**
  - **Clock skew:** all expiry comparisons use Postgres's `NOW()`, never an instance's local clock, to avoid split-brain.
  - **Heartbeat tuning:** too short causes leadership flapping under normal jitter; too long slows failover.
  - **Graceful shutdown:** an intentionally stopped leader releases its lease immediately via a shutdown hook.
  - **Testing:** requires multiple scheduler replicas in Compose and a chaos test that kills the leader and asserts takeover within a bounded time, reusing the worker crash-recovery test methodology.
- **Trade-offs accepted:** the core scope ships with a single plain scheduler; adding election later carries a small retrofit cost, accepted because it isn't required for the core goals.

### DD-5: Persistence split: plain JDBC in `core`, JPA only for users/roles in `api`

- **Context:** the leasing/claiming logic needs fine-grained control (`SELECT ... FOR UPDATE SKIP LOCKED`-style queries) that JPA makes awkward and unpredictable. S2 showed the same holds for the rest of `core`'s persistence: DAG definition sync, run creation, and guarded state transitions (`UPDATE ... WHERE state = :expected`, checking the row count, with the transition log written in the same statement) are all precise SQL.
- **Decision:** the `core` module uses plain JDBC (jOOQ remains an option for the lease/claim paths in S4) for everything it persists: DAG definitions, runs, task rows, state transitions, and leasing/claiming. Spring Data JPA is used only for CRUD-shaped data in the `api` module: users and roles (S7). `core` has no Spring dependency.
- **Rationale:** the right tool for each part of one codebase, split deliberately by where precise SQL control matters for correctness under concurrency. Amended in S2: the original wording put DAG definitions on JPA; they are written by a transactional hash-checked sync and read back with verification, which JPA would not simplify, and it would pull Spring Data into a library module.

---

## 8. Explicitly Out of Scope

State this directly in the README as a deliberate boundary.

| Excluded | Why |
|---|---|
| Full Airflow/Temporal/Dagster feature parity (backfills, dynamic task mapping, SLA alerting, complex trigger rules) | The goal is solving leasing/retry/idempotency well, not feature breadth. |
| Custom frontend/React dashboard | The focus is backend and infrastructure; a Grafana dashboard (stretch) covers visualization. |
| Separate identity-provider service, third-party OAuth2 login, refresh-token rotation, multi-tenant orgs | That is what Keycloak-class infrastructure is; reimplementing it isn't additive. |
| Full multi-service cloud topology (Kubernetes, managed DB, load balancers, autoscaling, secrets manager) | A platform-engineering project of its own; doesn't serve the project's thesis. |

---

## 9. Phased Build Plan

**Phase 1: Core (must fully work first):**
- Single-node scheduler (plain, no leadership machinery).
- One worker process.
- One simple 3-task DAG: ingest → transform → store.
- No retries yet, no UI.
- **Definition of done:** the 3-task DAG runs end-to-end, state transitions are visible in Postgres, and it survives being restarted mid-run (state isn't lost).

**Phase 2: Distribution and resilience:**
- Multiple workers claiming tasks via Redis Streams consumer groups.
- Leases, heartbeats, and retries with fencing tokens (Section 6.3), implemented and tested.
- Expansion to the full two-source pipeline (Section 10).
- Dead-letter handling for malformed or failed data.
- **Definition of done:** killing a worker mid-task results in another worker reclaiming and completing it, with no duplicate writes (verified by a chaos test).

**Phase 3: API, auth, and delivery:**
- JWT authentication, three roles, audit logging, status and data-serving endpoints (DD-2).
- README (including the out-of-scope table), minimal GitHub Actions CI, full-stack Docker Compose.
- **Definition of done:** a fresh clone reaches a running stack in a few commands; CI is green; role-based access verified per endpoint.

Stretch goals beyond Phase 3 are listed in Section 12.

---

## 10. Data Pipeline Design

- **Two real public data sources: Weather (across Cambodian provinces) and Air Quality (OpenAQ).** Diversity of *failure modes* matters more than source count. Weather is rate-limited but well-behaved; OpenAQ is messier (sparse Cambodian station coverage, inconsistent pollutant schemas between stations), giving two distinct real failure modes. **Verify OpenAQ's current API access/auth requirements at build time.**
- Validation and transformation tasks clean and aggregate raw data.
- Storage in TimescaleDB.
- A simple serving API exposes the processed data.
- Dead-letter handling: malformed or invalid data lands in a quarantine state for inspection instead of retrying forever or crashing the pipeline.

---

## 11. Testing Strategy

- **Unit tests (Kotest):** pure logic such as DAG dependency resolution, retry/backoff math, fencing-token comparison.
- **Integration tests (Kotest + Testcontainers):** real Postgres and Redis, not mocks, because correctness depends on real database locking and Redis consumer-group behavior.
- **At least one deliberate chaos test per resilience mechanism:**
  - Kill a worker mid-task → assert another worker reclaims and completes it with no duplicate writes.
  - (Stretch) Kill the current scheduler leader → assert another replica takes over within a bounded time.

---

## 12. Scope Tiers and Stretch Goals

**Core scope (Phases 1–3):** DAG resolution, task leasing with fencing-token crash recovery, the two-source pipeline, JWT RBAC and audit log, basic CI, full-stack Compose.

**Stretch goals (only after the core ships and is solid):**
- Multiple scheduler replicas with leader election and a failover chaos test (DD-4, Section 6.4).
- Prometheus + Grafana observability.
- Terraform single-VM provisioning with remote state (DD-3).
- A Grafana-based dashboard.

The core is the complete project; stretch goals are extensions, not prerequisites.

---

## 13. Glossary

- **DAG (Directed Acyclic Graph):** a set of tasks with dependencies between them (B can't run until A finishes) and no circular dependencies.
- **Lease:** a time-bounded claim on a resource (a task, or scheduler leadership): "I own this for the next N seconds unless I renew."
- **Heartbeat:** a periodic signal a lease-holder sends to prove it's alive and renew its claim.
- **Fencing token:** a monotonically increasing number issued with each lease grant, used to reject stale writes from a superseded lease-holder.
- **Split-brain:** two nodes both believing they are the sole owner of a resource at once, the failure that fencing tokens and `NOW()`-based comparisons are designed to prevent.
- **Consumer group (Redis Streams):** lets multiple workers divide up and claim messages from a shared stream without duplicating work, with support for reclaiming messages from failed consumers (`XCLAIM`).
- **Dead-letter (queue/state):** a holding area for items that failed processing and shouldn't be retried indefinitely.
- **IaC (Infrastructure as Code):** defining infrastructure in code (e.g., Terraform) so it's versioned and reproducible.

---

## 14. Resolved Design Decisions

- **DAG definition syntax: Kotlin DSL** (type-safe builder), not YAML. Pipelines are authored by the developer, so YAML's main advantage (non-programmer editing) doesn't apply, while the DSL gives a type-safe builder and avoids building a separate parser/validation layer. Dependency names are strings, so structure (unknown dependencies, duplicate names, cycles) is validated when the pipeline is built at startup, not at compile time:
```kotlin
val pipeline = dag("data-pipeline") {
    task("ingest-weather") { maxRetries = 3; execute { WeatherIngestor.run() } }
    task("ingest-air-quality") { maxRetries = 3; execute { AirQualityIngestor.run() } }
    task("transform") { dependsOn("ingest-weather", "ingest-air-quality"); execute { Transformer.run() } }
    task("store") { dependsOn("transform"); execute { Storer.run() } }
}
```
- **Fencing tokens vs. idempotency: two separate mechanisms for two separate problems.** Fencing tokens (Section 6.3) reject *stale* writes from a superseded lease-holder. Idempotency comes from making every task's actual write an **UPSERT on a natural key**: ingest tasks key on `(source, timestamp)`, transform tasks are pure functions (safe to re-run), store tasks key on `(source, metric, timestamp)`. Together: fencing tokens prevent stale writes; natural-key upserts prevent duplicate writes from legitimate retries.
- **Data sources: Weather + Air Quality (OpenAQ)**, per Section 10.
- **Repo structure:** single Gradle multi-module repo with `api`, `scheduler`, `worker`, and a shared `core` module (entities, DB access, leasing logic). One repo, one build, three runnable services.
