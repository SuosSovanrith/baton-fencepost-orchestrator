-- V1: core schema for stored DAG definitions, DAG runs, task rows and the transition log.
--
-- Conventions
--   * States are text + CHECK (not Postgres enums, which are painful to change in migrations).
--     The allowed values mirror dev.baton.core.dag.TaskState / RunState; MigrationTest fails on drift.
--   * Every timestamp is timestamptz and defaults to NOW() (Postgres time, never a client clock).
--   * Name checks mirror S1's "non-blank, no leading/trailing whitespace" for plain spaces only.
--     The Kotlin DagDefinition is the authority; this is a backstop.
--   * Definition versions are insert-only. Runs point at a version, so editing a DAG never changes
--     a run in flight.
--
-- Circular reference dag <-> dag_version
--   dag.current_version_id points at dag_version, and dag_version.dag_name points at dag.
--   Resolved with a NULLABLE pointer that is added after both tables exist and is set last:
--   sync inserts dag (pointer NULL) -> dag_version -> tasks -> dependencies -> UPDATE dag pointer,
--   all in one transaction. The composite FK (name, current_version_id) -> dag_version (dag_name, id)
--   makes a DAG unable to point at another DAG's version. A NULL pointer is skipped by the FK
--   (MATCH SIMPLE); it can only exist inside sync's transaction.

CREATE TABLE dag (
                     name               text        PRIMARY KEY,
                     current_version_id bigint,
                     created_at         timestamptz NOT NULL DEFAULT NOW(),
                     updated_at         timestamptz NOT NULL DEFAULT NOW(),
                     CONSTRAINT dag_name_trimmed CHECK (btrim(name) <> '' AND name = btrim(name))
);

CREATE TABLE dag_version (
                             id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                             dag_name       text        NOT NULL REFERENCES dag (name),
                             hash           text        NOT NULL,   -- SHA-256 hex of canonical_form
                             canonical_form text        NOT NULL,   -- DagDefinition.canonicalForm(), kept so a version can be rebuilt exactly
                             created_at     timestamptz NOT NULL DEFAULT NOW(),
                             CONSTRAINT dag_version_hash_format CHECK (hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT dag_version_dag_hash_key UNIQUE (dag_name, hash),
    CONSTRAINT dag_version_dag_id_key UNIQUE (dag_name, id)  -- target of dag_current_version_fk
);

ALTER TABLE dag
    ADD CONSTRAINT dag_current_version_fk
        FOREIGN KEY (name, current_version_id) REFERENCES dag_version (dag_name, id);

CREATE TABLE dag_version_task (
                                  version_id  bigint  NOT NULL REFERENCES dag_version (id),
                                  name        text    NOT NULL,
                                  ordinal     integer NOT NULL,          -- declaration order; breaks ties when resolving order
                                  max_retries integer NOT NULL DEFAULT 0,
                                  PRIMARY KEY (version_id, name),
                                  CONSTRAINT dag_version_task_ordinal_key UNIQUE (version_id, ordinal),
                                  CONSTRAINT dag_version_task_name_trimmed CHECK (btrim(name) <> '' AND name = btrim(name)),
                                  CONSTRAINT dag_version_task_ordinal_nonneg CHECK (ordinal >= 0),
                                  CONSTRAINT dag_version_task_max_retries_nonneg CHECK (max_retries >= 0)
);

CREATE TABLE dag_version_dependency (
                                        version_id bigint NOT NULL,
                                        task_name  text   NOT NULL,            -- the dependent task
                                        depends_on text   NOT NULL,            -- the task it waits for
                                        PRIMARY KEY (version_id, task_name, depends_on),
    -- Both ends must be tasks of the SAME version.
                                        CONSTRAINT dag_version_dependency_task_fk
                                            FOREIGN KEY (version_id, task_name) REFERENCES dag_version_task (version_id, name),
                                        CONSTRAINT dag_version_dependency_target_fk
                                            FOREIGN KEY (version_id, depends_on) REFERENCES dag_version_task (version_id, name),
                                        CONSTRAINT dag_version_dependency_not_self CHECK (task_name <> depends_on)
);

CREATE TABLE dag_run (
                         id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
                         version_id bigint      NOT NULL REFERENCES dag_version (id),
                         state      text        NOT NULL DEFAULT 'CREATED',
                         created_at timestamptz NOT NULL DEFAULT NOW(),
                         updated_at timestamptz NOT NULL DEFAULT NOW(),
                         CONSTRAINT dag_run_state_valid CHECK (
                             state IN ('CREATED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'PARTIALLY_FAILED', 'CANCELLED')
                             ),
                         CONSTRAINT dag_run_id_version_key UNIQUE (id, version_id)  -- target of task_run_run_fk
);

-- One row per (run, task). A retry moves the same row FAILED -> QUEUED and increments attempt.
-- version_id is carried here so the composite FKs force a task row to name a task of its own
-- run's version.
CREATE TABLE task_run (
                          run_id     uuid        NOT NULL,
                          version_id bigint      NOT NULL,
                          task_name  text        NOT NULL,
                          state      text        NOT NULL DEFAULT 'PENDING',
                          attempt    integer     NOT NULL DEFAULT 1,
                          created_at timestamptz NOT NULL DEFAULT NOW(),
                          updated_at timestamptz NOT NULL DEFAULT NOW(),
                          PRIMARY KEY (run_id, task_name),
                          CONSTRAINT task_run_run_fk  FOREIGN KEY (run_id, version_id) REFERENCES dag_run (id, version_id),
                          CONSTRAINT task_run_task_fk FOREIGN KEY (version_id, task_name) REFERENCES dag_version_task (version_id, name),
                          CONSTRAINT task_run_state_valid CHECK (
                              state IN ('PENDING', 'QUEUED', 'LEASED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'DEAD_LETTERED')
                              ),
                          CONSTRAINT task_run_attempt_positive CHECK (attempt >= 1)
);

-- Append-only record of accepted transitions (the repository only ever INSERTs).
-- entity RUN:  task_name and attempt are NULL.
-- entity TASK: task_name and attempt are set; attempt is the attempt number after the transition.
CREATE TABLE transition_log (
                                id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                                entity      text        NOT NULL,
                                run_id      uuid        NOT NULL REFERENCES dag_run (id),
                                task_name   text,
                                from_state  text        NOT NULL,
                                to_state    text        NOT NULL,
                                attempt     integer,
                                occurred_at timestamptz NOT NULL DEFAULT NOW(),
                                CONSTRAINT transition_log_entity_valid CHECK (entity IN ('RUN', 'TASK')),
                                CONSTRAINT transition_log_shape CHECK (
                                    (entity = 'RUN'  AND task_name IS NULL     AND attempt IS NULL) OR
                                    (entity = 'TASK' AND task_name IS NOT NULL AND attempt IS NOT NULL)
                                    ),
    -- MATCH SIMPLE: skipped for RUN rows (task_name NULL), enforced for TASK rows.
                                CONSTRAINT transition_log_task_fk FOREIGN KEY (run_id, task_name) REFERENCES task_run (run_id, task_name)
);

CREATE INDEX transition_log_run_idx ON transition_log (run_id, id);