-- V3: retry backoff and failure causes (S5).
--
--   not_before  earliest time a QUEUED retry may be claimed or published, compared with NOW() only.
--               NULL means at once.
--   cause       why a task left its state (handler failure or lease expiry). NULL for ordinary moves.
--               The repository limits its length.
ALTER TABLE task_run
    ADD COLUMN not_before timestamptz;

ALTER TABLE transition_log
    ADD COLUMN cause text;
