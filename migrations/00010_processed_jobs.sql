-- processed_jobs: a dedup ledger for the durable work queue. The queue delivers
-- at-least-once, so the same check job can be processed more than once; the
-- evaluator claims a job id here before acting on its result, and a second
-- (duplicate) delivery finds the row already present and is skipped.
--
-- A plain table (NOT a hypertable) so job_id can be a real PRIMARY KEY — a
-- redelivered check has a different `time`, so a (monitor_id, time) key on the
-- checks hypertable would not catch it.

-- +goose Up
-- +goose StatementBegin
CREATE TABLE processed_jobs (
    job_id     TEXT PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- +goose StatementEnd

-- Lets an operator prune old rows (e.g. DELETE WHERE created_at < now()-'7 days')
-- so the ledger doesn't grow forever.
-- +goose StatementBegin
CREATE INDEX ON processed_jobs (created_at);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS processed_jobs;
-- +goose StatementEnd
