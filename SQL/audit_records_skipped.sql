ALTER TABLE audit.pipeline_runs
    ADD COLUMN IF NOT EXISTS records_skipped BIGINT NOT NULL DEFAULT 0;

ALTER TABLE audit.pipeline_runs DROP CONSTRAINT IF EXISTS pipeline_run_count_check;
ALTER TABLE audit.pipeline_runs ADD CONSTRAINT pipeline_run_count_check
    CHECK (
        records_extracted >= 0
        AND records_loaded >= 0
        AND records_rejected >= 0
        AND records_skipped >= 0
    );

ALTER TABLE audit.pipeline_runs DROP CONSTRAINT IF EXISTS records_count_check;
ALTER TABLE audit.pipeline_runs ADD CONSTRAINT records_count_check
    CHECK (records_extracted = records_loaded + records_rejected + records_skipped);