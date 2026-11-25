-- Phase 2: remembers how far each staging table has been exported to BigQuery,
-- so every run only sends rows staged since the last export.

CREATE TABLE IF NOT EXISTS audit.export_watermarks (
    table_name      TEXT PRIMARY KEY,                      -- 'klines', 'funding_rates', 'exchange_info'
    last_staged_at  TIMESTAMPTZ NOT NULL,                  -- rows with staged_at <= this are in BigQuery
    last_run_id     UUID REFERENCES audit.pipeline_runs(run_id),
    rows_exported   BIGINT NOT NULL DEFAULT 0,             -- running total, for sanity checks
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The export filters on staged_at. Without these, every run scans the whole table.
CREATE INDEX IF NOT EXISTS klines_staged_at_idx        ON staging.klines (staged_at);
CREATE INDEX IF NOT EXISTS funding_rates_staged_at_idx ON staging.funding_rates (staged_at);
CREATE INDEX IF NOT EXISTS exchange_info_staged_at_idx ON staging.exchange_info (staged_at);
