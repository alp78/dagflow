-- 067: Add universe_code to pipeline run tracking
--   Runs are now scoped to (pipeline_code, universe_code, business_date).

ALTER TABLE observability.pipeline_runs
    ADD COLUMN IF NOT EXISTS universe_code text NOT NULL DEFAULT 'default';

ALTER TABLE observability.pipeline_step_runs
    ADD COLUMN IF NOT EXISTS universe_code text NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_universe
    ON observability.pipeline_runs (pipeline_code, universe_code, business_date DESC);
