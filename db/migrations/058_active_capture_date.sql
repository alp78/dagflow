ALTER TABLE control.pipeline_state
  ADD COLUMN IF NOT EXISTS active_capture_date date;
