-- Make capture_sources events survive workbench reset but not source file deletion.
--
-- Wipe hierarchy:
--   Reset Workbench   → wipes all tracking EXCEPT capture_sources, reset_workbench, delete_source_files
--   Delete Source Files → wipes ALL remaining tracking EXCEPT reset_workbench, delete_source_files

UPDATE control.action_registry
SET is_wipe_protected = true
WHERE action_name = 'capture_sources';
