-- The export bundle registry takes the Parquet bundle the export writes today.
--
-- The registry was shaped for the bundle of three files that the first export
-- wrote: a baseline, a reviewed file and an audit file, each with its own
-- column. The export now writes one directory of Parquet files with a manifest,
-- and that bundle holds no baseline file: the values before a correction are
-- in its data_issues and superseded files. Nothing recorded an export any more,
-- and the table stayed empty.
--
-- bundle_dir is the directory of the bundle. baseline_file_path may be empty.
-- The paths of every file of the bundle are in metadata, under "artifacts".

alter table control.export_bundle_registry
    add column if not exists bundle_dir text;

alter table control.export_bundle_registry
    alter column baseline_file_path drop not null;
