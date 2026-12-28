-- The two registries the application writes, in the shape it writes them.
--
-- 061_bootstrap_control.sql created control.source_file_registry and
-- control.export_bundle_registry with columns of its own: file_name and
-- file_path, bundle_path and row_counts. The application writes storage_path,
-- object_key, reviewed_file_path and the rest, as the legacy migrations 016 and
-- 023 defined them. On a control database built from 061, every capture failed
-- on "column storage_backend does not exist" and no export could be recorded.
--
-- A control database split off the legacy one already holds both tables in the
-- right shape and is left as it is. A table in the bootstrap shape cannot hold a
-- row the application wrote, so it is replaced, and only when it is empty.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'control' AND table_name = 'source_file_registry'
          AND column_name = 'storage_backend'
    ) THEN
        IF EXISTS (SELECT 1 FROM control.source_file_registry) THEN
            RAISE EXCEPTION 'control.source_file_registry is in the bootstrap shape and holds rows. Move them by hand, then apply this migration again.';
        END IF;
        DROP TABLE control.source_file_registry;
        CREATE TABLE control.source_file_registry (
            source_file_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            pipeline_code text NOT NULL REFERENCES control.pipeline_registry (pipeline_code),
            dataset_code text NOT NULL REFERENCES control.dataset_registry (dataset_code),
            source_name text NOT NULL,
            business_date date NOT NULL,
            storage_backend text NOT NULL DEFAULT 'filesystem'
                CHECK (storage_backend IN ('filesystem')),
            storage_path text NOT NULL,
            object_key text NOT NULL,
            source_url text NOT NULL,
            source_format text NOT NULL,
            capture_mode text NOT NULL,
            content_checksum text NOT NULL,
            row_count integer NOT NULL DEFAULT 0,
            file_size_bytes bigint,
            metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
            captured_at timestamptz NOT NULL DEFAULT timezone('utc', now()),
            UNIQUE (pipeline_code, source_name, business_date)
        );
        CREATE INDEX idx_source_file_registry_lookup
            ON control.source_file_registry (pipeline_code, source_name, business_date DESC);
        CREATE INDEX idx_source_file_registry_dataset
            ON control.source_file_registry (dataset_code, business_date DESC);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'control' AND table_name = 'export_bundle_registry'
          AND column_name = 'reviewed_file_path'
    ) THEN
        IF EXISTS (SELECT 1 FROM control.export_bundle_registry) THEN
            RAISE EXCEPTION 'control.export_bundle_registry is in the bootstrap shape and holds rows. Move them by hand, then apply this migration again.';
        END IF;
        DROP TABLE control.export_bundle_registry;
        CREATE TABLE control.export_bundle_registry (
            export_bundle_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            pipeline_code text NOT NULL,
            dataset_code text NOT NULL,
            run_id uuid NOT NULL UNIQUE,
            business_date date NOT NULL,
            baseline_file_path text NOT NULL,
            reviewed_file_path text NOT NULL,
            audit_file_path text NOT NULL,
            manifest_file_path text NOT NULL,
            metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
            exported_at timestamptz NOT NULL DEFAULT timezone('utc', now()),
            updated_at timestamptz NOT NULL DEFAULT timezone('utc', now())
        );
        CREATE INDEX idx_export_bundle_registry_pipeline_date
            ON control.export_bundle_registry (pipeline_code, business_date DESC);
        CREATE TRIGGER trg_export_bundle_registry_touch_updated_at
            BEFORE UPDATE ON control.export_bundle_registry
            FOR EACH ROW EXECUTE FUNCTION control.touch_updated_at();
    END IF;
END $$;
