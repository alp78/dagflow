-- Dagflow Data Warehouse: SQL Server schema
--
-- Layout:
--   audit.*                    — centralized append-only audit/pipeline tables (all workflows)
--   {pipeline_code}.*          — per-workflow domain tables with SCD2 versioning
--
-- Domain tables hold BOTH ingestion baseline and reviewed data in one table.
-- SCD2 tracks the full lifecycle: ingestion → review → re-review.

-- ═══════════════════════════════════════════════════════════════════════════════
-- AUDIT SCHEMA — centralized, append-only, all workflows
-- ═══════════════════════════════════════════════════════════════════════════════

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'audit')
    EXEC('CREATE SCHEMA audit');
GO

CREATE TABLE audit.pipeline_runs (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    run_id              uniqueidentifier NOT NULL,
    pipeline_code       nvarchar(100) NOT NULL,
    universe_code       nvarchar(100) NOT NULL DEFAULT 'default',
    business_date       date NOT NULL,
    status              nvarchar(50) NOT NULL,
    started_at          datetime2(3),
    ended_at            datetime2(3),
    metadata            nvarchar(max),
    recorded_at         datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_runs_lookup (pipeline_code, business_date, run_id)
);
GO

CREATE TABLE audit.pipeline_steps (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    run_id              uniqueidentifier NOT NULL,
    pipeline_code       nvarchar(100) NOT NULL,
    step_key            nvarchar(200) NOT NULL,
    step_label          nvarchar(200),
    status              nvarchar(50) NOT NULL,
    started_at          datetime2(3),
    ended_at            datetime2(3),
    metadata            nvarchar(max),
    recorded_at         datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_steps_run (run_id, step_key)
);
GO

CREATE TABLE audit.change_log (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    pipeline_code       nvarchar(100) NOT NULL,
    universe_code       nvarchar(100) NOT NULL DEFAULT 'default',
    run_id              uniqueidentifier NOT NULL,
    business_date       date NOT NULL,
    review_table        nvarchar(200),
    review_row_id       bigint,
    column_name         nvarchar(200),
    old_value           nvarchar(max),
    new_value           nvarchar(max),
    changed_by          nvarchar(200) NOT NULL,
    changed_at          datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_changelog_run (pipeline_code, run_id)
);
GO

CREATE TABLE audit.approval_requests (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    approval_id         bigint NOT NULL,
    pipeline_code       nvarchar(100) NOT NULL,
    universe_code       nvarchar(100) NOT NULL DEFAULT 'default',
    run_id              uniqueidentifier NOT NULL,
    business_date       date NOT NULL,
    approval_type       nvarchar(50) NOT NULL,
    review_row_id       bigint,
    column_name         nvarchar(200),
    operation           nvarchar(100),
    old_value           nvarchar(max),
    new_value           nvarchar(max),
    requested_by        nvarchar(200) NOT NULL,
    approval_status     nvarchar(50) NOT NULL,
    levels_required     int,
    levels_completed    int,
    recorded_at         datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_approvals_run (pipeline_code, run_id)
);
GO

CREATE TABLE audit.approval_decisions (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    approval_id         bigint NOT NULL,
    pipeline_code       nvarchar(100) NOT NULL,
    level_number        int NOT NULL,
    decided_by          nvarchar(200) NOT NULL,
    decision            nvarchar(50) NOT NULL,
    reason              nvarchar(max),
    decided_at          datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_decisions_approval (approval_id)
);
GO

CREATE TABLE audit.data_quality_issues (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    pipeline_code       nvarchar(100) NOT NULL,
    run_id              uniqueidentifier NOT NULL,
    business_date       date NOT NULL,
    review_table        nvarchar(200),
    review_row_id       bigint,
    column_name         nvarchar(200),
    issue_type          nvarchar(100),
    severity            nvarchar(50),
    status              nvarchar(50),
    detected_at         datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),

    INDEX ix_issues_run (pipeline_code, run_id)
);
GO

CREATE TABLE audit.export_bundles (
    id                  bigint IDENTITY(1,1) PRIMARY KEY,
    pipeline_code       nvarchar(100) NOT NULL,
    universe_code       nvarchar(100) NOT NULL DEFAULT 'default',
    run_id              uniqueidentifier NOT NULL,
    business_date       date NOT NULL,
    bundle_path         nvarchar(500),
    row_counts          nvarchar(max),
    exported_at         datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    exported_by         nvarchar(200) NOT NULL DEFAULT 'dagster',

    INDEX ix_bundles_run (pipeline_code, run_id)
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- SECURITY_SHAREHOLDER SCHEMA — domain tables with SCD2
-- ═══════════════════════════════════════════════════════════════════════════════
-- Ingestion baseline and reviewed data coexist in the same table.
-- version_source: 'ingestion' = from source capture, 'review' = post-review edits

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'security_shareholder')
    EXEC('CREATE SCHEMA security_shareholder');
GO

CREATE TABLE security_shareholder.securities (
    security_sk             bigint IDENTITY(1,1) PRIMARY KEY,
    security_id             bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    universe_code           nvarchar(100) NOT NULL DEFAULT 'default',
    business_date           date NOT NULL,
    version_source          nvarchar(20) NOT NULL DEFAULT 'ingestion',
    cik                     nvarchar(20) NOT NULL,
    ticker                  nvarchar(20),
    issuer_name             nvarchar(500),
    exchange                nvarchar(50),
    shares_outstanding_raw  decimal(20,4),
    free_float_pct_raw      decimal(10,6),
    investability_factor_raw decimal(10,6),
    free_float_shares       decimal(20,4),
    investable_shares       decimal(20,4),
    review_materiality_score decimal(10,4),
    approval_state          nvarchar(50),
    manual_edit_count       int DEFAULT 0,
    edited_cells            nvarchar(max),
    source_record_id        nvarchar(200),
    row_hash                nvarchar(64),
    run_id                  uniqueidentifier NOT NULL,
    review_row_id           bigint NULL,
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_sec_bk (cik, business_date, universe_code, valid_from),
    INDEX ix_sec_current (pipeline_code, universe_code, business_date) WHERE is_current = 1,
    INDEX ix_sec_review_row (run_id, review_row_id) WHERE review_row_id IS NOT NULL
);
GO

CREATE TABLE security_shareholder.holdings (
    holding_sk              bigint IDENTITY(1,1) PRIMARY KEY,
    holding_id              bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    universe_code           nvarchar(100) NOT NULL DEFAULT 'default',
    business_date           date NOT NULL,
    version_source          nvarchar(20) NOT NULL DEFAULT 'ingestion',
    accession_number        nvarchar(200),
    filer_cik               nvarchar(200),
    filer_name              nvarchar(500),
    security_identifier     nvarchar(200),
    security_name           nvarchar(500),
    cusip                   nvarchar(200),
    shares_held_raw         decimal(20,4),
    reviewed_market_value_raw decimal(20,4),
    shares_outstanding_raw  decimal(20,4),
    derived_price_per_share decimal(20,6),
    holding_pct_of_outstanding decimal(10,6),
    portfolio_weight        decimal(10,6),
    is_deleted              bit DEFAULT 0,
    approval_state          nvarchar(50),
    manual_edit_count       int DEFAULT 0,
    edited_cells            nvarchar(max),
    source_record_id        nvarchar(200),
    row_hash                nvarchar(64),
    run_id                  uniqueidentifier NOT NULL,
    review_row_id           bigint NULL,
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_hld_bk (security_identifier, business_date, universe_code, valid_from),
    INDEX ix_hld_current (pipeline_code, universe_code, business_date) WHERE is_current = 1,
    INDEX ix_hld_review_row (run_id, review_row_id) WHERE review_row_id IS NOT NULL
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- SCD2 close procedures — close current rows before inserting new versions
-- ═══════════════════════════════════════════════════════════════════════════════

CREATE OR ALTER PROCEDURE security_shareholder.close_securities
    @pipeline_code nvarchar(100),
    @universe_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE security_shareholder.securities
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND universe_code = @universe_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO

CREATE OR ALTER PROCEDURE security_shareholder.close_holdings
    @pipeline_code nvarchar(100),
    @universe_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE security_shareholder.holdings
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND universe_code = @universe_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO
