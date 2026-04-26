-- Dagflow Data Warehouse: SQL Server schema
-- Contains mart-quality data from source ingestion and reviewed data after export.
-- All tables use SCD2 for full version history.

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dw')
    EXEC('CREATE SCHEMA dw');
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- 1. Securities (from mart transform — pre-review baseline)
-- ═══════════════════════════════════════════════════════════════════════════════

CREATE TABLE dw.securities (
    security_sk             bigint IDENTITY(1,1) PRIMARY KEY,
    security_id             bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    business_date           date NOT NULL,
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
    source_record_id        nvarchar(200),
    row_hash                nvarchar(64),
    run_id                  uniqueidentifier NOT NULL,
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_securities_bk (security_id, business_date, valid_from),
    INDEX ix_securities_current (pipeline_code, business_date) WHERE is_current = 1,
    INDEX ix_securities_cik (cik, business_date) WHERE is_current = 1
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- 2. Holdings (from mart transform — pre-review baseline)
-- ═══════════════════════════════════════════════════════════════════════════════

CREATE TABLE dw.holdings (
    holding_sk              bigint IDENTITY(1,1) PRIMARY KEY,
    holding_id              bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    business_date           date NOT NULL,
    accession_number        nvarchar(100),
    filer_cik               nvarchar(20),
    filer_name              nvarchar(500),
    security_identifier     nvarchar(100),
    security_name           nvarchar(500),
    cusip                   nvarchar(20),
    shares_held_raw         decimal(20,4),
    reviewed_market_value_raw decimal(20,4),
    shares_outstanding_raw  decimal(20,4),
    derived_price_per_share decimal(20,6),
    holding_pct_of_outstanding decimal(10,6),
    portfolio_weight        decimal(10,6),
    source_record_id        nvarchar(200),
    row_hash                nvarchar(64),
    run_id                  uniqueidentifier NOT NULL,
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_holdings_bk (holding_id, business_date, valid_from),
    INDEX ix_holdings_current (pipeline_code, business_date) WHERE is_current = 1,
    INDEX ix_holdings_security (security_identifier, business_date) WHERE is_current = 1
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- 3. Reviewed Securities (post-review — SCD2 per universe)
-- ═══════════════════════════════════════════════════════════════════════════════

CREATE TABLE dw.reviewed_securities (
    reviewed_security_sk    bigint IDENTITY(1,1) PRIMARY KEY,
    security_id             bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    universe_code           nvarchar(100) NOT NULL,
    business_date           date NOT NULL,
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
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_rev_sec_bk (security_id, universe_code, business_date, valid_from),
    INDEX ix_rev_sec_current (pipeline_code, universe_code, business_date) WHERE is_current = 1
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- 4. Reviewed Holdings (post-review — SCD2 per universe)
-- ═══════════════════════════════════════════════════════════════════════════════

CREATE TABLE dw.reviewed_holdings (
    reviewed_holding_sk     bigint IDENTITY(1,1) PRIMARY KEY,
    holding_id              bigint NOT NULL,
    pipeline_code           nvarchar(100) NOT NULL,
    universe_code           nvarchar(100) NOT NULL,
    business_date           date NOT NULL,
    accession_number        nvarchar(100),
    filer_cik               nvarchar(20),
    filer_name              nvarchar(500),
    security_identifier     nvarchar(100),
    security_name           nvarchar(500),
    cusip                   nvarchar(20),
    shares_held_raw         decimal(20,4),
    reviewed_market_value_raw decimal(20,4),
    holding_pct_of_outstanding decimal(10,6),
    derived_price_per_share decimal(20,6),
    portfolio_weight        decimal(10,6),
    is_deleted              bit DEFAULT 0,
    approval_state          nvarchar(50),
    manual_edit_count       int DEFAULT 0,
    edited_cells            nvarchar(max),
    source_record_id        nvarchar(200),
    row_hash                nvarchar(64),
    run_id                  uniqueidentifier NOT NULL,
    valid_from              datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    valid_to                datetime2(3) NOT NULL DEFAULT '9999-12-31',
    is_current              bit NOT NULL DEFAULT 1,

    INDEX ix_rev_hld_bk (holding_id, universe_code, business_date, valid_from),
    INDEX ix_rev_hld_current (pipeline_code, universe_code, business_date) WHERE is_current = 1
);
GO

-- ═══════════════════════════════════════════════════════════════════════════════
-- 5. SCD2 Merge Procedures
-- ═══════════════════════════════════════════════════════════════════════════════

-- Close existing current rows for a (pipeline_code, business_date) before inserting new ones.
-- Used by the capture ingest path for dw.securities and dw.holdings.

CREATE OR ALTER PROCEDURE dw.upsert_securities
    @pipeline_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dw.securities
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO

CREATE OR ALTER PROCEDURE dw.upsert_holdings
    @pipeline_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dw.holdings
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO

-- Close existing current reviewed rows for a (pipeline_code, universe_code, business_date)
-- before inserting a new reviewed version.

CREATE OR ALTER PROCEDURE dw.upsert_reviewed_securities
    @pipeline_code nvarchar(100),
    @universe_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dw.reviewed_securities
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND universe_code = @universe_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO

CREATE OR ALTER PROCEDURE dw.upsert_reviewed_holdings
    @pipeline_code nvarchar(100),
    @universe_code nvarchar(100),
    @business_date date,
    @run_id uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dw.reviewed_holdings
    SET valid_to = SYSUTCDATETIME(), is_current = 0
    WHERE pipeline_code = @pipeline_code
      AND universe_code = @universe_code
      AND business_date = @business_date
      AND is_current = 1
      AND run_id <> @run_id;
END;
GO
