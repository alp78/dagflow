-- Bootstrap a per-workflow database.
-- This migration creates the workflow-scoped schemas and drops any
-- cross-boundary FK constraints that would reference the control database.
--
-- For a fresh workflow DB, run the legacy migrations first (they create all
-- tables/functions), then apply this migration to drop the cross-DB FKs.
-- For existing workflow DBs created by the data migration script, this
-- migration handles the FK cleanup.

-- -----------------------------------------------------------------------
-- Ensure all workflow schemas exist
-- -----------------------------------------------------------------------
create schema if not exists raw;
create schema if not exists staging;
create schema if not exists marts;
create schema if not exists review;
create schema if not exists audit;
create schema if not exists export;
create schema if not exists observability;
create schema if not exists lineage;
create schema if not exists workflow;
create schema if not exists query_api;
create schema if not exists calc;

-- -----------------------------------------------------------------------
-- Drop cross-boundary FK: raw.*.source_file_id → control.source_file_registry
-- (columns remain as soft references)
-- -----------------------------------------------------------------------
alter table if exists raw.sec_company_tickers
    drop constraint if exists sec_company_tickers_source_file_id_fkey;
alter table if exists raw.sec_company_facts
    drop constraint if exists sec_company_facts_source_file_id_fkey;
alter table if exists raw.holdings_13f
    drop constraint if exists holdings_13f_source_file_id_fkey;
alter table if exists raw.holdings_13f_filers
    drop constraint if exists holdings_13f_filers_source_file_id_fkey;

-- -----------------------------------------------------------------------
-- Drop cross-boundary FK: audit.review_data_issues.issue_status → control.issue_status_registry
-- Replace with CHECK constraint (same valid values, no cross-DB dependency)
-- -----------------------------------------------------------------------
alter table if exists audit.review_data_issues
    drop constraint if exists review_data_issues_issue_status_fk;
do $$
begin
    if not exists (
        select 1 from pg_constraint
        where conname = 'review_data_issues_issue_status_check'
    ) then
        alter table audit.review_data_issues
            add constraint review_data_issues_issue_status_check
            check (issue_status in ('pending_correction', 'corrected', 'original', 'superseded'));
    end if;
exception when undefined_table then
    null;
end $$;

-- -----------------------------------------------------------------------
-- Drop cross-boundary FK: workflow.dataset_review_state → control.*
-- (app-layer validated)
-- -----------------------------------------------------------------------
alter table if exists workflow.dataset_review_state
    drop constraint if exists dataset_review_state_pipeline_code_fkey;
alter table if exists workflow.dataset_review_state
    drop constraint if exists dataset_review_state_dataset_code_fkey;
