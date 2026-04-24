-- Bootstrap the dagflow_control database.
-- This migration creates the control-plane schemas and tables that are shared
-- across all workflow databases. Run against dagflow_control only.
--
-- All DDL is idempotent (IF NOT EXISTS) so this can safely re-run.

create schema if not exists control;
create schema if not exists ai;

-- -----------------------------------------------------------------------
-- Utility trigger function
-- -----------------------------------------------------------------------
create or replace function control.touch_updated_at()
returns trigger language plpgsql as $$
begin
    new.updated_at := timezone('utc', now());
    return new;
end;
$$;

-- -----------------------------------------------------------------------
-- control.dataset_registry
-- -----------------------------------------------------------------------
create table if not exists control.dataset_registry (
    dataset_code text primary key,
    dataset_name text not null,
    description text not null,
    review_required boolean not null default true,
    review_table_name text not null unique,
    export_table_name text not null unique,
    export_contract_code text not null,
    calc_package_code text not null,
    approval_workflow_code text not null,
    created_at timestamptz not null default timezone('utc', now()),
    updated_at timestamptz not null default timezone('utc', now())
);

-- -----------------------------------------------------------------------
-- control.pipeline_registry
-- -----------------------------------------------------------------------
create table if not exists control.pipeline_registry (
    pipeline_code text primary key,
    pipeline_name text not null,
    dataset_code text not null references control.dataset_registry (dataset_code),
    source_type text not null,
    adapter_type text not null,
    is_enabled boolean not null default true,
    is_schedulable boolean not null default true,
    default_schedule text not null,
    review_required boolean not null default true,
    review_table_name text not null,
    export_contract_code text not null,
    calc_package_code text not null,
    approval_workflow_code text not null,
    storage_prefix text not null,
    owner_team text not null default 'platform',
    created_at timestamptz not null default timezone('utc', now()),
    updated_at timestamptz not null default timezone('utc', now())
);

-- -----------------------------------------------------------------------
-- control.pipeline_state
-- -----------------------------------------------------------------------
create table if not exists control.pipeline_state (
    pipeline_code text primary key references control.pipeline_registry (pipeline_code),
    dataset_code text not null references control.dataset_registry (dataset_code),
    is_active boolean not null default true,
    approval_state text not null default 'pending_review'
        check (approval_state in ('pending_review','in_review','approved','rejected','reopened','exported')),
    last_run_id uuid,
    last_business_date date,
    active_capture_date date,
    activated_at timestamptz not null default timezone('utc', now()),
    deactivated_at timestamptz,
    paused_at timestamptz,
    pause_reason text,
    last_transition_by text not null default 'system',
    updated_at timestamptz not null default timezone('utc', now())
);

-- -----------------------------------------------------------------------
-- control.source_file_registry
-- -----------------------------------------------------------------------
create table if not exists control.source_file_registry (
    source_file_id uuid primary key default gen_random_uuid(),
    pipeline_code text not null references control.pipeline_registry (pipeline_code),
    dataset_code text not null references control.dataset_registry (dataset_code),
    source_name text not null,
    business_date date not null,
    file_name text not null,
    file_path text not null,
    content_checksum text not null,
    row_count integer not null default 0,
    captured_at timestamptz not null default timezone('utc', now()),
    is_ready boolean not null default false,
    unique (source_name, business_date)
);

-- -----------------------------------------------------------------------
-- control.issue_status_registry
-- -----------------------------------------------------------------------
create table if not exists control.issue_status_registry (
    status_code text primary key,
    label text not null,
    description text,
    css_class text not null default '',
    sort_order int not null default 0,
    is_active boolean not null default true,
    is_terminal boolean not null default false,
    created_at timestamptz not null default timezone('utc', now())
);
insert into control.issue_status_registry (status_code, label, description, css_class, sort_order, is_terminal) values
    ('pending_correction', 'Pending Correction', 'Issue detected, awaiting correction', 'status-pending', 0, false),
    ('corrected', 'Corrected', 'Issue has been corrected by a reviewer', 'status-corrected', 1, true),
    ('original', 'Original', 'Original value before correction', 'status-original', 2, true),
    ('superseded', 'Superseded', 'Issue superseded by a re-scan or later edit', 'status-superseded', 3, true)
on conflict (status_code) do nothing;

-- -----------------------------------------------------------------------
-- control.export_bundle_registry
-- -----------------------------------------------------------------------
create table if not exists control.export_bundle_registry (
    bundle_id uuid primary key default gen_random_uuid(),
    pipeline_code text not null,
    run_id uuid not null,
    business_date date not null,
    bundle_path text not null,
    storage_prefix text,
    manifest_checksum text,
    row_counts jsonb,
    exported_at timestamptz not null default timezone('utc', now()),
    exported_by text not null default 'dagster'
);

-- -----------------------------------------------------------------------
-- control.action_registry
-- -----------------------------------------------------------------------
create table if not exists control.action_registry (
    action_name text primary key,
    label text not null,
    description text,
    source_layer text not null default 'python'
        check (source_layer in ('python', 'sql', 'both')),
    is_active boolean not null default true,
    is_wipe_protected boolean not null default false,
    sort_order int not null default 0,
    created_at timestamptz not null default timezone('utc', now())
);
insert into control.action_registry (action_name, label, is_wipe_protected) values
    ('capture_sources', 'Capture Sources', true),
    ('reset_workbench', 'Reset Workbench', true),
    ('delete_source_files', 'Delete Source Files', true),
    ('launch_pipeline_load', 'Launch Pipeline Load', false),
    ('validate_dataset', 'Validate Dataset', false),
    ('approve_dataset', 'Approve Dataset', false),
    ('reject_dataset', 'Reject Dataset', false),
    ('export_run', 'Export Run', false)
on conflict (action_name) do nothing;

-- -----------------------------------------------------------------------
-- control.calendar_days (seeded by the API at startup)
-- -----------------------------------------------------------------------
create table if not exists control.calendar_days (
    calendar_code text not null,
    cal_date date not null,
    is_business_day boolean not null default true,
    day_type text not null default 'business',
    holiday_name text,
    primary key (calendar_code, cal_date)
);

-- -----------------------------------------------------------------------
-- ai.chat_conversations
-- -----------------------------------------------------------------------
create table if not exists ai.chat_conversations (
    conversation_id uuid primary key default gen_random_uuid(),
    run_id uuid not null,
    pipeline_code text not null,
    business_date date,
    user_name text not null,
    title text,
    created_at timestamptz not null default timezone('utc', now()),
    updated_at timestamptz not null default timezone('utc', now())
);
create index if not exists idx_chat_conv_user
    on ai.chat_conversations (user_name, updated_at desc);

-- -----------------------------------------------------------------------
-- ai.chat_messages
-- -----------------------------------------------------------------------
create table if not exists ai.chat_messages (
    message_id bigint generated always as identity primary key,
    conversation_id uuid not null references ai.chat_conversations (conversation_id) on delete cascade,
    role text not null check (role in ('user', 'assistant')),
    content text not null,
    model text,
    input_tokens integer,
    output_tokens integer,
    cost_usd numeric(10,6),
    created_at timestamptz not null default timezone('utc', now())
);
