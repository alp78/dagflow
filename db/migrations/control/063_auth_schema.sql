-- Identity and auth schema for provider-based authentication.
-- Local provider (no password) for development; Entra SSO swap later.

create schema if not exists auth;

create table if not exists auth.users (
    user_id      uuid primary key default gen_random_uuid(),
    username     text not null unique,
    display_name text not null,
    provider     text not null default 'local',
    is_active    boolean not null default true,
    created_at   timestamptz not null default timezone('utc', now()),
    updated_at   timestamptz not null default timezone('utc', now())
);

create table if not exists auth.identities (
    identity_id      uuid primary key default gen_random_uuid(),
    user_id          uuid not null references auth.users(user_id) on delete cascade,
    provider         text not null,
    provider_user_id text not null,
    provider_claims  jsonb not null default '{}'::jsonb,
    created_at       timestamptz not null default timezone('utc', now()),
    unique (provider, provider_user_id)
);

create table if not exists auth.sessions (
    session_token text primary key,
    user_id       uuid not null references auth.users(user_id) on delete cascade,
    created_at    timestamptz not null default timezone('utc', now()),
    expires_at    timestamptz not null,
    last_seen_at  timestamptz not null default timezone('utc', now()),
    user_agent    text,
    ip_address    text
);

create index if not exists idx_sessions_user
    on auth.sessions (user_id, expires_at desc);

create table if not exists auth.login_events (
    event_id      bigint generated always as identity primary key,
    user_id       uuid references auth.users(user_id) on delete set null,
    provider      text not null,
    event_type    text not null,
    session_token text,
    ip_address    text,
    user_agent    text,
    detail        jsonb not null default '{}'::jsonb,
    created_at    timestamptz not null default timezone('utc', now())
);

create index if not exists idx_login_events_user
    on auth.login_events (user_id, created_at desc);

create trigger touch_auth_users_updated_at
    before update on auth.users
    for each row execute function control.touch_updated_at();
