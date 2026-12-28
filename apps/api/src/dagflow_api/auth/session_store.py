from __future__ import annotations

import hashlib
import secrets
from datetime import timedelta
from uuid import UUID

from dagflow_api.auth.models import AuthUser
from dagflow_api.db import Database


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class SessionStore:
    def __init__(self, control_db: Database, session_days: int = 30) -> None:
        self._db = control_db
        self._session_days = session_days

    def find_or_create_local_user(self, username: str) -> AuthUser:
        with self._db.connection() as conn:
            row = conn.execute(
                "SELECT user_id, username, display_name, provider "
                "FROM auth.users WHERE username = %s",
                (username,),
            ).fetchone()
            if row is not None:
                return AuthUser(
                    user_id=row["user_id"],
                    username=row["username"],
                    display_name=row["display_name"],
                    provider=row["provider"],
                )
            row = conn.execute(
                "INSERT INTO auth.users (username, display_name, provider) "
                "VALUES (%s, %s, 'local') "
                "ON CONFLICT (username) DO UPDATE SET username = EXCLUDED.username "
                "RETURNING user_id, username, display_name, provider",
                (username, username),
            ).fetchone()
            if row is None:
                raise RuntimeError(f"Could not create the local user {username!r}.")
            conn.execute(
                "INSERT INTO auth.identities (user_id, provider, provider_user_id) "
                "VALUES (%s, 'local', %s) "
                "ON CONFLICT (provider, provider_user_id) DO NOTHING",
                (row["user_id"], f"local:{username}"),
            )
            conn.commit()
            return AuthUser(
                user_id=row["user_id"],
                username=row["username"],
                display_name=row["display_name"],
                provider=row["provider"],
            )

    def create_session(
        self,
        user_id: UUID,
        *,
        user_agent: str | None = None,
        ip_address: str | None = None,
    ) -> str:
        token = secrets.token_hex(32)
        token_hash = _hash_token(token)
        expires = timedelta(days=self._session_days)
        with self._db.connection() as conn:
            conn.execute(
                "INSERT INTO auth.sessions "
                "(session_token, user_id, expires_at, user_agent, ip_address) "
                "VALUES (%s, %s, now() + %s, %s, %s)",
                (token_hash, str(user_id), expires, user_agent, ip_address),
            )
            conn.commit()
        return token

    def validate_session(self, token: str) -> AuthUser | None:
        token_hash = _hash_token(token)
        with self._db.connection() as conn:
            row = conn.execute(
                "SELECT s.user_id, s.last_seen_at, "
                "       u.username, u.display_name, u.provider "
                "FROM auth.sessions s "
                "JOIN auth.users u ON u.user_id = s.user_id "
                "WHERE s.session_token = %s "
                "  AND s.expires_at > now() "
                "  AND u.is_active = true",
                (token_hash,),
            ).fetchone()
            if row is None:
                return None
            if row["last_seen_at"].timestamp() < (__import__("time").time() - 60):
                conn.execute(
                    "UPDATE auth.sessions SET last_seen_at = now() WHERE session_token = %s",
                    (token_hash,),
                )
                conn.commit()
            return AuthUser(
                user_id=row["user_id"],
                username=row["username"],
                display_name=row["display_name"],
                provider=row["provider"],
            )

    def invalidate_session(self, token: str) -> None:
        token_hash = _hash_token(token)
        with self._db.connection() as conn:
            conn.execute(
                "DELETE FROM auth.sessions WHERE session_token = %s",
                (token_hash,),
            )
            conn.commit()

    def log_event(
        self,
        *,
        user_id: UUID | None,
        provider: str,
        event_type: str,
        session_token: str | None = None,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
    ) -> None:
        from psycopg.types.json import Jsonb

        token_hash = _hash_token(session_token) if session_token else None
        with self._db.connection() as conn:
            conn.execute(
                "INSERT INTO auth.login_events "
                "(user_id, provider, event_type, session_token, "
                " ip_address, user_agent, detail) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (
                    str(user_id) if user_id else None,
                    provider,
                    event_type,
                    token_hash,
                    ip_address,
                    user_agent,
                    Jsonb(detail or {}),
                ),
            )
            conn.commit()

    def purge_expired_sessions(self) -> int:
        with self._db.connection() as conn:
            cur = conn.execute("DELETE FROM auth.sessions WHERE expires_at < now()")
            conn.commit()
            return cur.rowcount
