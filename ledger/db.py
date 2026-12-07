"""PostgreSQL connection pool and a tiny migration runner."""

from __future__ import annotations

import threading
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .config import Settings, get_settings

MIGRATIONS_DIR = Path(__file__).parent / "migrations"

_pool: ConnectionPool | None = None
_pool_lock = threading.Lock()


def get_pool(settings: Settings | None = None) -> ConnectionPool:
    """One process-wide pool. Connections return rows as dicts and use READ COMMITTED
    (Postgres's default); correctness comes from explicit row locks, not the isolation level."""
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                s = settings or get_settings()
                _pool = ConnectionPool(
                    s.database_url,
                    min_size=s.db_pool_min,
                    max_size=s.db_pool_max,
                    kwargs={"row_factory": dict_row, "autocommit": True},
                    open=True,
                    name="ledger",
                )
    return _pool


def close_pool():
    global _pool
    if _pool is not None:
        _pool.close()
        _pool = None


def migrate(database_url: str | None = None) -> list[str]:
    """Apply any migrations in ledger/migrations that have not run yet, in file-name order."""
    url = database_url or get_settings().database_url
    applied_now = []
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations ("
                     "version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())")
        # One migrator at a time, even if several containers start together.
        conn.execute("SELECT pg_advisory_lock(727274)")
        try:
            done = {r[0] for r in conn.execute("SELECT version FROM schema_migrations").fetchall()}
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if path.stem in done:
                    continue
                with conn.transaction():
                    conn.execute(path.read_text(encoding="utf-8"))
                    conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.stem,))
                applied_now.append(path.stem)
        finally:
            conn.execute("SELECT pg_advisory_unlock(727274)")
    return applied_now
