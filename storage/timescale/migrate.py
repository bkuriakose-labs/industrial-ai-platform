"""Apply the numbered SQL files in migrations/ that the database has not seen yet.

    python -m storage.timescale.migrate

Each file runs in its own transaction and is recorded in public.schema_migrations, so a
failure leaves the database at the last complete version. An advisory lock stops two
processes migrating at once. Applied files must not be edited: add a new one instead.
"""

from __future__ import annotations

import hashlib
import logging
import os
import sys
from pathlib import Path

log = logging.getLogger("migrate")

MIGRATIONS = Path(__file__).resolve().parent / "migrations"
DEFAULT_DSN = "postgresql://iap:iap-local-only@127.0.0.1:5432/iap"
LOCK_ID = 7_401_391  # any constant shared by every migrator of this database


class MigrationError(RuntimeError):
    pass


def dsn() -> str:
    return os.environ.get("TIMESCALE_DSN", DEFAULT_DSN)


def pending_files() -> list[Path]:
    files = sorted(MIGRATIONS.glob("[0-9][0-9][0-9]_*.sql"))
    versions = [f.name[:3] for f in files]
    if len(set(versions)) != len(versions):
        raise MigrationError(f"two migrations share a number: {versions}")
    return files


def checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def migrate(conninfo: str | None = None) -> list[str]:
    """Return the names of the files applied now."""
    import psycopg

    applied_now = []
    with psycopg.connect(conninfo or dsn(), autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        try:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS public.schema_migrations (
                       version text PRIMARY KEY,
                       name text NOT NULL,
                       sha256 text NOT NULL,
                       applied_at timestamptz NOT NULL DEFAULT now())"""
            )
            done = dict(conn.execute("SELECT name, sha256 FROM public.schema_migrations"))
            for path in pending_files():
                if path.name in done:
                    if done[path.name] != checksum(path):
                        raise MigrationError(f"{path.name} changed after it was applied")
                    continue
                with conn.transaction():
                    conn.execute(path.read_text(encoding="utf-8"))
                    conn.execute(
                        "INSERT INTO public.schema_migrations (version, name, sha256) "
                        "VALUES (%s, %s, %s)",
                        (path.name[:3], path.name, checksum(path)),
                    )
                log.info("applied %s", path.name)
                applied_now.append(path.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_ID,))
    return applied_now


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    applied = migrate()
    log.info("database is up to date (%d applied now)", len(applied))
    return 0


if __name__ == "__main__":
    sys.exit(main())
