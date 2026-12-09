"""Applies db/migrations/*.sql in filename order, once each.

Run as `python -m app.migrate`. Safe to run concurrently: an advisory lock serialises runs.
"""

import asyncio
import pathlib

import asyncpg

from app.config import settings

MIGRATIONS_DIR = pathlib.Path(__file__).resolve().parent.parent / "db" / "migrations"
LOCK_KEY = 727_001


async def migrate(dsn: str = settings.database_url) -> list[str]:
    conn = await asyncpg.connect(dsn)
    applied: list[str] = []
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", LOCK_KEY)
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in done:
                continue
            async with conn.transaction():
                await conn.execute(path.read_text())
                await conn.execute("INSERT INTO schema_migrations (name) VALUES ($1)", path.name)
            applied.append(path.name)
        # Keep partitions rolling forward on every start.
        await conn.execute(
            "SELECT ensure_usage_partitions(now() - interval '13 months', now() + interval '3 months')"
        )
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", LOCK_KEY)
        await conn.close()
    return applied


if __name__ == "__main__":
    names = asyncio.run(migrate())
    print("applied:", ", ".join(names) if names else "nothing new")
