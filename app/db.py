import json

import asyncpg

from app.config import settings


async def _init_connection(conn: asyncpg.Connection) -> None:
    # All bucketing (date_trunc) is done in UTC regardless of server defaults.
    await conn.execute("SET TIME ZONE 'UTC'")
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str | None = None, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(
        dsn or settings.database_url,
        min_size=min(settings.db_pool_min, max_size),
        max_size=max_size,
        init=_init_connection,
        # Short statement timeout protects the pool from a runaway query.
        server_settings={"statement_timeout": "10000", "application_name": "usage-api"},
    )
