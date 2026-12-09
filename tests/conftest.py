import os

import asyncpg
import httpx
import pytest

from app.db import create_pool
from app.main import app
from app.migrate import migrate

TEST_DSN = os.environ.get("DATABASE_URL", "postgresql://usage:usage@localhost:5432/usage_test")
ADMIN_DSN = os.environ.get("ADMIN_DATABASE_URL", "postgresql://usage:usage@localhost:5432/usage")
ADMIN_TOKEN = "test-admin-token"


@pytest.fixture(scope="session", autouse=True)
async def database():
    """Fresh database per test session, migrated with the real migrations."""
    dbname = TEST_DSN.rsplit("/", 1)[1]
    admin = await asyncpg.connect(ADMIN_DSN)
    await admin.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
    await admin.execute(f'CREATE DATABASE "{dbname}"')
    await admin.close()
    await migrate(TEST_DSN)
    yield


@pytest.fixture(scope="session")
async def client(database):
    from app import config

    config.settings.admin_token = ADMIN_TOKEN
    app.state.read_pool = await create_pool(TEST_DSN)
    app.state.write_pool = app.state.read_pool
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
    await app.state.read_pool.close()


@pytest.fixture
async def tenant(client):
    """Returns (headers, tenant_id) for a brand-new tenant."""
    r = await client.post("/v1/tenants", json={"name": "t"}, headers={"X-Admin-Token": ADMIN_TOKEN})
    assert r.status_code == 201, r.text
    body = r.json()
    return {"X-API-Key": body["api_key"]}, body["id"]
