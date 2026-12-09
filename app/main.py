from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from app.config import settings
from app.db import create_pool
from app.routes import events, tenants, usage


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Separate pools (bulkheads): a burst of slow writes cannot take every connection
    # and stall reads, and vice versa.
    app.state.write_pool = await create_pool(max_size=settings.db_write_pool_max)
    app.state.read_pool = await create_pool(max_size=settings.db_read_pool_max)
    try:
        yield
    finally:
        await app.state.write_pool.close()
        await app.state.read_pool.close()


app = FastAPI(
    title="Usage Events Service",
    version="0.1.0",
    lifespan=lifespan,
)
app.include_router(events.router)
app.include_router(usage.router)
app.include_router(tenants.router)


@app.get("/healthz", tags=["ops"])
async def healthz(request: Request) -> dict:
    await request.app.state.read_pool.fetchval("SELECT 1")
    return {"status": "ok"}
