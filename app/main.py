from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from app.db import create_pool
from app.routes import events, tenants, usage


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await create_pool()
    try:
        yield
    finally:
        await app.state.pool.close()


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
    await request.app.state.pool.fetchval("SELECT 1")
    return {"status": "ok"}
