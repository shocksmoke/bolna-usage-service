"""Tenant authentication by API key.

The key is sent as `X-API-Key`. Only sha256(key) is stored. Lookups are cached per
process for a short TTL so the hot write path does not hit the tenants table.
"""

import hashlib
import hmac
import secrets
import time

from fastapi import Header, HTTPException, Request, status

from app.config import settings

_cache: dict[bytes, tuple[int, float]] = {}
_CACHE_MAX = 100_000


def hash_key(api_key: str) -> bytes:
    return hashlib.sha256(api_key.encode()).digest()


def new_api_key() -> str:
    return "uk_" + secrets.token_urlsafe(32)


async def current_tenant(
    request: Request, x_api_key: str = Header(..., alias="X-API-Key")
) -> int:
    digest = hash_key(x_api_key)
    now = time.monotonic()
    hit = _cache.get(digest)
    if hit and hit[1] > now:
        return hit[0]

    pool = request.app.state.read_pool
    tenant_id = await pool.fetchval("SELECT id FROM tenants WHERE api_key_hash = $1", digest)
    if tenant_id is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid API key")
    if len(_cache) >= _CACHE_MAX:
        _cache.clear()
    _cache[digest] = (tenant_id, now + settings.auth_cache_ttl_seconds)
    return tenant_id


def require_admin(x_admin_token: str = Header(..., alias="X-Admin-Token")) -> None:
    if not settings.admin_token or not hmac.compare_digest(x_admin_token, settings.admin_token):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "admin token required")
