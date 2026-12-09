from fastapi import APIRouter, Depends, Request, status

from app.auth import hash_key, new_api_key, require_admin
from app.models import TenantCreate, TenantCreated

router = APIRouter(prefix="/v1/tenants", tags=["admin"], dependencies=[Depends(require_admin)])


@router.post("", response_model=TenantCreated, status_code=status.HTTP_201_CREATED)
async def create_tenant(body: TenantCreate, request: Request) -> TenantCreated:
    """Creates a tenant and returns its API key. The key is shown only once."""
    key = new_api_key()
    tenant_id = await request.app.state.write_pool.fetchval(
        "INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id", body.name, hash_key(key)
    )
    return TenantCreated(id=tenant_id, name=body.name, api_key=key)
