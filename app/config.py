from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="", case_sensitive=False)

    database_url: str = "postgresql://usage:usage@localhost:5432/usage"
    db_pool_min: int = 2
    db_write_pool_max: int = 10
    db_read_pool_max: int = 10
    # Admin token for creating tenants. Unset = tenant creation endpoint disabled.
    admin_token: str | None = None

    max_batch_size: int = 1000
    # Accepted occurred_at window, relative to now.
    max_event_age_days: int = 365
    max_future_skew_minutes: int = 10
    # Tenant auth cache.
    auth_cache_ttl_seconds: float = 60.0


settings = Settings()
