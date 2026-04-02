import secrets
from typing import List
from pydantic_settings import BaseSettings
from pydantic import field_validator
from functools import lru_cache


class Settings(BaseSettings):
    app_name: str = "Parallel Web Systems"
    app_version: str = "1.0.0"
    debug: bool = False
    
    database_url: str
    redis_url: str = "redis://localhost:6379/0"
    
    secret_key: str = secrets.token_urlsafe(32)
    algorithm: str = "HS256"
    access_token_expire_minutes: int = 30
    
    rate_limit_default_rpm: int = 300
    rate_limit_window_seconds: int = 60
    
    billing_reservation_ttl: int = 3600
    cache_ttl: int = 300
    max_credits_limit: float = 1000000.0
    search_cache_ttl: int = 600
    
    webhook_timeout: float = 30.0
    extract_timeout: float = 30.0
    extract_max_retries: int = 3
    
    cors_origins: List[str] = ["https://parallelwebsystems.com", "https://app.parallelwebsystems.com"]
    
    celery_broker_url: str = "redis://localhost:6379/1"
    celery_result_backend: str = "redis://localhost:6379/2"
    
    webhook_secret: str = secrets.token_urlsafe(16)
    webhook_max_retries: int = 10
    webhook_retry_hours: int = 48
    
    beta_header_search_extract: str = "search-extract-2025-10-10"
    
    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("DATABASE_URL environment variable must be set")
        if not v.startswith(("postgresql://", "postgresql+asyncpg://", "postgres://")):
            raise ValueError("DATABASE_URL must be a valid PostgreSQL connection string")
        return v
    
    @field_validator("secret_key")
    @classmethod
    def validate_secret_key(cls, v: str) -> str:
        if len(v) < 32:
            raise ValueError("SECRET_KEY must be at least 32 characters long")
        return v
    
    class Config:
        env_file = ".env"
        extra = "ignore"


@lru_cache()
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]


settings = get_settings()
