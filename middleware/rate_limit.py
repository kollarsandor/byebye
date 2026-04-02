import time
from typing import Optional, Callable
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response, JSONResponse
import redis.asyncio as redis

from app.config import settings


class SlidingWindowRateLimiter:
    def __init__(self, redis_client: redis.Redis, window_seconds: int = 60, max_requests: int = 300):
        self.redis = redis_client
        self.window_seconds = window_seconds
        self.max_requests = max_requests
    
    async def is_allowed(self, key: str, custom_limit: Optional[int] = None) -> tuple[bool, int, int]:
        limit = custom_limit or self.max_requests
        now = time.time()
        window_start = now - self.window_seconds
        
        pipe = self.redis.pipeline()
        pipe.zremrangebyscore(key, 0, window_start)
        pipe.zadd(key, {str(now): now})
        pipe.zcard(key)
        pipe.expire(key, self.window_seconds)
        results = await pipe.execute()
        
        current_count = results[2]
        remaining = max(0, limit - current_count)
        reset_at = int(now + self.window_seconds)
        
        if current_count > limit:
            await self.redis.zrem(key, str(now))
            return False, 0, reset_at
        
        return True, remaining, reset_at


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, redis_url: str = None):
        super().__init__(app)
        self.redis_url = redis_url or settings.redis_url
        self.redis_client: Optional[redis.Redis] = None
        self.rate_limiter: Optional[SlidingWindowRateLimiter] = None
        
        self.endpoint_limits = {
            "/v1beta/search": 300,
            "/v1beta/extract": 300,
            "/v1beta/findall": 200,
            "/v1beta/tasks": 200,
            "/v1beta/monitor": 100,
        }
    
    async def get_redis(self) -> redis.Redis:
        if self.redis_client is None:
            self.redis_client = redis.from_url(self.redis_url, decode_responses=True)
            self.rate_limiter = SlidingWindowRateLimiter(
                self.redis_client,
                window_seconds=settings.rate_limit_window_seconds,
                max_requests=settings.rate_limit_default_rpm
            )
        return self.redis_client
    
    def get_limit_for_path(self, path: str) -> int:
        for endpoint_prefix, limit in self.endpoint_limits.items():
            if path.startswith(endpoint_prefix):
                return limit
        return settings.rate_limit_default_rpm
    
    async def get_identifier(self, request: Request) -> str:
        api_key = request.headers.get("x-api-key")
        if api_key:
            return f"ratelimit:apikey:{api_key[:16]}"
        
        auth_header = request.headers.get("authorization")
        if auth_header and auth_header.lower().startswith("bearer "):
            token = auth_header[7:]
            return f"ratelimit:token:{token[:16]}"
        
        forwarded_for = request.headers.get("x-forwarded-for")
        if forwarded_for:
            client_ip = forwarded_for.split(",")[0].strip()
        else:
            client_ip = request.client.host if request.client else "unknown"
        
        return f"ratelimit:ip:{client_ip}"
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if request.url.path.startswith("/docs") or request.url.path.startswith("/openapi") or request.url.path == "/health":
            return await call_next(request)
        
        try:
            await self.get_redis()
        except Exception:
            return await call_next(request)
        
        identifier = await self.get_identifier(request)
        limit = self.get_limit_for_path(request.url.path)
        
        try:
            is_allowed, remaining, reset_at = await self.rate_limiter.is_allowed(identifier, limit)
        except Exception:
            return await call_next(request)
        
        if not is_allowed:
            return JSONResponse(
                status_code=429,
                content={
                    "error": "rate_limit_exceeded",
                    "message": f"Rate limit of {limit} requests per minute exceeded",
                    "retry_after": reset_at - int(time.time())
                },
                headers={
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": str(reset_at),
                    "Retry-After": str(reset_at - int(time.time()))
                }
            )
        
        response = await call_next(request)
        
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        response.headers["X-RateLimit-Reset"] = str(reset_at)
        
        return response
