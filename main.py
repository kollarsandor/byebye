from contextlib import asynccontextmanager
from typing import AsyncGenerator
from pathlib import Path
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text

from app.config import settings
from app.database import init_db, close_db, async_session_maker
from app.middleware.rate_limit import RateLimitMiddleware
from app.middleware.billing import BillingMiddleware
from app.middleware.headers import HeaderValidationMiddleware
from app.routers.auth import router as auth_router
from app.routers.findall import router as findall_router
from app.routers.task import router as task_router
from app.routers.search import router as search_router
from app.routers.extract import router as extract_router
from app.routers.monitor import router as monitor_router
from app.routers.events import router as events_router
from app.mcp.server import MCPServer


STATIC_DIR = Path(__file__).parent.parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    await init_db()
    yield
    await close_db()


app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description="A comprehensive microservices-based API ecosystem serving as a computational and intelligence layer between the raw web and AI agents.",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_middleware(HeaderValidationMiddleware)
app.add_middleware(BillingMiddleware)
app.add_middleware(RateLimitMiddleware)


@app.middleware("http")
async def inject_user_id(request: Request, call_next):
    from app.auth import get_api_key_from_request, hash_api_key, decode_access_token
    from app.database import async_session_maker
    from sqlalchemy import select
    from app.models.user import APIKey, User
    
    user_id = None
    
    api_key = await get_api_key_from_request(request)
    
    if api_key:
        if api_key.startswith("pws_"):
            try:
                hashed_key = hash_api_key(api_key)
                async with async_session_maker() as session:
                    result = await session.execute(
                        select(APIKey).where(APIKey.key_hash == hashed_key)
                    )
                    key_record = result.scalar_one_or_none()
                    if key_record:
                        user_id = key_record.user_id
            except Exception:
                pass
        else:
            payload = decode_access_token(api_key)
            if payload:
                user_id = int(payload.get("sub", 0))
    
    request.state.user_id = user_id
    
    response = await call_next(request)
    return response


app.include_router(auth_router)
app.include_router(findall_router)
app.include_router(task_router)
app.include_router(search_router)
app.include_router(extract_router)
app.include_router(monitor_router)
app.include_router(events_router)

mcp_server = MCPServer()
app.include_router(mcp_server.router)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def root():
    return FileResponse(str(STATIC_DIR / "login.html"))


@app.get("/login")
async def login_page():
    return FileResponse(str(STATIC_DIR / "login.html"))


@app.get("/register")
async def register_page():
    return FileResponse(str(STATIC_DIR / "register.html"))


@app.get("/dashboard")
async def dashboard_page():
    return FileResponse(str(STATIC_DIR / "dashboard.html"))


@app.get("/findall")
async def findall_page():
    return FileResponse(str(STATIC_DIR / "findall.html"))


@app.get("/tasks")
async def tasks_page():
    return FileResponse(str(STATIC_DIR / "tasks.html"))


@app.get("/search")
async def search_page():
    return FileResponse(str(STATIC_DIR / "search.html"))


@app.get("/monitor")
async def monitor_page():
    return FileResponse(str(STATIC_DIR / "monitor.html"))


@app.get("/api-keys")
async def api_keys_page():
    return FileResponse(str(STATIC_DIR / "api-keys.html"))


@app.get("/account")
async def account_page():
    return FileResponse(str(STATIC_DIR / "account.html"))


@app.get("/health")
async def health_check():
    import redis.asyncio as aioredis
    from datetime import datetime
    
    checks = {}
    unhealthy_count = 0
    
    db_status = "healthy"
    db_latency_ms = None
    db_error = None
    
    try:
        start_time = datetime.utcnow()
        async with async_session_maker() as session:
            await session.execute(text("SELECT 1"))
        db_latency_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
    except Exception as e:
        db_status = "unhealthy"
        db_error = str(e) if settings.debug else "Database connection failed"
        unhealthy_count += 1
    
    checks["database"] = {
        "status": db_status,
        "type": "postgresql"
    }
    if db_latency_ms is not None:
        checks["database"]["latency_ms"] = round(db_latency_ms, 2)
    if db_error:
        checks["database"]["error"] = db_error
    
    redis_status = "healthy"
    redis_latency_ms = None
    redis_error = None
    redis_info = {}
    
    try:
        start_time = datetime.utcnow()
        redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)
        pong = await redis_client.ping()
        redis_latency_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
        
        if pong:
            try:
                info = await redis_client.info("memory")
                redis_info["used_memory_human"] = info.get("used_memory_human", "unknown")
            except Exception:
                pass
        
        await redis_client.close()
    except Exception as e:
        redis_status = "unhealthy"
        redis_error = str(e) if settings.debug else "Redis connection failed"
        unhealthy_count += 1
    
    checks["redis"] = {
        "status": redis_status,
        "type": "redis"
    }
    if redis_latency_ms is not None:
        checks["redis"]["latency_ms"] = round(redis_latency_ms, 2)
    if redis_info:
        checks["redis"]["info"] = redis_info
    if redis_error:
        checks["redis"]["error"] = redis_error
    
    if unhealthy_count == 0:
        overall_status = "healthy"
    elif unhealthy_count < len(checks):
        overall_status = "degraded"
    else:
        overall_status = "unhealthy"
    
    response = {
        "status": overall_status,
        "version": settings.app_version,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "checks": checks,
        "summary": {
            "total_checks": len(checks),
            "healthy": len(checks) - unhealthy_count,
            "unhealthy": unhealthy_count
        }
    }
    
    return response


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "internal_server_error",
            "message": "An unexpected error occurred",
            "detail": str(exc) if settings.debug else None
        }
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=5000,
        reload=True
    )
