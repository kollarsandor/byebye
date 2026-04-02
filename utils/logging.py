import json
import logging
import sys
import time
import uuid
from datetime import datetime
from typing import Optional, Dict, Any, Callable
from functools import wraps
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response


class JSONFormatter(logging.Formatter):
    def __init__(self, include_extra: bool = True):
        super().__init__()
        self.include_extra = include_extra

    def format(self, record: logging.LogRecord) -> str:
        log_data = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno
        }

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        if self.include_extra and hasattr(record, "__dict__"):
            extra_fields = {
                k: v for k, v in record.__dict__.items()
                if k not in {
                    "name", "msg", "args", "created", "filename", "funcName",
                    "levelname", "levelno", "lineno", "module", "msecs",
                    "pathname", "process", "processName", "relativeCreated",
                    "stack_info", "exc_info", "exc_text", "thread", "threadName",
                    "taskName", "message"
                } and not k.startswith("_")
            }
            if extra_fields:
                log_data["extra"] = extra_fields

        return json.dumps(log_data, default=str)


class LogLevels:
    DEBUG = logging.DEBUG
    INFO = logging.INFO
    WARNING = logging.WARNING
    ERROR = logging.ERROR
    CRITICAL = logging.CRITICAL

    LEVEL_MAP = {
        "debug": DEBUG,
        "info": INFO,
        "warning": WARNING,
        "error": ERROR,
        "critical": CRITICAL
    }

    @classmethod
    def get_level(cls, level_name: str) -> int:
        return cls.LEVEL_MAP.get(level_name.lower(), cls.INFO)


def setup_logging(
    level: str = "INFO",
    json_format: bool = True,
    include_extra: bool = True
) -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(LogLevels.get_level(level))

    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(LogLevels.get_level(level))

    if json_format:
        handler.setFormatter(JSONFormatter(include_extra=include_extra))
    else:
        handler.setFormatter(logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        ))

    root_logger.addHandler(handler)

    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.error").setLevel(logging.INFO)

    audit_logger = logging.getLogger("audit")
    audit_logger.setLevel(logging.INFO)
    audit_logger.propagate = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


class RequestResponseLogger:
    def __init__(
        self,
        logger: Optional[logging.Logger] = None,
        log_request_body: bool = False,
        log_response_body: bool = False,
        exclude_paths: Optional[list] = None,
        sensitive_headers: Optional[list] = None
    ):
        self.logger = logger or get_logger("http")
        self.log_request_body = log_request_body
        self.log_response_body = log_response_body
        self.exclude_paths = exclude_paths or ["/health", "/metrics"]
        self.sensitive_headers = sensitive_headers or [
            "authorization", "x-api-key", "cookie", "set-cookie"
        ]

    def _sanitize_headers(self, headers: dict) -> dict:
        sanitized = {}
        for key, value in headers.items():
            if key.lower() in self.sensitive_headers:
                sanitized[key] = "[REDACTED]"
            else:
                sanitized[key] = value
        return sanitized

    def _should_log(self, path: str) -> bool:
        return path not in self.exclude_paths

    def log_request(
        self,
        request: Request,
        request_id: str,
        body: Optional[bytes] = None
    ) -> None:
        if not self._should_log(request.url.path):
            return

        log_data = {
            "request_id": request_id,
            "method": request.method,
            "path": request.url.path,
            "query_params": dict(request.query_params),
            "headers": self._sanitize_headers(dict(request.headers)),
            "client_ip": self._get_client_ip(request)
        }

        if self.log_request_body and body:
            try:
                log_data["body"] = body.decode("utf-8")[:1000]
            except Exception:
                log_data["body"] = "[binary data]"

        self.logger.info(
            f"Request: {request.method} {request.url.path}",
            extra={"request_data": log_data}
        )

    def log_response(
        self,
        request: Request,
        response: Response,
        request_id: str,
        duration_ms: float,
        body: Optional[bytes] = None
    ) -> None:
        if not self._should_log(request.url.path):
            return

        log_data = {
            "request_id": request_id,
            "method": request.method,
            "path": request.url.path,
            "status_code": response.status_code,
            "duration_ms": round(duration_ms, 2),
            "client_ip": self._get_client_ip(request)
        }

        if self.log_response_body and body:
            try:
                log_data["body"] = body.decode("utf-8")[:1000]
            except Exception:
                log_data["body"] = "[binary data]"

        level = logging.INFO
        if response.status_code >= 500:
            level = logging.ERROR
        elif response.status_code >= 400:
            level = logging.WARNING

        self.logger.log(
            level,
            f"Response: {request.method} {request.url.path} - {response.status_code} ({duration_ms:.2f}ms)",
            extra={"response_data": log_data}
        )

    def _get_client_ip(self, request: Request) -> str:
        forwarded = request.headers.get("x-forwarded-for")
        if forwarded:
            return forwarded.split(",")[0].strip()
        
        real_ip = request.headers.get("x-real-ip")
        if real_ip:
            return real_ip
        
        if request.client:
            return request.client.host
        
        return "unknown"


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    def __init__(
        self,
        app,
        logger: Optional[logging.Logger] = None,
        log_request_body: bool = False,
        log_response_body: bool = False,
        exclude_paths: Optional[list] = None
    ):
        super().__init__(app)
        self.request_logger = RequestResponseLogger(
            logger=logger,
            log_request_body=log_request_body,
            log_response_body=log_response_body,
            exclude_paths=exclude_paths
        )

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        request_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        start_time = time.time()

        request.state.request_id = request_id

        body = None
        if self.request_logger.log_request_body:
            body = await request.body()

        self.request_logger.log_request(request, request_id, body)

        response = await call_next(request)

        duration_ms = (time.time() - start_time) * 1000

        response.headers["x-request-id"] = request_id

        self.request_logger.log_response(
            request, response, request_id, duration_ms
        )

        return response


def get_request_id(request: Request) -> str:
    return getattr(request.state, "request_id", str(uuid.uuid4()))


def log_operation(operation_name: str, logger: Optional[logging.Logger] = None):
    def decorator(func: Callable):
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            log = logger or get_logger(func.__module__)
            start_time = time.time()
            
            log.info(f"Starting operation: {operation_name}")
            
            try:
                result = await func(*args, **kwargs)
                duration_ms = (time.time() - start_time) * 1000
                log.info(
                    f"Completed operation: {operation_name}",
                    extra={"duration_ms": round(duration_ms, 2)}
                )
                return result
            except Exception as e:
                duration_ms = (time.time() - start_time) * 1000
                log.error(
                    f"Failed operation: {operation_name}",
                    extra={
                        "duration_ms": round(duration_ms, 2),
                        "error": str(e)
                    },
                    exc_info=True
                )
                raise

        @wraps(func)
        def sync_wrapper(*args, **kwargs):
            log = logger or get_logger(func.__module__)
            start_time = time.time()
            
            log.info(f"Starting operation: {operation_name}")
            
            try:
                result = func(*args, **kwargs)
                duration_ms = (time.time() - start_time) * 1000
                log.info(
                    f"Completed operation: {operation_name}",
                    extra={"duration_ms": round(duration_ms, 2)}
                )
                return result
            except Exception as e:
                duration_ms = (time.time() - start_time) * 1000
                log.error(
                    f"Failed operation: {operation_name}",
                    extra={
                        "duration_ms": round(duration_ms, 2),
                        "error": str(e)
                    },
                    exc_info=True
                )
                raise

        import asyncio
        if asyncio.iscoroutinefunction(func):
            return async_wrapper
        return sync_wrapper

    return decorator
