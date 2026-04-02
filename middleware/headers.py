from typing import Callable
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response, JSONResponse

from app.config import settings


class HeaderValidationMiddleware(BaseHTTPMiddleware):
    def __init__(self, app):
        super().__init__(app)
        
        self.beta_required_endpoints = {
            "/v1beta/search": settings.beta_header_search_extract,
            "/v1beta/extract": settings.beta_header_search_extract,
        }
        
        self.versioned_endpoints = [
            "/v1beta/findall",
            "/v1beta/tasks",
            "/v1beta/monitor",
        ]
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        path = request.url.path
        
        if path.startswith("/docs") or path.startswith("/openapi") or path == "/health":
            return await call_next(request)
        
        for endpoint, required_value in self.beta_required_endpoints.items():
            if path.startswith(endpoint):
                beta_header = request.headers.get("parallel-beta")
                
                if not beta_header:
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "missing_beta_header",
                            "message": f"The 'parallel-beta' header is required for this endpoint",
                            "required_value": required_value,
                            "endpoint": endpoint
                        }
                    )
                
                if beta_header != required_value:
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "invalid_beta_header",
                            "message": f"Invalid 'parallel-beta' header value",
                            "required_value": required_value,
                            "provided_value": beta_header
                        }
                    )
                
                break
        
        is_versioned = False
        for endpoint in self.versioned_endpoints:
            if path.startswith(endpoint):
                is_versioned = True
                break
        
        if is_versioned and not path.startswith("/v1beta/"):
            return JSONResponse(
                status_code=404,
                content={
                    "error": "endpoint_not_found",
                    "message": "The requested endpoint does not exist. Please use the /v1beta/ prefix.",
                    "path": path
                }
            )
        
        response = await call_next(request)
        
        response.headers["X-API-Version"] = "v1beta"
        response.headers["X-Powered-By"] = "Parallel Web Systems"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; img-src 'self' data: https:; font-src 'self' data: https://fonts.gstatic.com; connect-src 'self' https:; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        response.headers["Permissions-Policy"] = "geolocation=(), microphone=(), camera=()"
        
        return response
