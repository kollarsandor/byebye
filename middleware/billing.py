import uuid
from typing import Optional, Callable
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response, JSONResponse
import redis.asyncio as redis

from app.config import settings


class CreditReservation:
    def __init__(self, redis_client: redis.Redis, reservation_ttl: int = None):
        self.redis = redis_client
        self.reservation_ttl = reservation_ttl or settings.billing_reservation_ttl
    
    async def get_user_balance(self, user_id: int) -> float:
        balance = await self.redis.get(f"user:balance:{user_id}")
        if balance is None:
            await self.redis.set(f"user:balance:{user_id}", "1000.0")
            return 1000.0
        return float(balance)
    
    async def get_reserved_credits(self, user_id: int) -> float:
        reservations = await self.redis.hgetall(f"user:reservations:{user_id}")
        total_reserved = sum(float(v) for v in reservations.values())
        return total_reserved
    
    async def get_available_balance(self, user_id: int) -> float:
        balance = await self.get_user_balance(user_id)
        reserved = await self.get_reserved_credits(user_id)
        return balance - reserved
    
    async def reserve_credits(self, user_id: int, amount: float, operation_id: str = None) -> tuple[bool, str]:
        if operation_id is None:
            operation_id = str(uuid.uuid4())
        
        available = await self.get_available_balance(user_id)
        
        if available < amount:
            return False, operation_id
        
        await self.redis.hset(f"user:reservations:{user_id}", operation_id, str(amount))
        await self.redis.expire(f"user:reservations:{user_id}", self.reservation_ttl)
        
        return True, operation_id
    
    async def commit_reservation(self, user_id: int, operation_id: str, actual_amount: Optional[float] = None) -> bool:
        reserved_amount = await self.redis.hget(f"user:reservations:{user_id}", operation_id)
        
        if reserved_amount is None:
            return False
        
        amount_to_deduct = actual_amount if actual_amount is not None else float(reserved_amount)
        
        current_balance = await self.get_user_balance(user_id)
        new_balance = current_balance - amount_to_deduct
        
        await self.redis.set(f"user:balance:{user_id}", str(new_balance))
        await self.redis.hdel(f"user:reservations:{user_id}", operation_id)
        
        return True
    
    async def release_reservation(self, user_id: int, operation_id: str) -> bool:
        result = await self.redis.hdel(f"user:reservations:{user_id}", operation_id)
        return result > 0
    
    async def add_credits(self, user_id: int, amount: float) -> float:
        current_balance = await self.get_user_balance(user_id)
        new_balance = current_balance + amount
        await self.redis.set(f"user:balance:{user_id}", str(new_balance))
        return new_balance


class BillingMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, redis_url: str = None):
        super().__init__(app)
        self.redis_url = redis_url or settings.redis_url
        self.redis_client: Optional[redis.Redis] = None
        self.credit_reservation: Optional[CreditReservation] = None
        
        self.endpoint_costs = {
            "POST:/v1beta/search": 1.0,
            "POST:/v1beta/extract": 2.0,
            "POST:/v1beta/findall/runs": 10.0,
            "POST:/v1beta/findall/ingest": 5.0,
            "POST:/v1beta/tasks": 15.0,
            "POST:/v1beta/tasks/groups": 50.0,
            "POST:/v1beta/monitor": 5.0,
        }
        
        self.processor_multipliers = {
            "preview": 0.5,
            "lite": 0.5,
            "lite-fast": 0.5,
            "base": 1.0,
            "core": 1.5,
            "pro": 3.0,
            "ultra": 5.0,
        }
    
    async def get_redis(self) -> redis.Redis:
        if self.redis_client is None:
            self.redis_client = redis.from_url(self.redis_url, decode_responses=True)
            self.credit_reservation = CreditReservation(self.redis_client)
        return self.redis_client
    
    def get_base_cost(self, method: str, path: str) -> float:
        key = f"{method}:{path}"
        
        for endpoint_key, cost in self.endpoint_costs.items():
            endpoint_method, endpoint_path = endpoint_key.split(":", 1)
            if method == endpoint_method and path.startswith(endpoint_path):
                return cost
        
        return 0.0
    
    def get_processor_multiplier(self, request: Request) -> float:
        processor = request.query_params.get("processor", "base")
        return self.processor_multipliers.get(processor, 1.0)
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        exempt_paths = ["/docs", "/openapi", "/health", "/events", "/v1beta/mcp"]
        for exempt in exempt_paths:
            if request.url.path.startswith(exempt):
                return await call_next(request)
        
        if request.method == "GET":
            return await call_next(request)
        
        try:
            await self.get_redis()
        except Exception:
            return await call_next(request)
        
        user_id = request.state.__dict__.get("user_id")
        if user_id is None:
            return await call_next(request)
        
        base_cost = self.get_base_cost(request.method, request.url.path)
        if base_cost == 0:
            return await call_next(request)
        
        multiplier = self.get_processor_multiplier(request)
        estimated_cost = base_cost * multiplier
        
        success, operation_id = await self.credit_reservation.reserve_credits(user_id, estimated_cost)
        
        if not success:
            available = await self.credit_reservation.get_available_balance(user_id)
            return JSONResponse(
                status_code=402,
                content={
                    "error": "insufficient_credits",
                    "message": "Payment required. Insufficient credits for this operation.",
                    "required_credits": estimated_cost,
                    "available_credits": available,
                    "detail": "Credits are reserved for in-flight operations. Available balance may be less than total balance."
                }
            )
        
        request.state.operation_id = operation_id
        request.state.estimated_cost = estimated_cost
        
        try:
            response = await call_next(request)
            
            if response.status_code < 400:
                await self.credit_reservation.commit_reservation(user_id, operation_id, estimated_cost)
            else:
                await self.credit_reservation.release_reservation(user_id, operation_id)
            
            return response
            
        except Exception as e:
            await self.credit_reservation.release_reservation(user_id, operation_id)
            raise e
