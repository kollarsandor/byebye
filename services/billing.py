import uuid
from typing import Optional, Tuple
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update
import redis.asyncio as redis

from app.config import settings
from app.models.user import User


class BillingService:
    def __init__(self, db: AsyncSession, redis_client: Optional[redis.Redis] = None):
        self.db = db
        self.redis = redis_client
        self.reservation_ttl = settings.billing_reservation_ttl
        self.cache_ttl = settings.cache_ttl
        self.max_credits_limit = settings.max_credits_limit
    
    async def get_user_balance(self, user_id: int) -> float:
        if self.redis:
            cached_balance = await self.redis.get(f"user:balance:{user_id}")
            if cached_balance is not None:
                return float(cached_balance)
        
        result = await self.db.execute(
            select(User.balance).where(User.id == user_id)
        )
        balance = result.scalar_one_or_none()
        
        if balance is None:
            balance = 0.0
        
        if self.redis:
            await self.redis.set(f"user:balance:{user_id}", str(balance), ex=self.cache_ttl)
        
        return float(balance)
    
    async def get_reserved_credits(self, user_id: int) -> float:
        if not self.redis:
            return 0.0
        
        reservations = await self.redis.hgetall(f"user:reservations:{user_id}")  # type: ignore[misc]
        total_reserved = sum(float(v) for v in reservations.values())
        return total_reserved
    
    async def get_available_balance(self, user_id: int) -> float:
        balance = await self.get_user_balance(user_id)
        reserved = await self.get_reserved_credits(user_id)
        return max(0.0, balance - reserved)
    
    async def reserve_credits(
        self,
        user_id: int,
        amount: float,
        operation_id: Optional[str] = None
    ) -> Tuple[bool, str]:
        if operation_id is None:
            operation_id = str(uuid.uuid4())
        
        if not self.redis:
            available = await self.get_available_balance(user_id)
            if available < amount:
                return False, operation_id
            return True, operation_id
        
        lock_key = f"user:reservation_lock:{user_id}"
        reservation_key = f"user:reservations:{user_id}"
        balance_key = f"user:balance:{user_id}"
        
        lock = self.redis.lock(lock_key, timeout=10, blocking_timeout=5)
        acquired = await lock.acquire()
        
        if not acquired:
            return False, operation_id
        
        try:
            result = await self.db.execute(
                select(User.balance).where(User.id == user_id)
            )
            balance = result.scalar_one_or_none() or 0.0
            
            reservations = await self.redis.hgetall(reservation_key)  # type: ignore[misc]
            total_reserved = sum(float(v) for v in reservations.values())
            
            available = float(balance) - total_reserved
            
            if available < amount:
                return False, operation_id
            
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.hset(reservation_key, operation_id, str(amount))  # type: ignore[misc]
                pipe.expire(reservation_key, self.reservation_ttl)
                pipe.set(balance_key, str(balance), ex=self.cache_ttl)
                await pipe.execute()
            
            return True, operation_id
        finally:
            await lock.release()
    
    async def commit_reservation(
        self,
        user_id: int,
        operation_id: str,
        actual_amount: Optional[float] = None
    ) -> bool:
        if self.redis:
            reserved_amount = await self.redis.hget(  # type: ignore[misc]
                f"user:reservations:{user_id}",
                operation_id
            )
            
            if reserved_amount is None:
                return False
            
            amount_to_deduct = actual_amount if actual_amount is not None else float(reserved_amount)
        else:
            amount_to_deduct = actual_amount or 0.0
        
        await self.db.execute(
            update(User)
            .where(User.id == user_id)
            .values(balance=User.balance - amount_to_deduct)
        )
        await self.db.commit()
        
        if self.redis:
            await self.redis.hdel(f"user:reservations:{user_id}", operation_id)  # type: ignore[misc]
            await self.redis.delete(f"user:balance:{user_id}")
        
        return True
    
    async def release_reservation(self, user_id: int, operation_id: str) -> bool:
        if not self.redis:
            return True
        
        result = await self.redis.hdel(f"user:reservations:{user_id}", operation_id)  # type: ignore[misc]
        return result > 0
    
    async def add_credits(self, user_id: int, amount: float) -> float:
        if amount <= 0:
            raise ValueError("Amount must be positive")
        
        if amount > self.max_credits_limit:
            raise ValueError(f"Amount exceeds maximum limit of {self.max_credits_limit}")
        
        result = await self.db.execute(
            select(User).where(User.id == user_id)
        )
        user = result.scalar_one_or_none()
        
        if user is None:
            raise ValueError(f"User {user_id} not found")
        
        new_balance = float(user.balance) + amount  # type: ignore[arg-type]
        
        if new_balance > self.max_credits_limit:
            raise ValueError(f"New balance would exceed maximum limit of {self.max_credits_limit}")
        
        user.balance = new_balance  # type: ignore[assignment]
        await self.db.commit()
        
        if self.redis:
            await self.redis.set(f"user:balance:{user_id}", str(new_balance), ex=self.cache_ttl)
        
        return float(new_balance)
    
    async def deduct_credits(self, user_id: int, amount: float) -> Tuple[bool, float]:
        current_balance = await self.get_user_balance(user_id)
        
        if current_balance < amount:
            return False, current_balance
        
        await self.db.execute(
            update(User)
            .where(User.id == user_id)
            .values(balance=User.balance - amount)
        )
        await self.db.commit()
        
        new_balance = current_balance - amount
        
        if self.redis:
            await self.redis.set(f"user:balance:{user_id}", str(new_balance), ex=self.cache_ttl)
        
        return True, new_balance
