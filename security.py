import re
import json
import asyncio
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
from dataclasses import dataclass, field, asdict
from enum import Enum


class PasswordPolicyError(Exception):
    def __init__(self, errors: list):
        self.errors = errors
        super().__init__("; ".join(errors))


class PasswordPolicy:
    MIN_LENGTH = 8
    REQUIRE_UPPERCASE = True
    REQUIRE_LOWERCASE = True
    REQUIRE_DIGIT = True
    REQUIRE_SPECIAL = True
    SPECIAL_CHARS = r"!@#$%^&*()_+\-=\[\]{};':\"\\|,.<>\/?~`"

    @classmethod
    def validate(cls, password: str) -> bool:
        errors = cls.get_validation_errors(password)
        if errors:
            raise PasswordPolicyError(errors)
        return True

    @classmethod
    def get_validation_errors(cls, password: str) -> list:
        errors = []
        
        if len(password) < cls.MIN_LENGTH:
            errors.append(f"Password must be at least {cls.MIN_LENGTH} characters long")
        
        if cls.REQUIRE_UPPERCASE and not re.search(r"[A-Z]", password):
            errors.append("Password must contain at least one uppercase letter")
        
        if cls.REQUIRE_LOWERCASE and not re.search(r"[a-z]", password):
            errors.append("Password must contain at least one lowercase letter")
        
        if cls.REQUIRE_DIGIT and not re.search(r"\d", password):
            errors.append("Password must contain at least one digit")
        
        if cls.REQUIRE_SPECIAL and not re.search(f"[{re.escape(cls.SPECIAL_CHARS)}]", password):
            errors.append("Password must contain at least one special character")
        
        return errors

    @classmethod
    def is_valid(cls, password: str) -> bool:
        return len(cls.get_validation_errors(password)) == 0


class AccountLockout:
    MAX_ATTEMPTS = 5
    LOCKOUT_DURATION_MINUTES = 15
    
    _failed_attempts: Dict[str, list] = {}
    _lockouts: Dict[str, datetime] = {}
    _lock = asyncio.Lock()

    @classmethod
    async def record_failed_attempt(cls, identifier: str) -> None:
        async with cls._lock:
            now = datetime.utcnow()
            
            if identifier not in cls._failed_attempts:
                cls._failed_attempts[identifier] = []
            
            cls._failed_attempts[identifier].append(now)
            
            window_start = now - timedelta(minutes=cls.LOCKOUT_DURATION_MINUTES)
            cls._failed_attempts[identifier] = [
                attempt for attempt in cls._failed_attempts[identifier]
                if attempt > window_start
            ]
            
            if len(cls._failed_attempts[identifier]) >= cls.MAX_ATTEMPTS:
                cls._lockouts[identifier] = now + timedelta(minutes=cls.LOCKOUT_DURATION_MINUTES)
                cls._failed_attempts[identifier] = []

    @classmethod
    async def is_locked(cls, identifier: str) -> bool:
        async with cls._lock:
            if identifier in cls._lockouts:
                if datetime.utcnow() < cls._lockouts[identifier]:
                    return True
                else:
                    del cls._lockouts[identifier]
            return False

    @classmethod
    async def get_lockout_remaining(cls, identifier: str) -> Optional[int]:
        async with cls._lock:
            if identifier in cls._lockouts:
                remaining = cls._lockouts[identifier] - datetime.utcnow()
                if remaining.total_seconds() > 0:
                    return int(remaining.total_seconds())
                else:
                    del cls._lockouts[identifier]
            return None

    @classmethod
    async def clear_failed_attempts(cls, identifier: str) -> None:
        async with cls._lock:
            if identifier in cls._failed_attempts:
                del cls._failed_attempts[identifier]
            if identifier in cls._lockouts:
                del cls._lockouts[identifier]

    @classmethod
    async def get_attempts_count(cls, identifier: str) -> int:
        async with cls._lock:
            now = datetime.utcnow()
            window_start = now - timedelta(minutes=cls.LOCKOUT_DURATION_MINUTES)
            
            if identifier not in cls._failed_attempts:
                return 0
            
            cls._failed_attempts[identifier] = [
                attempt for attempt in cls._failed_attempts[identifier]
                if attempt > window_start
            ]
            
            return len(cls._failed_attempts[identifier])


class AuditEventType(str, Enum):
    LOGIN_SUCCESS = "login_success"
    LOGIN_FAILURE = "login_failure"
    LOGOUT = "logout"
    REGISTRATION = "registration"
    PASSWORD_CHANGE = "password_change"
    PASSWORD_RESET_REQUEST = "password_reset_request"
    PASSWORD_RESET_COMPLETE = "password_reset_complete"
    ACCOUNT_LOCKOUT = "account_lockout"
    API_KEY_CREATED = "api_key_created"
    API_KEY_DELETED = "api_key_deleted"
    PERMISSION_DENIED = "permission_denied"
    SUSPICIOUS_ACTIVITY = "suspicious_activity"


@dataclass
class AuditEvent:
    event_type: AuditEventType
    timestamp: datetime
    user_id: Optional[int] = None
    email: Optional[str] = None
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None
    resource: Optional[str] = None
    action: Optional[str] = None
    status: str = "success"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["event_type"] = self.event_type.value
        data["timestamp"] = self.timestamp.isoformat()
        return data

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


class AuditLogger:
    _events: list = []
    _max_events: int = 10000
    _lock = asyncio.Lock()

    @classmethod
    async def log(
        cls,
        event_type: AuditEventType,
        user_id: Optional[int] = None,
        email: Optional[str] = None,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None,
        resource: Optional[str] = None,
        action: Optional[str] = None,
        status: str = "success",
        details: Optional[Dict[str, Any]] = None
    ) -> AuditEvent:
        event = AuditEvent(
            event_type=event_type,
            timestamp=datetime.utcnow(),
            user_id=user_id,
            email=email,
            ip_address=ip_address,
            user_agent=user_agent,
            resource=resource,
            action=action,
            status=status,
            details=details or {}
        )
        
        async with cls._lock:
            cls._events.append(event)
            
            if len(cls._events) > cls._max_events:
                cls._events = cls._events[-cls._max_events:]
        
        import logging
        logger = logging.getLogger("audit")
        logger.info(event.to_json())
        
        return event

    @classmethod
    async def log_login_success(
        cls,
        user_id: int,
        email: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.LOGIN_SUCCESS,
            user_id=user_id,
            email=email,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/login",
            action="login"
        )

    @classmethod
    async def log_login_failure(
        cls,
        email: str,
        reason: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.LOGIN_FAILURE,
            email=email,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/login",
            action="login",
            status="failure",
            details={"reason": reason}
        )

    @classmethod
    async def log_registration(
        cls,
        user_id: int,
        email: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.REGISTRATION,
            user_id=user_id,
            email=email,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/register",
            action="register"
        )

    @classmethod
    async def log_account_lockout(
        cls,
        email: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None,
        lockout_duration_minutes: int = 15
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.ACCOUNT_LOCKOUT,
            email=email,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/login",
            action="lockout",
            status="triggered",
            details={"lockout_duration_minutes": lockout_duration_minutes}
        )

    @classmethod
    async def log_api_key_created(
        cls,
        user_id: int,
        key_id: int,
        key_name: str,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.API_KEY_CREATED,
            user_id=user_id,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/api-keys",
            action="create",
            details={"key_id": key_id, "key_name": key_name}
        )

    @classmethod
    async def log_api_key_deleted(
        cls,
        user_id: int,
        key_id: int,
        ip_address: Optional[str] = None,
        user_agent: Optional[str] = None
    ) -> AuditEvent:
        return await cls.log(
            event_type=AuditEventType.API_KEY_DELETED,
            user_id=user_id,
            ip_address=ip_address,
            user_agent=user_agent,
            resource="/auth/api-keys",
            action="delete",
            details={"key_id": key_id}
        )

    @classmethod
    async def get_events(
        cls,
        user_id: Optional[int] = None,
        event_type: Optional[AuditEventType] = None,
        limit: int = 100
    ) -> list:
        async with cls._lock:
            events = cls._events.copy()
        
        if user_id is not None:
            events = [e for e in events if e.user_id == user_id]
        
        if event_type is not None:
            events = [e for e in events if e.event_type == event_type]
        
        return events[-limit:]
