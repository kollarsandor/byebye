from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum as PyEnum
from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, Text, Numeric, Enum, CheckConstraint
from sqlalchemy.orm import relationship

from app.database import Base
from app.models.base import TimeStampMixin


class UserTier(str, PyEnum):
    FREE = "free"
    PRO = "pro"
    ENTERPRISE = "enterprise"


class User(Base, TimeStampMixin):
    __tablename__ = "users"
    __table_args__ = (
        CheckConstraint("tier IN ('free', 'pro', 'enterprise')", name="check_user_tier"),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    email = Column(String(255), unique=True, index=True, nullable=False)
    hashed_password = Column(String(255), nullable=False)
    full_name = Column(String(255), nullable=True)
    is_active = Column(Boolean, default=True)
    is_superuser = Column(Boolean, default=False)
    balance = Column(Numeric(12, 4), default=Decimal("1000.0000"))
    tier = Column(Enum(UserTier, values_callable=lambda x: [e.value for e in x], native_enum=False), default=UserTier.FREE)
    
    api_keys = relationship("APIKey", back_populates="user", cascade="all, delete-orphan")
    findall_runs = relationship("FindAllRun", back_populates="user", cascade="all, delete-orphan")
    tasks = relationship("Task", back_populates="user", cascade="all, delete-orphan")
    task_groups = relationship("TaskGroup", back_populates="user", cascade="all, delete-orphan")
    monitors = relationship("Monitor", back_populates="user", cascade="all, delete-orphan")


class APIKey(Base, TimeStampMixin):
    __tablename__ = "api_keys"
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    name = Column(String(255), nullable=False)
    key_hash = Column(String(64), unique=True, index=True, nullable=False)
    key_prefix = Column(String(10), nullable=False)
    is_active = Column(Boolean, default=True)
    expires_at = Column(DateTime(timezone=True), nullable=True)
    last_used_at = Column(DateTime(timezone=True), nullable=True)
    scopes = Column(Text, default="*")
    
    user = relationship("User", back_populates="api_keys")
