from datetime import datetime, timezone
from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, Text, JSON, CheckConstraint
from sqlalchemy.orm import relationship

from app.database import Base
from app.models.base import TimeStampMixin


class Monitor(Base, TimeStampMixin):
    __tablename__ = "monitors"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(filters) <= 1048576",
            name="ck_monitors_filters_size"
        ),
        CheckConstraint(
            "pg_column_size(last_result) <= 1048576",
            name="ck_monitors_last_result_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    monitor_id = Column(String(64), unique=True, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    
    status = Column(String(50), default="active", nullable=False)
    
    query = Column(Text, nullable=False)
    cadence = Column(String(50), default="daily", nullable=False)
    filters = Column(JSON, nullable=True)
    
    webhook_url = Column(Text, nullable=True)
    webhook_secret = Column(String(255), nullable=True)
    
    last_result = Column(JSON, nullable=True)
    last_result_hash = Column(String(64), nullable=True)
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    next_run_at = Column(DateTime(timezone=True), nullable=True)
    
    run_count = Column(Integer, default=0)
    event_count = Column(Integer, default=0)
    error_count = Column(Integer, default=0)
    max_results = Column(Integer, default=10)
    
    user = relationship("User", back_populates="monitors")
    events = relationship("MonitorEvent", back_populates="monitor", cascade="all, delete-orphan")


class MonitorEvent(Base, TimeStampMixin):
    __tablename__ = "monitor_events"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(previous_data) <= 1048576",
            name="ck_monitor_events_previous_data_size"
        ),
        CheckConstraint(
            "pg_column_size(current_data) <= 1048576",
            name="ck_monitor_events_current_data_size"
        ),
        CheckConstraint(
            "pg_column_size(diff) <= 1048576",
            name="ck_monitor_events_diff_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    event_id = Column(String(64), unique=True, index=True, nullable=False)
    monitor_id = Column(Integer, ForeignKey("monitors.id"), nullable=False)
    
    event_type = Column(String(100), nullable=False)
    
    previous_data = Column(JSON, nullable=True)
    current_data = Column(JSON, nullable=True)
    diff = Column(JSON, nullable=True)
    
    webhook_status = Column(String(50), nullable=True)
    webhook_attempts = Column(Integer, default=0)
    webhook_last_attempt_at = Column(DateTime(timezone=True), nullable=True)
    webhook_next_attempt_at = Column(DateTime(timezone=True), nullable=True)
    
    monitor = relationship("Monitor", back_populates="events")
