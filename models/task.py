from datetime import datetime
from sqlalchemy import Column, Integer, String, Boolean, DateTime, Float, ForeignKey, Text, JSON, CheckConstraint
from sqlalchemy.orm import relationship

from app.database import Base
from app.models.base import TimeStampMixin


class Task(Base, TimeStampMixin):
    __tablename__ = "tasks"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(input_data) <= 1048576",
            name="ck_tasks_input_data_size"
        ),
        CheckConstraint(
            "pg_column_size(input_schema) <= 1048576",
            name="ck_tasks_input_schema_size"
        ),
        CheckConstraint(
            "pg_column_size(output_schema) <= 1048576",
            name="ck_tasks_output_schema_size"
        ),
        CheckConstraint(
            "pg_column_size(output) <= 1048576",
            name="ck_tasks_output_size"
        ),
        CheckConstraint(
            "pg_column_size(field_basis) <= 1048576",
            name="ck_tasks_field_basis_size"
        ),
        CheckConstraint(
            "pg_column_size(mcp_servers) <= 1048576",
            name="ck_tasks_mcp_servers_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    task_id = Column(String(64), unique=True, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    group_id = Column(Integer, ForeignKey("task_groups.id"), nullable=True)
    
    status = Column(String(50), default="pending", nullable=False)
    processor = Column(String(50), default="base", nullable=False)
    mode = Column(String(50), default="schema", nullable=False)
    
    input_data = Column(JSON, nullable=False)
    input_schema = Column(JSON, nullable=True)
    output_schema = Column(JSON, nullable=True)
    
    output = Column(JSON, nullable=True)
    output_text = Column(Text, nullable=True)
    field_basis = Column(JSON, default=dict)
    
    mcp_servers = Column(JSON, default=list)
    
    error_message = Column(Text, nullable=True)
    credits_used = Column(Float, default=0.0)
    
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    
    user = relationship("User", back_populates="tasks")
    group = relationship("TaskGroup", back_populates="tasks")


class TaskGroup(Base, TimeStampMixin):
    __tablename__ = "task_groups"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(default_spec) <= 1048576",
            name="ck_task_groups_default_spec_size"
        ),
        CheckConstraint(
            "pg_column_size(input_list) <= 10485760",
            name="ck_task_groups_input_list_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    group_id = Column(String(64), unique=True, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    
    status = Column(String(50), default="pending", nullable=False)
    
    default_spec = Column(JSON, nullable=False)
    input_list = Column(JSON, nullable=False)
    
    total_count = Column(Integer, default=0)
    pending_count = Column(Integer, default=0)
    running_count = Column(Integer, default=0)
    completed_count = Column(Integer, default=0)
    failed_count = Column(Integer, default=0)
    
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    
    user = relationship("User", back_populates="task_groups")
    tasks = relationship("Task", back_populates="group")
