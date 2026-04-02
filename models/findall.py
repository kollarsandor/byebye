from datetime import datetime, timezone
from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, Text, JSON, CheckConstraint
from sqlalchemy.orm import relationship

from app.database import Base
from app.models.base import TimeStampMixin


class FindAllRun(Base, TimeStampMixin):
    __tablename__ = "findall_runs"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(match_conditions) <= 1048576",
            name="ck_findall_runs_match_conditions_size"
        ),
        CheckConstraint(
            "pg_column_size(enrichment_schema) <= 1048576",
            name="ck_findall_runs_enrichment_schema_size"
        ),
        CheckConstraint(
            "pg_column_size(exclude_list) <= 1048576",
            name="ck_findall_runs_exclude_list_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    findall_id = Column(String(64), unique=True, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    
    status = Column(String(50), default="queued", nullable=False)
    objective = Column(Text, nullable=False)
    entity_type = Column(String(100), nullable=False)
    
    match_conditions = Column(JSON, default=list)
    enrichment_schema = Column(JSON, default=dict)
    exclude_list = Column(JSON, default=list)
    
    match_limit = Column(Integer, default=100)
    processor = Column(String(50), default="base")
    
    generated_count = Column(Integer, default=0)
    matched_count = Column(Integer, default=0)
    unmatched_count = Column(Integer, default=0)
    enriched_count = Column(Integer, default=0)
    
    termination_reason = Column(String(100), nullable=True)
    error_message = Column(Text, nullable=True)
    
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    
    user = relationship("User", back_populates="findall_runs")
    candidates = relationship("Candidate", back_populates="findall_run", cascade="all, delete-orphan")


class Candidate(Base, TimeStampMixin):
    __tablename__ = "candidates"
    __table_args__ = (
        CheckConstraint(
            "pg_column_size(output) <= 1048576",
            name="ck_candidates_output_size"
        ),
        CheckConstraint(
            "pg_column_size(basis) <= 1048576",
            name="ck_candidates_basis_size"
        ),
        CheckConstraint(
            "pg_column_size(enrichment) <= 1048576",
            name="ck_candidates_enrichment_size"
        ),
        CheckConstraint(
            "pg_column_size(condition_results) <= 1048576",
            name="ck_candidates_condition_results_size"
        ),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    candidate_id = Column(String(64), unique=True, index=True, nullable=False)
    findall_run_id = Column(Integer, ForeignKey("findall_runs.id"), nullable=False)
    
    name = Column(String(500), nullable=False)
    url = Column(Text, nullable=False)
    
    match_status = Column(String(50), default="generated", nullable=False)
    
    output = Column(JSON, default=dict)
    basis = Column(JSON, default=dict)
    enrichment = Column(JSON, default=dict)
    
    condition_results = Column(JSON, default=dict)
    
    processed_at = Column(DateTime(timezone=True), nullable=True)
    enriched_at = Column(DateTime(timezone=True), nullable=True)
    
    findall_run = relationship("FindAllRun", back_populates="candidates")
