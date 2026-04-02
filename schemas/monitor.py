from datetime import datetime
from typing import Optional, List, Dict, Any, Literal
from pydantic import BaseModel, Field, HttpUrl, field_validator

from app.utils.validators import validate_json_field, JSONValidationError


class WebhookConfig(BaseModel):
    url: str
    secret: Optional[str] = None
    headers: Dict[str, str] = Field(default_factory=dict)

    @field_validator('headers', mode='after')
    @classmethod
    def validate_headers_size(cls, v: Dict[str, str]) -> Dict[str, str]:
        try:
            validate_json_field(v, max_size_bytes=65536, max_depth=5)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v


class MonitorFilters(BaseModel):
    include_domains: Optional[List[str]] = None
    exclude_domains: Optional[List[str]] = None
    date_range: Optional[str] = None
    content_type: Optional[str] = None

    @field_validator('include_domains', 'exclude_domains', mode='after')
    @classmethod
    def validate_domain_lists_size(cls, v: Optional[List[str]]) -> Optional[List[str]]:
        if v is not None:
            try:
                validate_json_field(v, max_size_bytes=65536, max_depth=5)
            except JSONValidationError as e:
                raise ValueError(str(e))
        return v


class MonitorCreate(BaseModel):
    query: str = Field(..., min_length=5)
    cadence: Literal["hourly", "daily", "weekly"] = "daily"
    filters: Optional[MonitorFilters] = None
    webhook: Optional[WebhookConfig] = None
    max_results: int = Field(default=10, ge=1, le=100)

    @field_validator('filters', mode='after')
    @classmethod
    def validate_filters_size(cls, v: Optional[MonitorFilters]) -> Optional[MonitorFilters]:
        if v is not None:
            try:
                validate_json_field(v.model_dump(), max_size_bytes=1048576, max_depth=10)
            except JSONValidationError as e:
                raise ValueError(str(e))
        return v


class MonitorUpdate(BaseModel):
    query: Optional[str] = Field(None, min_length=5)
    cadence: Optional[Literal["hourly", "daily", "weekly"]] = None
    filters: Optional[MonitorFilters] = None
    webhook: Optional[WebhookConfig] = None
    status: Optional[Literal["active", "paused"]] = None
    max_results: Optional[int] = Field(default=None, ge=1, le=100)

    @field_validator('filters', mode='after')
    @classmethod
    def validate_filters_size(cls, v: Optional[MonitorFilters]) -> Optional[MonitorFilters]:
        if v is not None:
            try:
                validate_json_field(v.model_dump(), max_size_bytes=1048576, max_depth=10)
            except JSONValidationError as e:
                raise ValueError(str(e))
        return v


class MonitorResponse(BaseModel):
    monitor_id: str
    status: str
    query: str
    cadence: str
    filters: Optional[MonitorFilters] = None
    webhook_url: Optional[str]
    last_run_at: Optional[datetime]
    next_run_at: Optional[datetime]
    run_count: int
    event_count: int
    error_count: int
    max_results: int
    created_at: datetime
    
    class Config:
        from_attributes = True


class DiffItem(BaseModel):
    type: Literal["added", "removed", "changed"]
    field: str
    old_value: Optional[Any] = None
    new_value: Optional[Any] = None


class MonitorEventResponse(BaseModel):
    event_id: str
    event_type: str
    diff: List[DiffItem]
    webhook_status: Optional[str]
    created_at: datetime
    
    class Config:
        from_attributes = True


class SSEEvent(BaseModel):
    id: str
    event: str
    data: Dict[str, Any]
    retry: Optional[int] = None

    @field_validator('data', mode='after')
    @classmethod
    def validate_data_size(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        try:
            validate_json_field(v, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v
