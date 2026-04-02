from datetime import datetime
from typing import Optional, List, Dict, Any, Literal, Union
from pydantic import BaseModel, Field, field_validator

from app.utils.validators import validate_json_field, JSONValidationError


class Citation(BaseModel):
    url: str
    excerpts: List[str]


class FieldBasis(BaseModel):
    field: str
    citations: List[Citation]
    reasoning: str
    confidence: Literal["high", "medium", "low"]


class MCPServerConfig(BaseModel):
    url: str
    name: str
    tools: Optional[List[str]] = None


class TaskSpec(BaseModel):
    input_schema: Optional[Dict[str, Any]] = None
    output_schema: Optional[Union[Dict[str, Any], Literal["auto", "text"]]] = None
    mode: Literal["schema", "auto", "text"] = "schema"

    @field_validator('input_schema', mode='after')
    @classmethod
    def validate_input_schema_size(cls, v: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if v is not None:
            try:
                validate_json_field(v, max_size_bytes=1048576, max_depth=10)
            except JSONValidationError as e:
                raise ValueError(str(e))
        return v

    @field_validator('output_schema', mode='after')
    @classmethod
    def validate_output_schema_size(cls, v: Optional[Union[Dict[str, Any], str]]) -> Optional[Union[Dict[str, Any], str]]:
        if v is not None and isinstance(v, dict):
            try:
                validate_json_field(v, max_size_bytes=1048576, max_depth=10)
            except JSONValidationError as e:
                raise ValueError(str(e))
        return v


class TaskCreate(BaseModel):
    input_data: Dict[str, Any]
    spec: Optional[TaskSpec] = None
    processor: Literal["lite", "lite-fast", "base", "core", "pro", "ultra", "preview"] = "base"
    mcp_servers: List[MCPServerConfig] = Field(default_factory=list)
    field_basis_enabled: bool = True

    @field_validator('input_data', mode='after')
    @classmethod
    def validate_input_data_size(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        try:
            validate_json_field(v, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v

    @field_validator('mcp_servers', mode='after')
    @classmethod
    def validate_mcp_servers_size(cls, v: List[MCPServerConfig]) -> List[MCPServerConfig]:
        data = [item.model_dump() for item in v]
        try:
            validate_json_field(data, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v


class TaskResponse(BaseModel):
    task_id: str
    status: str
    processor: str
    mode: str
    input_data: Dict[str, Any]
    output: Optional[Dict[str, Any]]
    output_text: Optional[str]
    field_basis: Dict[str, FieldBasis] = Field(default_factory=dict)
    error_message: Optional[str]
    credits_used: float
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    
    class Config:
        from_attributes = True


class TaskGroupCreate(BaseModel):
    input_list: List[Dict[str, Any]] = Field(..., min_length=1, max_length=1000)
    default_spec: TaskSpec
    processor: Literal["lite", "lite-fast", "base", "core", "pro", "ultra", "preview"] = "base"

    @field_validator('input_list', mode='after')
    @classmethod
    def validate_input_list_size(cls, v: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        try:
            validate_json_field(v, max_size_bytes=10485760, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v


class TaskGroupStats(BaseModel):
    total_count: int
    pending_count: int
    running_count: int
    completed_count: int
    failed_count: int


class TaskGroupResponse(BaseModel):
    group_id: str
    status: str
    stats: TaskGroupStats
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    
    class Config:
        from_attributes = True
