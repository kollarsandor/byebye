from datetime import datetime
from typing import Optional, List, Dict, Any, Literal
from pydantic import BaseModel, Field, field_validator, model_validator

from app.utils.validators import validate_json_field, JSONValidationError


class MatchCondition(BaseModel):
    field: str
    operator: Literal["equals", "contains", "starts_with", "ends_with", "regex", "gt", "lt", "gte", "lte", "exists", "not_exists"]
    value: Any
    gate: Literal["AND", "OR"] = "AND"


class EnrichmentField(BaseModel):
    name: str
    description: str
    type: Literal["string", "number", "boolean", "array", "object"] = "string"


class FindAllRunCreate(BaseModel):
    objective: str = Field(..., min_length=10)
    entity_type: str = Field(..., min_length=2)
    match_conditions: List[MatchCondition] = Field(default_factory=list)
    enrichment_schema: Dict[str, EnrichmentField] = Field(default_factory=dict)
    exclude_list: List[str] = Field(default_factory=list, max_length=1000)
    match_limit: int = Field(default=100, ge=1, le=10000)
    processor: Literal["lite", "base", "core", "pro", "ultra", "preview"] = "base"

    @field_validator('match_conditions', mode='after')
    @classmethod
    def validate_match_conditions_size(cls, v: List[MatchCondition]) -> List[MatchCondition]:
        data = [item.model_dump() for item in v]
        try:
            validate_json_field(data, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v

    @field_validator('enrichment_schema', mode='after')
    @classmethod
    def validate_enrichment_schema_size(cls, v: Dict[str, EnrichmentField]) -> Dict[str, EnrichmentField]:
        data = {k: item.model_dump() for k, item in v.items()}
        try:
            validate_json_field(data, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v

    @field_validator('exclude_list', mode='after')
    @classmethod
    def validate_exclude_list_size(cls, v: List[str]) -> List[str]:
        try:
            validate_json_field(v, max_size_bytes=1048576, max_depth=10)
        except JSONValidationError as e:
            raise ValueError(str(e))
        return v


class CandidateResponse(BaseModel):
    candidate_id: str
    name: str
    url: str
    match_status: str
    output: Dict[str, Any]
    basis: Dict[str, Any]
    enrichment: Dict[str, Any]
    condition_results: Dict[str, Any]
    processed_at: Optional[datetime]
    enriched_at: Optional[datetime]
    
    class Config:
        from_attributes = True


class FindAllMetrics(BaseModel):
    generated_count: int
    matched_count: int
    unmatched_count: int
    enriched_count: int


class FindAllRunResponse(BaseModel):
    findall_id: str
    status: str
    objective: str
    entity_type: str
    match_conditions: List[Dict[str, Any]]
    match_limit: int
    processor: str
    metrics: FindAllMetrics
    termination_reason: Optional[str]
    error_message: Optional[str]
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    candidates: List[CandidateResponse] = Field(default_factory=list)
    
    class Config:
        from_attributes = True


class FindAllIngestRequest(BaseModel):
    prompt: str = Field(..., min_length=20)
    context: Optional[str] = None


class FindAllIngestResponse(BaseModel):
    objective: str
    entity_type: str
    match_conditions: List[MatchCondition]
    enrichment_schema: Dict[str, EnrichmentField]
    suggested_processor: str


class FindAllExtendRequest(BaseModel):
    additional_limit: int = Field(..., ge=1, le=10000)


class FindAllRunListResponse(BaseModel):
    runs: List[FindAllRunResponse]
    total: int
    limit: int
    offset: int
    has_more: bool


class CancelRunResponse(BaseModel):
    findall_id: str
    status: str
    message: str
