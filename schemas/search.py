from typing import Optional, List, Literal
from pydantic import BaseModel, Field, field_validator


class SourcePolicy(BaseModel):
    include_domains: List[str] = Field(default_factory=list)
    exclude_domains: List[str] = Field(default_factory=list)

    @field_validator('include_domains', 'exclude_domains')
    @classmethod
    def validate_domain_list_length(cls, v: List[str]) -> List[str]:
        if len(v) > 10:
            raise ValueError('List cannot exceed 10 items')
        return v


class SearchRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=2000)
    mode: Literal["one-shot", "agentic"] = "one-shot"
    source_policy: Optional[SourcePolicy] = None
    max_results: int = Field(default=10, ge=1, le=100)
    include_content: bool = True


class SearchResultSource(BaseModel):
    url: str
    title: str
    domain: str


class SearchResult(BaseModel):
    rank: int
    url: str
    title: str
    domain: str
    snippet: str
    content: Optional[str] = None
    relevance_score: float


class SearchMetadata(BaseModel):
    query: str
    mode: str
    total_results: int
    processing_time_ms: int
    cached: bool = False


class SearchResponse(BaseModel):
    results: List[SearchResult]
    metadata: SearchMetadata
