from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, HttpUrl, model_validator


class ExtractRequest(BaseModel):
    url: Optional[str] = None
    html: Optional[str] = None
    objective: Optional[str] = None
    output_format: str = Field(default="markdown")
    include_links: bool = True
    include_images: bool = False

    @model_validator(mode='after')
    def validate_url_or_html(self) -> 'ExtractRequest':
        if self.url is None and self.html is None:
            raise ValueError('Either url or html must be provided')
        if self.url is not None and self.html is not None:
            raise ValueError('Only one of url or html can be provided, not both')
        return self


class ExtractedLink(BaseModel):
    text: str
    url: str


class ExtractedImage(BaseModel):
    alt: str
    src: str


class ExtractMetadata(BaseModel):
    title: Optional[str]
    description: Optional[str]
    canonical_url: Optional[str]
    language: Optional[str]
    word_count: int
    extraction_time_ms: int


class ExtractResponse(BaseModel):
    content: str
    markdown: str
    links: List[ExtractedLink] = Field(default_factory=list)
    images: List[ExtractedImage] = Field(default_factory=list)
    metadata: ExtractMetadata
    guided_extraction: Optional[Dict[str, Any]] = None
