from fastapi import APIRouter, Depends, HTTPException, status, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.auth import get_current_user
from app.models.user import User
from app.services.search import SearchService
from app.schemas.search import SearchRequest, SearchResponse
from app.config import settings


router = APIRouter(prefix="/v1beta/search", tags=["Search API"])


@router.post("", response_model=SearchResponse)
async def search(
    request: SearchRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    parallel_beta: str = Header(..., alias="parallel-beta")
) -> SearchResponse:
    if parallel_beta != settings.beta_header_search_extract:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "error": "invalid_beta_header",
                "message": "Invalid 'parallel-beta' header value",
                "required_value": settings.beta_header_search_extract,
                "provided_value": parallel_beta
            }
        )
    
    if request.source_policy:
        if len(request.source_policy.include_domains) > 10:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Maximum 10 include_domains allowed"
            )
        if len(request.source_policy.exclude_domains) > 10:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Maximum 10 exclude_domains allowed"
            )
    
    service = SearchService()
    response = await service.search(request)
    
    return response
