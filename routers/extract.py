from fastapi import APIRouter, Depends, HTTPException, status, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.auth import get_current_user
from app.models.user import User
from app.services.extract import ExtractService
from app.schemas.extract import ExtractRequest, ExtractResponse
from app.config import settings


router = APIRouter(prefix="/v1beta/extract", tags=["Extract API"])


@router.post("", response_model=ExtractResponse)
async def extract(
    request: ExtractRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    parallel_beta: str = Header(..., alias="parallel-beta")
) -> ExtractResponse:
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
    
    if not request.url and not request.html:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Either 'url' or 'html' must be provided"
        )
    
    service = ExtractService()
    
    try:
        response = await service.extract(request)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Failed to extract content: {str(e)}"
        )
    
    return response
