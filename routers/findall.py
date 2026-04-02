import logging
from typing import List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.database import get_db
from app.models.findall import FindAllRun
from app.models.user import User
from app.schemas.findall import (
    CancelRunResponse,
    FindAllExtendRequest,
    FindAllIngestRequest,
    FindAllIngestResponse,
    FindAllRunCreate,
    FindAllRunListResponse,
    FindAllRunResponse,
)
from app.services.findall import FindAllService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1beta/findall", tags=["FindAll API"])


@router.post("/runs", response_model=FindAllRunResponse, status_code=status.HTTP_201_CREATED)
async def create_findall_run(
    request: FindAllRunCreate,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    processor: Optional[str] = Query(None),
    sync: bool = Query(False, description="Execute synchronously instead of in background"),
) -> FindAllRunResponse:
    """
    Create a new FindAll run to search for entities matching specified criteria.
    
    The run can be executed synchronously (blocking) or asynchronously (background).
    Body processor parameter takes precedence over query parameter if both are provided.
    """
    if processor and request.processor == "base":
        request.processor = processor  # type: ignore[assignment]

    service = FindAllService(db)
    run = await service.create_run(int(current_user.id), request)  # type: ignore[arg-type]

    if sync:
        await service.execute_run(run)
        run = await service.get_run_with_candidates(str(run.findall_id))
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve run after execution",
            )
    else:
        findall_id = str(run.findall_id)

        async def execute_in_background() -> None:
            try:
                from app.database import async_session_maker

                if async_session_maker is None:
                    logger.error("async_session_maker is not available")
                    return

                async with async_session_maker() as bg_db:
                    bg_service = FindAllService(bg_db)
                    bg_run = await bg_service.get_run(findall_id)
                    if bg_run:
                        await bg_service.execute_run(bg_run)
                    else:
                        logger.warning(
                            "Background task could not find run with findall_id=%s",
                            findall_id,
                        )
            except Exception as e:
                logger.exception(
                    "Error executing FindAll run %s in background: %s",
                    findall_id,
                    str(e),
                )

        background_tasks.add_task(execute_in_background)

    return service.format_run_response(run)


@router.get("/runs", response_model=FindAllRunListResponse)
async def list_findall_runs(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    limit: int = Query(20, ge=1, le=100, description="Maximum number of runs to return"),
    offset: int = Query(0, ge=0, description="Number of runs to skip"),
    status_filter: Optional[str] = Query(
        None, alias="status", description="Filter by status: queued, running, completed, failed, cancelled"
    ),
    entity_type: Optional[str] = Query(None, description="Filter by entity type"),
    processor: Optional[str] = Query(None, description="Filter by processor"),
) -> FindAllRunListResponse:
    """
    List all FindAll runs for the current user with pagination and optional filtering.
    
    Supports filtering by status, entity type, and processor. Results are ordered
    by creation date (newest first).
    """
    user_id = int(current_user.id)  # type: ignore[arg-type]
    query = select(FindAllRun).where(FindAllRun.user_id == user_id)
    count_query = select(func.count()).select_from(FindAllRun).where(FindAllRun.user_id == user_id)

    if status_filter:
        valid_statuses = ["queued", "running", "completed", "failed", "cancelled"]
        if status_filter not in valid_statuses:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid status filter. Must be one of: {', '.join(valid_statuses)}",
            )
        query = query.where(FindAllRun.status == status_filter)
        count_query = count_query.where(FindAllRun.status == status_filter)

    if entity_type:
        query = query.where(FindAllRun.entity_type == entity_type)
        count_query = count_query.where(FindAllRun.entity_type == entity_type)

    if processor:
        query = query.where(FindAllRun.processor == processor)
        count_query = count_query.where(FindAllRun.processor == processor)

    count_result = await db.execute(count_query)
    total = count_result.scalar() or 0

    query = query.order_by(FindAllRun.created_at.desc()).offset(offset).limit(limit)
    result = await db.execute(query)
    runs = result.scalars().all()

    service = FindAllService(db)
    run_responses: List[FindAllRunResponse] = [service.format_run_response(run) for run in runs]

    return FindAllRunListResponse(
        runs=run_responses,
        total=total,
        limit=limit,
        offset=offset,
        has_more=offset + len(runs) < total,
    )


@router.post("/ingest", response_model=FindAllIngestResponse)
async def ingest_prompt(
    request: FindAllIngestRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> FindAllIngestResponse:
    """
    Ingest a natural language prompt and convert it to structured FindAll parameters.
    
    Parses the prompt to extract objective, entity type, match conditions,
    and suggests an appropriate processor tier.
    """
    service = FindAllService(db)
    result = await service.ingest_prompt(request.prompt, request.context)
    return result


@router.post("/runs/{findall_id}/extend", response_model=FindAllRunResponse)
async def extend_findall_run(
    findall_id: str,
    request: FindAllExtendRequest,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    sync: bool = Query(True, description="Execute synchronously (True) or in background (False)"),
) -> FindAllRunResponse:
    """
    Extend a completed FindAll run by increasing the match limit and continuing the search.
    
    Only completed runs can be extended. The additional_limit specifies how many
    more matches to search for. Supports both synchronous and background execution.
    """
    service = FindAllService(db)
    user_id = int(current_user.id)  # type: ignore[arg-type]
    run = await service.get_run(findall_id, user_id)

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"FindAll run '{findall_id}' not found",
        )

    if str(run.status) != "completed":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Can only extend completed runs",
        )

    if sync:
        run = await service.extend_run(findall_id, user_id, request.additional_limit)
        run = await service.get_run_with_candidates(str(run.findall_id))
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve run after extension",
            )
    else:
        run.status = "running"  # type: ignore[assignment]
        await db.commit()

        async def execute_extend_in_background() -> None:
            try:
                from app.database import async_session_maker

                if async_session_maker is None:
                    logger.error("async_session_maker is not available")
                    return

                async with async_session_maker() as bg_db:
                    bg_service = FindAllService(bg_db)
                    bg_run = await bg_service.get_run(findall_id)
                    if bg_run:
                        await bg_service.extend_run(findall_id, user_id, request.additional_limit)
                    else:
                        logger.warning(
                            "Background extend task could not find run with findall_id=%s",
                            findall_id,
                        )
            except Exception as e:
                logger.exception(
                    "Error extending FindAll run %s in background: %s",
                    findall_id,
                    str(e),
                )

        background_tasks.add_task(execute_extend_in_background)

    return service.format_run_response(run)


@router.get("/runs/{findall_id}", response_model=FindAllRunResponse)
async def get_findall_run(
    findall_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> FindAllRunResponse:
    """
    Retrieve a specific FindAll run by its ID including all candidates.
    
    Returns the full run details with metrics and candidate results.
    Only returns runs owned by the current user.
    """
    service = FindAllService(db)
    run = await service.get_run_with_candidates(findall_id, int(current_user.id))  # type: ignore[arg-type]

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"FindAll run '{findall_id}' not found",
        )

    return service.format_run_response(run)


@router.post("/runs/{findall_id}/cancel", response_model=CancelRunResponse, status_code=status.HTTP_200_OK)
async def cancel_findall_run(
    findall_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> CancelRunResponse:
    """
    Cancel a queued or running FindAll run.
    
    Only runs with status 'queued' or 'running' can be cancelled.
    Returns confirmation of the cancellation with the updated status.
    """
    service = FindAllService(db)
    run = await service.get_run(findall_id)

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"FindAll run '{findall_id}' not found",
        )

    user_id = int(current_user.id)  # type: ignore[arg-type]
    if int(run.user_id) != user_id:  # type: ignore[arg-type]
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You do not have permission to cancel this run",
        )

    if str(run.status) not in ["queued", "running"]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Cannot cancel run with status '{run.status}'. Only queued or running runs can be cancelled.",
        )

    await service.cancel_run(findall_id, user_id)

    return CancelRunResponse(
        findall_id=findall_id,
        status="cancelled",
        message="Run has been cancelled successfully",
    )


@router.get("/runs/{findall_id}/result", response_model=FindAllRunResponse)
async def get_findall_result(
    findall_id: str,
    match_status: Optional[str] = Query(None, description="Filter by match status: matched, unmatched, generated"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> FindAllRunResponse:
    """
    Retrieve the results of a FindAll run with optional candidate filtering.
    
    Allows filtering candidates by their match status without modifying the
    underlying run data. Returns a copy with filtered candidates if filter is applied.
    """
    service = FindAllService(db)
    run = await service.get_run_with_candidates(findall_id, int(current_user.id))  # type: ignore[arg-type]

    if run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"FindAll run '{findall_id}' not found",
        )

    response = service.format_run_response(run)

    if match_status:
        valid_match_statuses = ["matched", "unmatched", "generated"]
        if match_status not in valid_match_statuses:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid match_status. Must be one of: {', '.join(valid_match_statuses)}",
            )
        response.candidates = [c for c in response.candidates if c.match_status == match_status]

    return response
