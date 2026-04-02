from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from pydantic import BaseModel

from app.database import get_db
from app.auth import get_current_user
from app.models.user import User
from app.services.monitor import MonitorService
from app.schemas.monitor import (
    MonitorCreate,
    MonitorUpdate,
    MonitorResponse,
    MonitorEventResponse,
)


class PaginatedMonitorResponse(BaseModel):
    items: List[MonitorResponse]
    total: int
    limit: int
    offset: int


router = APIRouter(prefix="/v1beta/monitor", tags=["Monitor API"])


@router.post("", response_model=MonitorResponse, status_code=status.HTTP_201_CREATED)
async def create_monitor(
    request: MonitorCreate,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.create_monitor(int(current_user.id), request)  # type: ignore[arg-type]
    return service.format_monitor_response(monitor)


@router.get("", response_model=PaginatedMonitorResponse)
async def list_monitors(
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    status: Optional[str] = Query(default=None),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> PaginatedMonitorResponse:
    service = MonitorService(db)
    monitors, total = await service.list_monitors(
        int(current_user.id),  # type: ignore[arg-type]
        limit=limit,
        offset=offset,
        status_filter=status
    )
    return PaginatedMonitorResponse(
        items=[service.format_monitor_response(m) for m in monitors],
        total=total,
        limit=limit,
        offset=offset
    )


@router.get("/{monitor_id}", response_model=MonitorResponse)
async def get_monitor(
    monitor_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    return service.format_monitor_response(monitor)


@router.patch("/{monitor_id}", response_model=MonitorResponse)
async def update_monitor(
    monitor_id: str,
    request: MonitorUpdate,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    monitor = await service.update_monitor(monitor, request)
    return service.format_monitor_response(monitor)


@router.post("/{monitor_id}/run", response_model=MonitorResponse)
async def trigger_monitor_run(
    monitor_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    await service.execute_monitor(monitor)
    
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    assert monitor is not None
    return service.format_monitor_response(monitor)


@router.get("/{monitor_id}/events", response_model=List[MonitorEventResponse])
async def get_monitor_events(
    monitor_id: str,
    limit: int = 50,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> List[MonitorEventResponse]:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    events = await service.get_monitor_events(int(monitor.id), limit)  # type: ignore[arg-type]
    return [service.format_event_response(e) for e in events]


@router.post("/{monitor_id}/pause", response_model=MonitorResponse)
async def pause_monitor(
    monitor_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    monitor = await service.pause_monitor(monitor)
    return service.format_monitor_response(monitor)


@router.post("/{monitor_id}/resume", response_model=MonitorResponse)
async def resume_monitor(
    monitor_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> MonitorResponse:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    monitor = await service.resume_monitor(monitor)
    return service.format_monitor_response(monitor)


@router.delete("/{monitor_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_monitor(
    monitor_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> None:
    service = MonitorService(db)
    monitor = await service.get_monitor(monitor_id, int(current_user.id))  # type: ignore[arg-type]
    
    if not monitor:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Monitor '{monitor_id}' not found"
        )
    
    await service.delete_monitor(monitor)
