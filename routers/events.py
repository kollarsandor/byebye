import asyncio
import json
from datetime import datetime
from typing import Optional, AsyncGenerator, Dict, Any, List
from fastapi import APIRouter, Depends, HTTPException, status, Request, Query, Body
from sse_starlette.sse import EventSourceResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.auth import get_current_user, get_optional_user
from app.models.user import User
from app.services.events import (
    EventStore,
    event_store,
    emit_findall_event as _emit_findall_event,
    emit_task_event as _emit_task_event,
    emit_monitor_event as _emit_monitor_event
)


router = APIRouter(prefix="/v1beta", tags=["Events"])


@router.get("/events/stream")
async def stream_events(
    request: Request,
    last_event_id: Optional[str] = Query(None, alias="last_event_id"),
    event_types: Optional[str] = Query(None, description="Comma-separated list of event types to filter"),
    current_user: Optional[User] = Depends(get_optional_user)
) -> EventSourceResponse:
    user_id = int(current_user.id) if current_user else None  # type: ignore[arg-type]

    type_filter = None
    if event_types:
        type_filter = [t.strip() for t in event_types.split(",") if t.strip()]

    async def event_generator() -> AsyncGenerator[Dict[str, Any], None]:
        if last_event_id:
            missed_events = await event_store.get_events_since(user_id, last_event_id, type_filter)
            for event in missed_events:
                yield {
                    "id": event["id"],
                    "event": event["type"],
                    "data": json.dumps(event["data"]),
                    "retry": 5000
                }

        try:
            async for event in event_store.subscribe(user_id, type_filter):
                if await request.is_disconnected():
                    break

                yield {
                    "id": event["id"],
                    "event": event["type"],
                    "data": json.dumps(event["data"]),
                    "retry": 5000
                }
        except asyncio.CancelledError:
            pass

    return EventSourceResponse(event_generator())


@router.get("/events")
async def get_events(
    current_user: User = Depends(get_current_user),
    limit: int = Query(50, ge=1, le=500, description="Maximum number of events to return"),
    offset: int = Query(0, ge=0, description="Number of events to skip"),
    event_types: Optional[str] = Query(None, description="Comma-separated list of event types to filter"),
    since: Optional[str] = Query(None, description="Return events since this event ID")
) -> Dict[str, Any]:
    type_filter = None
    if event_types:
        type_filter = [t.strip() for t in event_types.split(",") if t.strip()]

    if since:
        events = await event_store.get_events_since(int(current_user.id), since, type_filter, limit)  # type: ignore[arg-type]
        return {
            "events": events,
            "count": len(events),
            "limit": limit,
            "since": since
        }

    events, total = await event_store.get_event_history(int(current_user.id), type_filter, limit, offset)  # type: ignore[arg-type]

    return {
        "events": events,
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": offset + len(events) < total
    }


@router.post("/events/publish")
async def publish_event(
    event_type: str = Body(..., embed=False),
    data: Dict[str, Any] = Body(..., embed=False),
    current_user: User = Depends(get_current_user)
) -> Dict[str, str]:
    if not getattr(current_user, 'is_superuser', False):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only superusers can publish events"
        )

    event_id = await event_store.publish_event(event_type, data)

    return {"event_id": event_id, "status": "published"}


@router.delete("/events")
async def clear_event_history(
    current_user: User = Depends(get_current_user)
) -> Dict[str, str]:
    success = await event_store.delete_event_history(int(current_user.id))  # type: ignore[arg-type]
    if success:
        return {"status": "cleared", "message": "Event history cleared successfully"}
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to clear event history"
    )


async def emit_findall_event(
    user_id: int,
    findall_id: str,
    event_type: str,
    candidate_data: Optional[Dict[str, Any]] = None
) -> str:
    return await _emit_findall_event(user_id, findall_id, event_type, candidate_data)


async def emit_task_event(
    user_id: int,
    task_id: str,
    event_type: str,
    task_data: Optional[Dict[str, Any]] = None
) -> str:
    return await _emit_task_event(user_id, task_id, event_type, task_data)


async def emit_monitor_event(
    user_id: int,
    monitor_id: str,
    event_type: str,
    event_data: Optional[Dict[str, Any]] = None
) -> str:
    return await _emit_monitor_event(user_id, monitor_id, event_type, event_data)
