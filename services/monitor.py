import asyncio
import uuid
import hashlib
import json
import logging
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any, Tuple, cast
from urllib.parse import urlparse
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from app.models.monitor import Monitor, MonitorEvent
from app.schemas.monitor import (
    MonitorCreate,
    MonitorUpdate,
    MonitorResponse,
    MonitorEventResponse,
    MonitorFilters,
    DiffItem,
)
from app.services.search import SearchService
from app.services.webhook import WebhookService
from app.config import Settings, get_settings
from app.utils.diff import DiffEngine, DiffResult, ChangeType

logger = logging.getLogger(__name__)

VALID_CADENCES: set = {"hourly", "daily", "weekly"}


class MonitorService:
    def __init__(
        self,
        db: AsyncSession,
        settings: Optional[Settings] = None
    ) -> None:
        self.db: AsyncSession = db
        self.settings: Settings = settings or get_settings()
        self.search_service: SearchService = SearchService()
        self.diff_engine: DiffEngine = DiffEngine(ignore_order=True, deep_compare=True, max_depth=10)
        
        self.cadence_intervals: Dict[str, timedelta] = {
            "hourly": timedelta(hours=1),
            "daily": timedelta(days=1),
            "weekly": timedelta(weeks=1)
        }
    
    def _generate_monitor_id(self) -> str:
        return f"mon_{uuid.uuid4().hex[:16]}"
    
    def _generate_event_id(self) -> str:
        return f"evt_{uuid.uuid4().hex[:12]}"
    
    def _compute_result_hash(self, result: Dict[str, Any]) -> str:
        result_str = json.dumps(result, sort_keys=True, default=str)
        return hashlib.sha256(result_str.encode()).hexdigest()
    
    def _calculate_next_run(self, cadence: str) -> datetime:
        interval = self.cadence_intervals.get(cadence, timedelta(days=1))
        return datetime.utcnow() + interval
    
    def _validate_cadence(self, cadence: str) -> None:
        if cadence not in VALID_CADENCES:
            raise ValueError(f"Invalid cadence '{cadence}'. Must be one of: {', '.join(sorted(VALID_CADENCES))}")
    
    def _validate_webhook_url(self, url: str) -> None:
        if not url:
            return
        try:
            parsed = urlparse(url)
            if parsed.scheme not in ('http', 'https'):
                raise ValueError(f"Webhook URL must use http or https scheme, got: {parsed.scheme}")
            if not parsed.netloc:
                raise ValueError("Webhook URL must have a valid host")
        except ValueError:
            raise
        except Exception as e:
            raise ValueError(f"Invalid webhook URL format: {str(e)}")
    
    def _apply_filters_to_results(
        self,
        results: List[Dict[str, Any]],
        filters: Optional[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        if not filters:
            return results
        
        filtered = results
        
        include_domains = filters.get("include_domains")
        if include_domains:
            filtered = [
                r for r in filtered
                if r.get("domain") in include_domains or 
                   any(domain in r.get("url", "") for domain in include_domains)
            ]
        
        exclude_domains = filters.get("exclude_domains")
        if exclude_domains:
            filtered = [
                r for r in filtered
                if r.get("domain") not in exclude_domains and
                   not any(domain in r.get("url", "") for domain in exclude_domains)
            ]
        
        return filtered
    
    async def create_monitor(
        self,
        user_id: int,
        request: MonitorCreate
    ) -> Monitor:
        logger.info(f"Creating monitor for user {user_id} with query: {request.query[:50]}...")
        
        self._validate_cadence(request.cadence)
        
        if request.webhook and request.webhook.url:
            self._validate_webhook_url(request.webhook.url)
        
        monitor_id = self._generate_monitor_id()
        
        filters_dict: Optional[Dict[str, Any]] = None
        if request.filters:
            filters_dict = request.filters.model_dump(exclude_none=True)
        
        monitor = Monitor(
            monitor_id=monitor_id,
            user_id=user_id,
            status="active",
            query=request.query,
            cadence=request.cadence,
            filters=filters_dict,
            max_results=request.max_results,
            webhook_url=request.webhook.url if request.webhook else None,
            webhook_secret=request.webhook.secret if request.webhook else None,
            next_run_at=self._calculate_next_run(request.cadence)
        )
        
        self.db.add(monitor)
        await self.db.commit()
        await self.db.refresh(monitor)
        
        logger.info(f"Monitor {monitor_id} created successfully")
        return monitor
    
    async def get_monitor(
        self,
        monitor_id: str,
        user_id: Optional[int] = None
    ) -> Optional[Monitor]:
        query = select(Monitor).where(
            Monitor.monitor_id == monitor_id,
            Monitor.status != "deleted"
        )
        
        if user_id is not None:
            query = query.where(Monitor.user_id == user_id)
        
        result = await self.db.execute(query)
        monitor = result.scalar_one_or_none()
        
        if monitor is None:
            logger.warning(f"Monitor {monitor_id} not found or access denied for user {user_id}")
        
        return monitor
    
    async def list_monitors(
        self,
        user_id: int,
        limit: int = 50,
        offset: int = 0,
        status_filter: Optional[str] = None
    ) -> Tuple[List[Monitor], int]:
        logger.debug(f"Listing monitors for user {user_id}, limit={limit}, offset={offset}")
        
        base_conditions = [
            Monitor.user_id == user_id,
            Monitor.status != "deleted"
        ]
        
        if status_filter:
            base_conditions.append(Monitor.status == status_filter)
        
        count_query = select(func.count(Monitor.id)).where(*base_conditions)
        count_result = await self.db.execute(count_query)
        total_count = count_result.scalar() or 0
        
        query = (
            select(Monitor)
            .where(*base_conditions)
            .order_by(Monitor.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        result = await self.db.execute(query)
        monitors = list(result.scalars().all())
        
        return monitors, total_count
    
    async def update_monitor(
        self,
        monitor: Monitor,
        request: MonitorUpdate
    ) -> Monitor:
        logger.info(f"Updating monitor {monitor.monitor_id}")
        
        if request.query is not None:
            monitor.query = request.query  # type: ignore[assignment]
        
        if request.cadence is not None:
            self._validate_cadence(request.cadence)
            monitor.cadence = request.cadence  # type: ignore[assignment]
            if monitor.status == "active":  # type: ignore[truthy-bool]
                monitor.next_run_at = self._calculate_next_run(request.cadence)  # type: ignore[assignment]
        
        if request.filters is not None:
            monitor.filters = request.filters.model_dump(exclude_none=True)  # type: ignore[assignment]
        
        if request.webhook is not None:
            if request.webhook.url:
                self._validate_webhook_url(request.webhook.url)
            monitor.webhook_url = request.webhook.url  # type: ignore[assignment]
            monitor.webhook_secret = request.webhook.secret  # type: ignore[assignment]
        
        if request.max_results is not None:
            monitor.max_results = request.max_results  # type: ignore[assignment]
        
        if request.status is not None:
            old_status = monitor.status
            monitor.status = request.status  # type: ignore[assignment]
            
            if old_status == "paused" and request.status == "active":  # type: ignore[truthy-bool]
                monitor.next_run_at = self._calculate_next_run(str(monitor.cadence))  # type: ignore[assignment]
                logger.info(f"Monitor {monitor.monitor_id} resumed, next run at {monitor.next_run_at}")
            elif request.status == "paused":
                monitor.next_run_at = None  # type: ignore[assignment]
        
        await self.db.commit()
        await self.db.refresh(monitor)
        
        logger.info(f"Monitor {monitor.monitor_id} updated successfully")
        return monitor
    
    async def delete_monitor(
        self,
        monitor: Monitor,
        hard_delete: bool = False
    ) -> None:
        logger.info(f"Deleting monitor {monitor.monitor_id}, hard_delete={hard_delete}")
        
        if hard_delete:
            await self.db.delete(monitor)
        else:
            monitor.status = "deleted"  # type: ignore[assignment]
            monitor.next_run_at = None  # type: ignore[assignment]
        
        await self.db.commit()
        logger.info(f"Monitor {monitor.monitor_id} deleted successfully")
    
    def check_for_changes(
        self,
        previous_results: Optional[List[Any]],
        current_results: List[Any]
    ) -> Tuple[bool, List[DiffResult]]:
        if previous_results is None:
            diffs: List[DiffResult] = []
            for item in current_results:
                diffs.append(DiffResult(
                    ChangeType.ADDED,
                    "results[]",
                    None,
                    item
                ))
            return len(current_results) > 0, diffs
        
        diffs = self.diff_engine.compute_list_diff(previous_results, current_results)
        has_changes = self.diff_engine.has_material_changes(diffs)
        
        return has_changes, diffs
    
    async def execute_monitor(self, monitor: Monitor) -> Optional[MonitorEvent]:
        logger.info(f"Executing monitor {monitor.monitor_id}")
        
        max_results = int(monitor.max_results) if monitor.max_results else 10  # type: ignore[truthy-bool]
        
        try:
            search_response = await self.search_service.search_agentic(
                str(monitor.query),
                max_results=max_results
            )
        except Exception as e:
            query_str = str(monitor.query)
            logger.error(
                f"Search execution failed for monitor {monitor.monitor_id}: {str(e)}",
                exc_info=True,
                extra={
                    "monitor_id": monitor.monitor_id,
                    "query": query_str[:100] if len(query_str) > 100 else query_str,
                    "error_type": type(e).__name__
                }
            )
            monitor.last_run_at = datetime.utcnow()  # type: ignore[assignment]
            monitor.run_count += 1  # type: ignore[assignment]
            monitor.error_count += 1  # type: ignore[assignment]
            monitor.next_run_at = self._calculate_next_run(str(monitor.cadence))  # type: ignore[assignment]
            await self.db.commit()
            raise
        
        if not isinstance(search_response, list):
            logger.warning(
                f"Search response for monitor {monitor.monitor_id} is not a list, converting",
                extra={"response_type": type(search_response).__name__}
            )
            if search_response is None:
                search_response = []
            elif isinstance(search_response, dict):
                search_response = [search_response]
            else:
                try:
                    search_response = list(search_response)
                except (TypeError, ValueError):
                    search_response = [search_response]
        
        filters_dict: Optional[Dict[str, Any]] = cast(Dict[str, Any], monitor.filters) if monitor.filters else None  # type: ignore[truthy-bool]
        search_response = self._apply_filters_to_results(cast(List[Dict[str, Any]], search_response), filters_dict)
        
        current_result: Dict[str, Any] = {
            "query": monitor.query,
            "results": search_response,
            "result_count": len(search_response),
            "timestamp": datetime.utcnow().isoformat()
        }
        
        current_hash = self._compute_result_hash({"results": search_response})
        
        monitor.last_run_at = datetime.utcnow()  # type: ignore[assignment]
        monitor.run_count += 1  # type: ignore[assignment]
        monitor.next_run_at = self._calculate_next_run(str(monitor.cadence))  # type: ignore[assignment]
        
        event: Optional[MonitorEvent] = None
        
        prev_results: Optional[List[Any]] = None
        if monitor.last_result:  # type: ignore[truthy-bool]
            last_result_dict = cast(Dict[str, Any], monitor.last_result)
            prev_results = last_result_dict.get("results", [])
        
        has_changes, diff_results = self.check_for_changes(prev_results, search_response)
        
        if has_changes and (monitor.last_result_hash is None or current_hash != monitor.last_result_hash):
            event_id = self._generate_event_id()
            
            diff_items: List[Dict[str, Any]] = []
            for d in diff_results:
                diff_items.append({
                    "type": d.change_type.value,
                    "field": d.path,
                    "old_value": d.old_value,
                    "new_value": d.new_value
                })
            
            event = MonitorEvent(
                event_id=event_id,
                monitor_id=monitor.id,
                event_type="monitor.event.detected",
                previous_data=monitor.last_result,
                current_data=current_result,
                diff=diff_items
            )
            
            self.db.add(event)
            monitor.event_count += 1  # type: ignore[assignment]
            
            logger.info(f"Change detected for monitor {monitor.monitor_id}, event {event_id} created")
        
        monitor.last_result = current_result  # type: ignore[assignment]
        monitor.last_result_hash = current_hash  # type: ignore[assignment]
        
        await self.db.commit()
        
        if event:
            await self.db.refresh(event)
            
            if monitor.webhook_url:  # type: ignore[truthy-bool]
                try:
                    webhook_service = WebhookService(self.db)
                    success = await webhook_service.process_event_webhook(
                        event,
                        str(monitor.webhook_url),
                        str(monitor.webhook_secret) if monitor.webhook_secret else None  # type: ignore[truthy-bool]
                    )
                    await self.db.refresh(event)
                    logger.info(
                        f"Webhook delivery for event {event.event_id}: "
                        f"status={event.webhook_status}, success={success}"
                    )
                except Exception as e:
                    webhook_url_str = str(monitor.webhook_url) if monitor.webhook_url else None  # type: ignore[truthy-bool]
                    logger.error(
                        f"Webhook delivery failed for event {event.event_id}: {str(e)}",
                        exc_info=True,
                        extra={
                            "event_id": event.event_id,
                            "webhook_url": webhook_url_str[:50] if webhook_url_str else None,
                            "error_type": type(e).__name__
                        }
                    )
                    event.webhook_status = f"error:{str(e)[:100]}"  # type: ignore[assignment]
                    await self.db.commit()
        
        return event
    
    async def get_monitor_events(
        self,
        monitor_id: int,
        limit: int = 50,
        offset: int = 0
    ) -> List[MonitorEvent]:
        result = await self.db.execute(
            select(MonitorEvent)
            .where(MonitorEvent.monitor_id == monitor_id)
            .order_by(MonitorEvent.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        return list(result.scalars().all())
    
    async def get_due_monitors(self) -> List[Monitor]:
        result = await self.db.execute(
            select(Monitor).where(
                Monitor.status == "active",
                Monitor.next_run_at <= datetime.utcnow()
            )
        )
        return list(result.scalars().all())
    
    async def _execute_single_monitor(
        self,
        monitor: Monitor
    ) -> Dict[str, Any]:
        try:
            event = await self.execute_monitor(monitor)
            return {
                "monitor_id": monitor.monitor_id,
                "success": True,
                "event_generated": event is not None
            }
        except Exception as e:
            logger.error(
                f"Error executing monitor {monitor.monitor_id}: {str(e)}",
                exc_info=True,
                extra={
                    "monitor_id": monitor.monitor_id,
                    "error_type": type(e).__name__
                }
            )
            return {
                "monitor_id": monitor.monitor_id,
                "success": False,
                "error": str(e)
            }
    
    async def run_scheduled_monitors(self) -> Dict[str, int]:
        logger.info("Running scheduled monitors")
        
        due_monitors = await self.get_due_monitors()
        
        results: Dict[str, int] = {
            "processed": 0,
            "events_generated": 0,
            "errors": 0
        }
        
        if not due_monitors:
            logger.info("No monitors due for execution")
            return results
        
        tasks = [
            self._execute_single_monitor(monitor)
            for monitor in due_monitors
        ]
        
        execution_results = await asyncio.gather(*tasks, return_exceptions=True)
        
        for result in execution_results:
            if isinstance(result, Exception):
                logger.error(f"Unexpected exception in monitor execution: {str(result)}", exc_info=result)
                results["errors"] += 1
                continue
            
            if isinstance(result, dict) and result.get("success"):
                results["processed"] += 1
                if result.get("event_generated"):
                    results["events_generated"] += 1
            else:
                results["errors"] += 1
        
        logger.info(f"Scheduled monitors run completed: {results}")
        return results
    
    async def pause_monitor(self, monitor: Monitor) -> Monitor:
        logger.info(f"Pausing monitor {monitor.monitor_id}")
        monitor.status = "paused"  # type: ignore[assignment]
        monitor.next_run_at = None  # type: ignore[assignment]
        await self.db.commit()
        await self.db.refresh(monitor)
        return monitor
    
    async def resume_monitor(self, monitor: Monitor) -> Monitor:
        logger.info(f"Resuming monitor {monitor.monitor_id}")
        monitor.status = "active"  # type: ignore[assignment]
        monitor.next_run_at = self._calculate_next_run(str(monitor.cadence))  # type: ignore[assignment]
        await self.db.commit()
        await self.db.refresh(monitor)
        return monitor
    
    def format_monitor_response(self, monitor: Monitor) -> MonitorResponse:
        filters_response: Optional[MonitorFilters] = None
        if monitor.filters:  # type: ignore[truthy-bool]
            filters_dict = cast(Dict[str, Any], monitor.filters)
            filters_response = MonitorFilters(**filters_dict)
        
        return MonitorResponse(
            monitor_id=str(monitor.monitor_id),
            status=str(monitor.status),
            query=str(monitor.query),
            cadence=str(monitor.cadence),
            filters=filters_response,
            webhook_url=str(monitor.webhook_url) if monitor.webhook_url else None,  # type: ignore[truthy-bool]
            last_run_at=cast(Optional[datetime], monitor.last_run_at),
            next_run_at=cast(Optional[datetime], monitor.next_run_at),
            run_count=cast(int, monitor.run_count),
            event_count=cast(int, monitor.event_count),
            error_count=cast(int, monitor.error_count) if monitor.error_count else 0,  # type: ignore[truthy-bool]
            max_results=cast(int, monitor.max_results) if monitor.max_results else 10,  # type: ignore[truthy-bool]
            created_at=cast(datetime, monitor.created_at)
        )
    
    def format_event_response(self, event: MonitorEvent) -> MonitorEventResponse:
        diffs: List[DiffItem] = []
        if event.diff:  # type: ignore[truthy-bool]
            diff_list = cast(List[Dict[str, Any]], event.diff)
            for d in diff_list:
                diffs.append(DiffItem(
                    type=d.get("type", "changed"),
                    field=d.get("field", d.get("path", "")),
                    old_value=d.get("old_value"),
                    new_value=d.get("new_value")
                ))
        
        return MonitorEventResponse(
            event_id=str(event.event_id),
            event_type=str(event.event_type),
            diff=diffs,
            webhook_status=str(event.webhook_status) if event.webhook_status else None,  # type: ignore[truthy-bool]
            created_at=cast(datetime, event.created_at)
        )
