import hmac
import hashlib
import base64
import json
import asyncio
import secrets
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, cast
import httpx
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.config import settings
from app.models.monitor import MonitorEvent


class WebhookService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.max_retries = settings.webhook_max_retries
        self.retry_hours = settings.webhook_retry_hours
        self.timeout = settings.webhook_timeout
        self.base_delay_seconds = 60
    
    def sign_payload(self, payload: Dict[str, Any], secret: str) -> str:
        payload_bytes = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode('utf-8')
        signature = hmac.new(
            secret.encode('utf-8'),
            payload_bytes,
            hashlib.sha256
        ).digest()
        signature_b64 = base64.b64encode(signature).decode('utf-8')
        return f"v1,{signature_b64}"
    
    def verify_signature(self, payload: Dict[str, Any], signature: str, secret: str) -> bool:
        expected_signature = self.sign_payload(payload, secret)
        return secrets.compare_digest(signature, expected_signature)
    
    def calculate_next_retry_delay(self, attempt: int) -> int:
        delay = self.base_delay_seconds * (2 ** attempt)
        max_delay = self.retry_hours * 3600
        return min(delay, max_delay)
    
    async def deliver_webhook(
        self,
        url: str,
        payload: Dict[str, Any],
        secret: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None
    ) -> tuple[bool, Optional[str]]:
        request_headers = {
            "Content-Type": "application/json",
            "User-Agent": "ParallelWebSystems/1.0",
        }
        
        if headers:
            request_headers.update(headers)
        
        if secret:
            signature = self.sign_payload(payload, secret)
            request_headers["webhook-signature"] = signature
        
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.post(
                    url,
                    json=payload,
                    headers=request_headers
                )
                
                if 200 <= response.status_code < 300:
                    return True, None
                else:
                    return False, f"HTTP {response.status_code}: {response.text[:200]}"
        
        except httpx.TimeoutException:
            return False, "Request timed out"
        except httpx.RequestError as e:
            return False, f"Request error: {str(e)}"
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"
    
    async def process_event_webhook(
        self,
        event: MonitorEvent,
        webhook_url: str,
        webhook_secret: Optional[str] = None
    ) -> bool:
        payload = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "monitor_id": str(event.monitor_id),
            "timestamp": datetime.utcnow().isoformat(),
            "data": {
                "previous": event.previous_data,
                "current": event.current_data,
                "diff": event.diff
            }
        }
        
        success, error_message = await self.deliver_webhook(
            webhook_url,
            payload,
            webhook_secret
        )
        
        event.webhook_attempts = (event.webhook_attempts or 0) + 1  # type: ignore[assignment]
        event.webhook_last_attempt_at = datetime.utcnow()  # type: ignore[assignment]
        
        if success:
            event.webhook_status = "delivered"  # type: ignore[assignment]
            event.webhook_next_attempt_at = None  # type: ignore[assignment]
        else:
            attempts = cast(int, event.webhook_attempts) or 0
            if attempts < self.max_retries:
                delay = self.calculate_next_retry_delay(attempts)
                event.webhook_next_attempt_at = datetime.utcnow() + timedelta(seconds=delay)  # type: ignore[assignment]
                event.webhook_status = f"retry_scheduled:{error_message}"  # type: ignore[assignment]
            else:
                event.webhook_status = f"failed:{error_message}"  # type: ignore[assignment]
                event.webhook_next_attempt_at = None  # type: ignore[assignment]
        
        await self.db.commit()
        
        return success
    
    async def get_pending_webhooks(self) -> List[MonitorEvent]:
        result = await self.db.execute(
            select(MonitorEvent).where(
                MonitorEvent.webhook_status.like("retry_scheduled%"),
                MonitorEvent.webhook_next_attempt_at <= datetime.utcnow()
            ).order_by(MonitorEvent.webhook_next_attempt_at)
        )
        return list(result.scalars().all())
    
    async def _process_single_webhook_retry(
        self,
        event: MonitorEvent
    ) -> Dict[str, Any]:
        from app.models.monitor import Monitor
        
        monitor_result = await self.db.execute(
            select(Monitor).where(Monitor.id == event.monitor_id)
        )
        monitor = monitor_result.scalar_one_or_none()
        
        webhook_url = cast(str, monitor.webhook_url) if monitor else None
        if not monitor or not webhook_url:
            return {"event_id": event.event_id, "status": "skipped", "success": False}
        
        webhook_secret_val = cast(str, monitor.webhook_secret) if monitor else None
        webhook_secret = webhook_secret_val if webhook_secret_val else None
        success = await self.process_event_webhook(
            event,
            webhook_url,
            webhook_secret
        )
        
        return {"event_id": event.event_id, "status": "processed", "success": success}
    
    async def retry_failed_webhooks(self) -> Dict[str, int]:
        pending_events = await self.get_pending_webhooks()
        
        results = {
            "processed": 0,
            "succeeded": 0,
            "failed": 0
        }
        
        if not pending_events:
            return results
        
        retry_tasks = [
            self._process_single_webhook_retry(event)
            for event in pending_events
        ]
        
        retry_results = await asyncio.gather(*retry_tasks, return_exceptions=True)
        
        for result in retry_results:
            if isinstance(result, Exception):
                results["failed"] += 1
                continue
            
            result_dict = cast(Dict[str, Any], result)
            if result_dict.get("status") == "processed":
                results["processed"] += 1
                if result_dict.get("success"):
                    results["succeeded"] += 1
                else:
                    results["failed"] += 1
        
        return results
