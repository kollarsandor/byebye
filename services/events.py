import asyncio
import json
import uuid
import logging
from datetime import datetime
from typing import Any, AsyncGenerator, Dict, List, Optional
import redis.asyncio as redis

from app.config import settings

logger = logging.getLogger(__name__)


class EventStore:
    def __init__(
        self,
        redis_url: Optional[str] = None,
        event_ttl: int = 3600,
        max_history_size: int = 1000,
        stream_maxlen: int = 10000
    ):
        self.redis_url = redis_url or settings.redis_url
        self.event_ttl = event_ttl
        self.max_history_size = max_history_size
        self.stream_maxlen = stream_maxlen
        self._redis_client: Optional[redis.Redis] = None
        self._lock = asyncio.Lock()

    async def get_redis(self) -> redis.Redis:
        if self._redis_client is None:
            async with self._lock:
                if self._redis_client is None:
                    self._redis_client = redis.from_url(
                        self.redis_url,
                        decode_responses=True,
                        socket_timeout=5.0,
                        socket_connect_timeout=5.0
                    )
        return self._redis_client

    async def close(self) -> None:
        if self._redis_client:
            await self._redis_client.close()
            self._redis_client = None

    async def publish_event(
        self,
        event_type: str,
        data: Dict[str, Any],
        user_id: Optional[int] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> str:
        event_id = f"evt_{uuid.uuid4().hex[:16]}"
        timestamp = datetime.utcnow().isoformat()

        event = {
            "id": event_id,
            "type": event_type,
            "data": data,
            "timestamp": timestamp,
            "user_id": user_id
        }

        if metadata:
            event["metadata"] = metadata

        try:
            r = await self.get_redis()
            event_json = json.dumps(event, default=str)

            channel = f"events:{user_id}" if user_id else "events:global"
            await r.publish(channel, event_json)

            stream_key = f"event_stream:{user_id or 'global'}"
            await r.xadd(
                stream_key,
                {"event": event_json},
                maxlen=self.stream_maxlen,
                approximate=True
            )

            history_key = f"event_history:{user_id or 'global'}"
            score = datetime.utcnow().timestamp()
            await r.zadd(history_key, {event_json: score})
            await r.zremrangebyrank(history_key, 0, -self.max_history_size - 1)
            await r.expire(history_key, self.event_ttl)

            logger.debug(f"Published event {event_id} of type {event_type}")

        except redis.RedisError as e:
            logger.error(f"Redis error publishing event: {e}")
        except Exception as e:
            logger.error(f"Error publishing event: {e}")

        return event_id

    async def subscribe(
        self,
        user_id: Optional[int] = None,
        event_types: Optional[List[str]] = None
    ) -> AsyncGenerator[Dict[str, Any], None]:
        r = None
        pubsub = None

        try:
            r = await self.get_redis()
            pubsub = r.pubsub()

            channel = f"events:{user_id}" if user_id else "events:global"
            await pubsub.subscribe(channel)

            async for message in pubsub.listen():
                if message["type"] == "message":
                    try:
                        event = json.loads(message["data"])

                        if event_types and event.get("type") not in event_types:
                            continue

                        yield event

                    except json.JSONDecodeError:
                        logger.warning("Failed to decode event message")
                        continue

        except asyncio.CancelledError:
            pass
        except redis.RedisError as e:
            logger.error(f"Redis error in subscribe: {e}")
        except Exception as e:
            logger.error(f"Error in subscribe: {e}")
        finally:
            if pubsub:
                try:
                    await pubsub.unsubscribe()
                    await pubsub.close()
                except Exception:
                    pass

    async def subscribe_stream(
        self,
        user_id: Optional[int] = None,
        event_types: Optional[List[str]] = None,
        last_id: str = "$",
        block_ms: int = 5000
    ) -> AsyncGenerator[Dict[str, Any], None]:
        try:
            r = await self.get_redis()
            stream_key = f"event_stream:{user_id or 'global'}"
            current_id = last_id

            while True:
                try:
                    messages = await r.xread(
                        {stream_key: current_id},
                        count=100,
                        block=block_ms
                    )

                    if not messages:
                        continue

                    for stream_name, stream_messages in messages:
                        for message_id, message_data in stream_messages:
                            current_id = message_id
                            event_json = message_data.get("event")

                            if event_json:
                                try:
                                    event = json.loads(event_json)

                                    if event_types and event.get("type") not in event_types:
                                        continue

                                    event["stream_id"] = message_id
                                    yield event

                                except json.JSONDecodeError:
                                    continue

                except asyncio.CancelledError:
                    break

        except redis.RedisError as e:
            logger.error(f"Redis error in subscribe_stream: {e}")
        except Exception as e:
            logger.error(f"Error in subscribe_stream: {e}")

    async def get_events(
        self,
        user_id: Optional[int] = None,
        event_types: Optional[List[str]] = None,
        limit: int = 100,
        offset: int = 0,
        since_id: Optional[str] = None,
        since_timestamp: Optional[datetime] = None
    ) -> tuple[List[Dict[str, Any]], int]:
        try:
            r = await self.get_redis()
            history_key = f"event_history:{user_id or 'global'}"

            total = await r.zcard(history_key)

            if since_timestamp:
                min_score = since_timestamp.timestamp()
                events_raw = await r.zrangebyscore(
                    history_key,
                    min_score,
                    "+inf",
                    start=offset,
                    num=limit
                )
            else:
                events_raw = await r.zrevrange(history_key, offset, offset + limit - 1)

            events = []
            found_since_id = since_id is None

            for event_raw in events_raw:
                try:
                    event = json.loads(event_raw)

                    if not found_since_id:
                        if event.get("id") == since_id:
                            found_since_id = True
                        continue

                    if event_types and event.get("type") not in event_types:
                        continue

                    events.append(event)

                except json.JSONDecodeError:
                    continue

            return events, total

        except redis.RedisError as e:
            logger.error(f"Redis error getting events: {e}")
            return [], 0
        except Exception as e:
            logger.error(f"Error getting events: {e}")
            return [], 0

    async def get_events_since(
        self,
        user_id: Optional[int],
        last_event_id: Optional[str],
        event_types: Optional[List[str]] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        events, _ = await self.get_events(
            user_id=user_id,
            event_types=event_types,
            limit=limit,
            since_id=last_event_id
        )
        return events

    async def get_event_history(
        self,
        user_id: Optional[int],
        event_types: Optional[List[str]] = None,
        limit: int = 100,
        offset: int = 0
    ) -> tuple[List[Dict[str, Any]], int]:
        return await self.get_events(
            user_id=user_id,
            event_types=event_types,
            limit=limit,
            offset=offset
        )

    async def get_stream_events(
        self,
        user_id: Optional[int] = None,
        start_id: str = "-",
        end_id: str = "+",
        count: int = 100
    ) -> List[Dict[str, Any]]:
        try:
            r = await self.get_redis()
            stream_key = f"event_stream:{user_id or 'global'}"

            messages = await r.xrange(stream_key, start_id, end_id, count=count)

            events = []
            for message_id, message_data in messages:
                event_json = message_data.get("event")
                if event_json:
                    try:
                        event = json.loads(event_json)
                        event["stream_id"] = message_id
                        events.append(event)
                    except json.JSONDecodeError:
                        continue

            return events

        except redis.RedisError as e:
            logger.error(f"Redis error getting stream events: {e}")
            return []
        except Exception as e:
            logger.error(f"Error getting stream events: {e}")
            return []

    async def delete_event_history(self, user_id: Optional[int] = None) -> bool:
        try:
            r = await self.get_redis()
            history_key = f"event_history:{user_id or 'global'}"
            await r.delete(history_key)
            return True
        except redis.RedisError as e:
            logger.error(f"Redis error deleting event history: {e}")
            return False
        except Exception as e:
            logger.error(f"Error deleting event history: {e}")
            return False

    async def trim_stream(
        self,
        user_id: Optional[int] = None,
        maxlen: Optional[int] = None
    ) -> int:
        try:
            r = await self.get_redis()
            stream_key = f"event_stream:{user_id or 'global'}"
            target_len = maxlen or self.stream_maxlen
            return await r.xtrim(stream_key, maxlen=target_len, approximate=True)
        except redis.RedisError as e:
            logger.error(f"Redis error trimming stream: {e}")
            return 0
        except Exception as e:
            logger.error(f"Error trimming stream: {e}")
            return 0

    async def get_event_count(self, user_id: Optional[int] = None) -> int:
        try:
            r = await self.get_redis()
            history_key = f"event_history:{user_id or 'global'}"
            return await r.zcard(history_key)
        except redis.RedisError as e:
            logger.error(f"Redis error getting event count: {e}")
            return 0
        except Exception as e:
            logger.error(f"Error getting event count: {e}")
            return 0

    async def health_check(self) -> bool:
        try:
            r = await self.get_redis()
            await r.ping()
            return True
        except Exception:
            return False


event_store = EventStore()


async def emit_findall_event(
    user_id: int,
    findall_id: str,
    event_type: str,
    candidate_data: Optional[Dict[str, Any]] = None
) -> str:
    return await event_store.publish_event(
        event_type,
        {
            "findall_id": findall_id,
            "candidate": candidate_data,
            "timestamp": datetime.utcnow().isoformat()
        },
        user_id
    )


async def emit_task_event(
    user_id: int,
    task_id: str,
    event_type: str,
    task_data: Optional[Dict[str, Any]] = None
) -> str:
    return await event_store.publish_event(
        event_type,
        {
            "task_id": task_id,
            "task": task_data,
            "timestamp": datetime.utcnow().isoformat()
        },
        user_id
    )


async def emit_monitor_event(
    user_id: int,
    monitor_id: str,
    event_type: str,
    event_data: Optional[Dict[str, Any]] = None
) -> str:
    return await event_store.publish_event(
        event_type,
        {
            "monitor_id": monitor_id,
            "event": event_data,
            "timestamp": datetime.utcnow().isoformat()
        },
        user_id
    )
