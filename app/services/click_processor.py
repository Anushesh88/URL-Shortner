from collections import Counter
from datetime import datetime, timezone
import json
import logging
import os
import socket
from typing import List, Optional, Tuple
import uuid

from redis.exceptions import ResponseError
from sqlalchemy import update
from sqlalchemy.dialects import postgresql, sqlite

from app.config import settings
from app.models.database import AsyncSessionLocal
from app.models.click import ClickAnalytics
from app.models.url import URL
from app.services.cache import cache_manager

logger = logging.getLogger("click_processor")


def _clip(value: Optional[str], length: int) -> Optional[str]:
    """PostgreSQL rejects over-long strings, and one bad row would fail the whole batch."""
    return value[:length] if value else value


class ClickProcessor:
    """Moves click analytics out of the redirect request.

    Redirects append an event to a Redis Stream. Workers in a consumer group read
    events in batches and acknowledge them only after the database commit:

    - Worker crashes before commit: another worker claims its events.
    - Worker crashes after commit but before the ack: the events are delivered
      again, and the unique event_id stops them being counted twice.
    """

    def __init__(self, stream_key: Optional[str] = None, consumer: Optional[str] = None):
        self.stream_key = stream_key or settings.CLICK_STREAM_KEY
        self.group = settings.CLICK_CONSUMER_GROUP
        self.consumer = consumer or f"{socket.gethostname()}-{os.getpid()}"
        self._claim_cursor = "0-0"

    async def enqueue_click(
        self,
        short_code: str,
        referrer: Optional[str] = None,
        user_agent: Optional[str] = None,
        client_ip: Optional[str] = None,
    ) -> bool:
        """Appends a click event to the stream. Skipped while Redis is down."""
        breaker = cache_manager.circuit_breaker
        if not breaker.can_execute():
            return False

        event = {
            "event_id": uuid.uuid4().hex,
            "short_code": short_code,
            "clicked_at": datetime.now(timezone.utc).isoformat(),
            "referrer": _clip(referrer, 255),
            "user_agent": _clip(user_agent, 255),
            "client_ip": _clip(client_ip, 64),
        }
        try:
            client = await cache_manager.get_client()
            await client.xadd(
                self.stream_key,
                {"event": json.dumps(event)},
                maxlen=settings.CLICK_STREAM_MAXLEN,
                approximate=True,
            )
            breaker.record_success()
            return True
        except Exception as e:
            breaker.record_failure(e)
            logger.error(f"Failed to enqueue click event for {short_code}: {e}")
            return False

    async def _read(self, client, size: int) -> List[Tuple[str, dict]]:
        """Takes over events abandoned by crashed workers, then reads new ones."""
        claimed = await client.xautoclaim(
            self.stream_key,
            self.group,
            self.consumer,
            min_idle_time=settings.CLICK_CLAIM_IDLE_MS,
            start_id=self._claim_cursor,
            count=size,
        )
        self._claim_cursor = claimed[0]
        messages = list(claimed[1])

        if len(messages) < size:
            fresh = await client.xreadgroup(
                self.group, self.consumer, {self.stream_key: ">"}, count=size - len(messages)
            )
            if fresh:
                streams = fresh.values() if isinstance(fresh, dict) else [s[1] for s in fresh]
                for entries in streams:
                    messages.extend(entries)
        return messages

    async def process_batch(self, batch_size: Optional[int] = None) -> int:
        """Writes one batch of click events to the database. Returns events handled."""
        size = batch_size or settings.CLICK_BATCH_SIZE
        client = await cache_manager.get_client()

        try:
            messages = await self._read(client, size)
        except ResponseError as e:
            if "NOGROUP" not in str(e):
                raise
            # First run, or Redis was restarted without its data
            try:
                await client.xgroup_create(self.stream_key, self.group, id="0", mkstream=True)
            except ResponseError as create_error:
                if "BUSYGROUP" not in str(create_error):
                    raise
            messages = await self._read(client, size)

        if not messages:
            return 0

        rows = []
        for message_id, fields in messages:
            try:
                event = json.loads(fields["event"])
                rows.append({
                    "event_id": event["event_id"],
                    "short_code": event["short_code"],
                    "clicked_at": datetime.fromisoformat(event["clicked_at"]),
                    "referrer": event.get("referrer"),
                    "user_agent": event.get("user_agent"),
                    "client_ip": event.get("client_ip"),
                })
            except Exception as e:
                logger.warning(f"Dropping malformed click event {message_id}: {e}")

        if rows:
            await self._save(rows)

        # Only now is it safe to forget the events
        ids = [message_id for message_id, _ in messages]
        async with client.pipeline(transaction=True) as pipe:
            pipe.xack(self.stream_key, self.group, *ids)
            pipe.xdel(self.stream_key, *ids)
            await pipe.execute()
        return len(messages)

    async def _save(self, rows: List[dict]) -> None:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                dialect = postgresql if session.get_bind().dialect.name == "postgresql" else sqlite
                inserted = await session.execute(
                    dialect.insert(ClickAnalytics)
                    .values(rows)
                    .on_conflict_do_nothing(index_elements=["event_id"])
                    .returning(ClickAnalytics.short_code)
                )
                counts = Counter(inserted.scalars().all())

                # Sorted so that parallel workers lock rows in the same order
                for code, increment in sorted(counts.items()):
                    await session.execute(
                        update(URL)
                        .where(URL.short_code == code)
                        .values(click_count=URL.click_count + increment)
                    )


click_processor = ClickProcessor()
