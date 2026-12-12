"""Outbox relay: publishes committed outbox rows to RabbitMQ, oldest first.

Wake-up: ``LISTEN orderflow_outbox`` (the outbox sends ``NOTIFY`` on commit), so an event leaves
within milliseconds without polling the table several times a second; a slow fallback poll covers
a lost notification or a dropped listener connection.

Guarantee: at-least-once. A row is marked published only after the broker confirmed it; if the
process dies between the confirm and the commit, the row is sent again and the consumers'
idempotency drops the copy. Rows are locked with ``FOR UPDATE SKIP LOCKED``, so several relay
replicas can run side by side without sending the same row twice at the same time.
"""

import asyncio
import contextlib
import json
import logging
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
from sqlalchemy import func, select, update
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orderflow.shared import metrics
from orderflow.shared.broker import Broker, BrokerUnavailableError
from orderflow.shared.context import SIM_PREFIX
from orderflow.shared.db import MessagingTables
from orderflow.shared.outbox import NOTIFY_CHANNEL
from orderflow.shared.trace import Tracer

log = logging.getLogger(__name__)


class SimulatedOutageError(BrokerUnavailableError):
    """Demo switch "RabbitMQ down": publishing this order's events fails for a while."""


class OutboxRelay:
    def __init__(
        self,
        service: str,
        session_factory: async_sessionmaker[AsyncSession],
        tables: MessagingTables,
        broker: Broker,
        tracer: Tracer,
        *,
        poll_interval: float = 0.2,
        batch_size: int = 100,
        max_backoff: float = 10.0,
        listen_dsn: str | None = None,
        idle_interval: float = 5.0,
    ) -> None:
        self.service = service
        self.session_factory = session_factory
        self.tables = tables
        self.broker = broker
        self.tracer = tracer
        self.poll_interval = poll_interval
        self.batch_size = batch_size
        self.max_backoff = max_backoff
        self.listen_dsn = listen_dsn
        # Without a listener the relay polls at poll_interval; with one it waits for NOTIFY.
        self.idle_interval = idle_interval if listen_dsn else poll_interval
        self._wakeup = asyncio.Event()
        self._last_pending_check = 0.0

    async def _listen(self) -> None:
        """Keep a LISTEN connection open (reconnecting); each NOTIFY wakes the relay."""
        assert self.listen_dsn is not None
        while True:
            try:
                conn = await asyncpg.connect(self.listen_dsn)
            except (OSError, asyncpg.PostgresError) as exc:
                log.warning("outbox listener cannot connect", extra={"error": str(exc)})
                await asyncio.sleep(5)
                continue
            lost = asyncio.Event()
            conn.add_termination_listener(lambda _c, ev=lost: ev.set())
            await conn.add_listener(NOTIFY_CHANNEL, lambda *_args: self._wakeup.set())
            self._wakeup.set()  # catch up with anything committed while not listening
            try:
                await lost.wait()
            finally:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(conn.close(), 2)
            log.warning("outbox listener connection lost, reconnecting")

    async def _idle(self) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._wakeup.wait(), self.idle_interval)
        self._wakeup.clear()

    async def run_forever(self) -> None:
        backoff = self.poll_interval
        listener = asyncio.create_task(self._listen()) if self.listen_dsn else None
        try:
            await self.broker.wait_connected()
            log.info("outbox relay started", extra={"listen": bool(listener)})
            while True:
                try:
                    sent, held = await self.run_once()
                except BrokerUnavailableError as exc:
                    metrics.PUBLISH_FAILURES.labels(self.service).inc()
                    log.warning("broker unavailable, relay backs off", extra={"error": str(exc)})
                    backoff = min(max(backoff * 2, 0.5), self.max_backoff)
                    await asyncio.sleep(backoff)
                    continue
                except Exception:
                    log.exception("relay iteration failed")
                    await asyncio.sleep(1.0)
                    continue
                backoff = self.poll_interval
                await self._update_pending_gauge()
                if held:
                    await asyncio.sleep(self.poll_interval)  # rows waiting for a retry
                elif sent < self.batch_size:
                    await self._idle()  # all caught up: wait for NOTIFY
        finally:
            if listener is not None:
                listener.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await listener

    async def run_once(self) -> tuple[int, int]:
        """Publish one batch. Returns (published, held back by a simulated outage)."""
        outbox = self.tables.outbox
        async with self.session_factory() as session, session.begin():
            rows = (
                await session.execute(
                    select(outbox)
                    .where(outbox.c.published_at.is_(None))
                    .order_by(outbox.c.seq)
                    .limit(self.batch_size)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            if not rows:
                return 0, 0
            published: list[Any] = []
            blocked: set[str] = set()  # correlation ids held back: keep their order
            outage: BrokerUnavailableError | None = None
            for row in rows:
                if row.correlation_id in blocked:
                    continue
                try:
                    await self._publish(row)
                except SimulatedOutageError as exc:
                    blocked.add(row.correlation_id)
                    await self._record_failure(session, row, exc)
                    continue
                except BrokerUnavailableError as exc:
                    # A real outage: stop the batch; what was confirmed so far stays marked.
                    await self._record_failure(session, row, exc)
                    outage = exc
                    break
                published.append(row.event_id)
            await self._mark(session, published)
        if outage is not None:
            raise outage
        return len(published), len(blocked)

    async def _publish(self, row: Row[Any]) -> None:
        headers: dict[str, Any] = dict(row.headers or {})
        outage = headers.get(f"{SIM_PREFIX}broker-outage")
        # The switch hits the saga's first event only (no causation), not every later hop.
        if outage and row.envelope.get("causation_id") is None:
            until = row.created_at + timedelta(seconds=float(outage))
            if datetime.now(UTC) < until:
                raise SimulatedOutageError(
                    f"simulated RabbitMQ outage ({(until - datetime.now(UTC)).seconds + 1}s left)"
                )
        body = json.dumps(row.envelope).encode()
        copies = 2 if headers.get(f"{SIM_PREFIX}duplicate") else 1
        for _ in range(copies):
            await self.broker.publish_event(
                row.routing_key,
                body,
                message_id=str(row.event_id),
                correlation_id=row.correlation_id,
                headers=headers,
            )
        metrics.EVENTS_PUBLISHED.labels(self.service, row.event_type).inc()
        await self.tracer.emit(
            "published",
            "duplicate published (demo)" if copies > 1 else "",
            event_id=row.event_id,
            event_type=row.event_type,
            correlation_id=row.correlation_id,
            payload=row.envelope.get("payload", {}),
            copies=copies,
            waited_ms=int((datetime.now(UTC) - row.created_at).total_seconds() * 1000),
        )

    async def _record_failure(self, session: AsyncSession, row: Row[Any], exc: Exception) -> None:
        outbox = self.tables.outbox
        await session.execute(
            update(outbox)
            .where(outbox.c.event_id == row.event_id)
            .values(attempts=outbox.c.attempts + 1, last_error=str(exc)[:500])
        )
        metrics.PUBLISH_FAILURES.labels(self.service).inc()
        # Trace only the first failure and then every 10th, to keep the timeline readable.
        if row.attempts % 10 == 0:
            await self.tracer.emit(
                "publish_failed",
                str(exc),
                event_id=row.event_id,
                event_type=row.event_type,
                correlation_id=row.correlation_id,
                attempts=row.attempts + 1,
            )

    async def _mark(self, session: AsyncSession, event_ids: Sequence[Any]) -> None:
        if not event_ids:
            return
        outbox = self.tables.outbox
        await session.execute(
            update(outbox)
            .where(outbox.c.event_id.in_(event_ids))
            .values(published_at=func.now(), attempts=outbox.c.attempts + 1)
        )

    async def _update_pending_gauge(self) -> None:
        now = asyncio.get_running_loop().time()
        if now - self._last_pending_check < 5:
            return
        self._last_pending_check = now
        outbox = self.tables.outbox
        async with self.session_factory() as session:
            pending = await session.scalar(
                select(func.count()).select_from(outbox).where(outbox.c.published_at.is_(None))
            )
        metrics.OUTBOX_PENDING.labels(self.service).set(pending or 0)

    async def purge_published(self, older_than: timedelta = timedelta(days=2)) -> int:
        outbox = self.tables.outbox
        async with self.session_factory() as session, session.begin():
            result = await session.execute(
                outbox.delete().where(
                    outbox.c.published_at.is_not(None),
                    outbox.c.published_at < datetime.now(UTC) - older_than,
                )
            )
        return int(getattr(result, "rowcount", 0) or 0)
