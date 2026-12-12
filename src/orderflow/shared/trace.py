"""Best-effort publishing of :class:`TraceRecord` for the live panel."""

import logging
from typing import Any
from uuid import UUID

from orderflow.contracts import TraceKind, TraceRecord
from orderflow.shared import context
from orderflow.shared.broker import Broker, BrokerUnavailableError

log = logging.getLogger(__name__)


class Tracer:
    def __init__(self, service: str, broker: Broker | None) -> None:
        self.service = service
        self.broker = broker

    async def emit(
        self,
        kind: TraceKind,
        message: str = "",
        *,
        event_id: UUID | None = None,
        event_type: str | None = None,
        correlation_id: str | None = None,
        **data: Any,
    ) -> None:
        record = TraceRecord(
            service=self.service,
            kind=kind,
            correlation_id=correlation_id or context.correlation_id(),
            event_id=event_id or context.current_event_id(),
            event_type=event_type,
            message=message,
            data=data,
        )
        if self.broker is None:
            return
        try:
            await self.broker.publish_trace(
                f"{self.service}.{kind}", record.model_dump_json().encode()
            )
        except BrokerUnavailableError as exc:
            log.debug("trace not published", extra={"error": str(exc)})
