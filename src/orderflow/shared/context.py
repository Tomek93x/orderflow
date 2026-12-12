"""Per-request / per-message context: correlation id, causation id, simulation switches.

The context travels with the work: HTTP middleware or the consumer sets it, the logger adds it
to every line, and the outbox copies it into the headers of every event written meanwhile, so
the next service continues the same correlation id and the same demo switches.
"""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import UUID, uuid4

SIM_PREFIX = "x-sim-"

_correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)
_causation_id: ContextVar[UUID | None] = ContextVar("causation_id", default=None)
_simulation: ContextVar[Mapping[str, str] | None] = ContextVar("simulation", default=None)
_attempt: ContextVar[int] = ContextVar("attempt", default=0)
_event_id: ContextVar[UUID | None] = ContextVar("event_id", default=None)


def new_correlation_id() -> str:
    return uuid4().hex


def correlation_id() -> str | None:
    return _correlation_id.get()


def causation_id() -> UUID | None:
    return _causation_id.get()


def current_event_id() -> UUID | None:
    return _event_id.get()


def simulation() -> Mapping[str, str]:
    return _simulation.get() or {}


def sim(name: str) -> str | None:
    """Value of one demo switch, e.g. ``sim("payment")`` reads header ``x-sim-payment``."""
    return simulation().get(SIM_PREFIX + name)


def delivery_attempt() -> int:
    """0 for the first delivery of a message, 1 for the first retry, and so on."""
    return _attempt.get()


def only_sim_headers(headers: Mapping[str, object]) -> dict[str, str]:
    return {k: str(v) for k, v in headers.items() if k.startswith(SIM_PREFIX)}


@contextmanager
def bound(
    *,
    correlation: str | None,
    causation: UUID | None = None,
    sim_headers: Mapping[str, str] | None = None,
    attempt: int = 0,
    event_id: UUID | None = None,
) -> Iterator[None]:
    tokens = (
        _correlation_id.set(correlation),
        _causation_id.set(causation),
        _simulation.set(dict(sim_headers or {})),
        _attempt.set(attempt),
        _event_id.set(event_id),
    )
    try:
        yield
    finally:
        _correlation_id.reset(tokens[0])
        _causation_id.reset(tokens[1])
        _simulation.reset(tokens[2])
        _attempt.reset(tokens[3])
        _event_id.reset(tokens[4])
