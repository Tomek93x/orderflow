"""Registry of event schemas by (type, version), with upcasters to the latest version.

Consumers call :func:`parse_event`: an older payload is upcast step by step (v1 -> v2 -> ...)
and validated against the newest schema, so handlers only ever see the latest model.
"""

from collections.abc import Callable
from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict

from orderflow.contracts.envelope import EventEnvelope

Upcaster = Callable[[dict[str, Any]], dict[str, Any]]


class UnknownEventError(ValueError):
    """The envelope names a type or version this build does not know."""


class Event(BaseModel):
    """Base class of every event payload. Subclasses set ``event_type`` and ``version``."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_type: ClassVar[str]
    version: ClassVar[int]


_SCHEMAS: dict[tuple[str, int], type[Event]] = {}
_UPCASTERS: dict[tuple[str, int], Upcaster] = {}


def register[E: type[Event]](cls: E) -> E:
    """Class decorator: add a schema version to the registry."""
    key = (cls.event_type, cls.version)
    if key in _SCHEMAS:
        raise ValueError(f"duplicate event schema {key}")
    _SCHEMAS[key] = cls
    return cls


def upcaster(event_type: str, from_version: int) -> Callable[[Upcaster], Upcaster]:
    """Decorator: a function turning a payload of ``from_version`` into ``from_version + 1``."""

    def decorate(fn: Upcaster) -> Upcaster:
        _UPCASTERS[(event_type, from_version)] = fn
        return fn

    return decorate


def latest(event_type: str) -> type[Event]:
    versions = [v for (t, v) in _SCHEMAS if t == event_type]
    if not versions:
        raise UnknownEventError(f"unknown event type {event_type!r}")
    return _SCHEMAS[(event_type, max(versions))]


def all_versions() -> list[type[Event]]:
    return [_SCHEMAS[k] for k in sorted(_SCHEMAS)]


def parse_event(envelope: EventEnvelope) -> Event:
    """Validate the payload, upcasting it to the latest known version first."""
    target = latest(envelope.event_type)
    if (envelope.event_type, envelope.version) not in _SCHEMAS:
        raise UnknownEventError(f"unknown version {envelope.event_type} v{envelope.version}")
    payload = dict(envelope.payload)
    version = envelope.version
    while version < target.version:
        step = _UPCASTERS.get((envelope.event_type, version))
        if step is None:
            raise UnknownEventError(f"no upcaster for {envelope.event_type} v{version}")
        payload = step(payload)
        version += 1
    return target.model_validate(payload)
