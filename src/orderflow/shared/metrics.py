"""Prometheus metrics shared by every service (label ``service``)."""

from prometheus_client import Counter, Gauge, Histogram, start_http_server

EVENTS_PUBLISHED = Counter(
    "orderflow_events_published_total", "Events published by the outbox relay", ["service", "type"]
)
PUBLISH_FAILURES = Counter(
    "orderflow_publish_failures_total", "Failed publish attempts of the relay", ["service"]
)
OUTBOX_PENDING = Gauge("orderflow_outbox_pending", "Outbox rows not yet published", ["service"])
EVENTS_CONSUMED = Counter(
    "orderflow_events_consumed_total",
    "Messages handled by consumers, by outcome (processed, duplicate, retry, dead_letter)",
    ["service", "type", "outcome"],
)
HANDLE_SECONDS = Histogram(
    "orderflow_event_handle_seconds", "Time to handle one event", ["service", "type"]
)
HTTP_REQUESTS = Counter(
    "orderflow_http_requests_total", "HTTP requests", ["service", "method", "route", "status"]
)
HTTP_SECONDS = Histogram(
    "orderflow_http_request_seconds", "HTTP request duration", ["service", "route"]
)


def start_metrics_server(port: int) -> None:
    if port > 0:
        start_http_server(port)
