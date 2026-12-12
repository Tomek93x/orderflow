import json
import logging

import pytest

from orderflow.services.notifications.handlers import mask
from orderflow.services.orders.api import Simulation
from orderflow.shared import context
from orderflow.shared.logs import JsonFormatter


def test_json_log_line_has_service_and_correlation_id() -> None:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "hello %s", ("world",), None)
    record.order_id = "o1"
    with context.bound(correlation="abc123"):
        line = json.loads(JsonFormatter("orders").format(record))
    assert line["msg"] == "hello world"
    assert line["service"] == "orders"
    assert line["correlation_id"] == "abc123"
    assert line["order_id"] == "o1"


def test_context_is_restored() -> None:
    with context.bound(correlation="outer", sim_headers={"x-sim-payment": "decline"}):
        with context.bound(correlation="inner"):
            assert context.correlation_id() == "inner"
            assert context.sim("payment") is None
        assert context.sim("payment") == "decline"
    assert context.correlation_id() is None


def test_only_sim_headers() -> None:
    headers = {"x-sim-slow": "payments", "x-attempt": 2, "x-sim-duplicate": "1"}
    assert context.only_sim_headers(headers) == {"x-sim-slow": "payments", "x-sim-duplicate": "1"}


def test_simulation_headers() -> None:
    sim = Simulation(payment="decline", slow="inventory", broker_outage=10, duplicate=True)
    assert sim.headers() == {
        "x-sim-payment": "decline",
        "x-sim-slow": "inventory",
        "x-sim-duplicate": "1",
        "x-sim-broker-outage": "10",
    }
    assert Simulation().headers() == {}
    with pytest.raises(ValueError):
        Simulation(slow="web")


def test_mask_email() -> None:
    assert mask("demo-ab12@orderflow.test") == "d***@orderflow.test"
    assert mask(None) == "(brak adresu)"
