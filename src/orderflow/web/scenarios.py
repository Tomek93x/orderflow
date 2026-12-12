"""One-click demo scenarios: an order with a preset combination of failure switches."""

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Scenario:
    key: str
    title: str
    description: str
    shows: str  # which mechanism the scenario demonstrates
    tone: str  # colour of the card: emerald, rose, amber, sky, violet, slate
    simulation: dict[str, Any] = field(default_factory=dict)


SCENARIOS: dict[str, Scenario] = {
    s.key: s
    for s in (
        Scenario(
            "happy",
            "Udane zamówienie",
            "Rezerwacja towaru, płatność, potwierdzenie i e-mail do klienta.",
            "saga choreograficzna",
            "emerald",
        ),
        Scenario(
            "payment-declined",
            "Awaria płatności",
            "Karta odrzucona: magazyn zwalnia rezerwację, zamówienie zostaje anulowane.",
            "kompensacja",
            "rose",
            {"payment": "decline"},
        ),
        Scenario(
            "out-of-stock",
            "Brak towaru",
            "Magazyn nie może zarezerwować towaru: zamówienie anulowane bez obciążania karty.",
            "kompensacja",
            "rose",
            {"out_of_stock": True},
        ),
        Scenario(
            "transient",
            "Chwilowy błąd płatności",
            "Dostawca płatności dwa razy nie odpowiada; trzecia próba się udaje.",
            "retry z backoffem",
            "amber",
            {"payment": "transient"},
        ),
        Scenario(
            "dlq",
            "Trwały błąd powiadomień",
            "Serwer pocztowy nie działa: trzy ponowienia, potem dead-letter queue. "
            "Zamówienie i tak zostaje potwierdzone.",
            "DLQ",
            "amber",
            {"notify_fail": True},
        ),
        Scenario(
            "duplicate",
            "Duplikat zdarzenia",
            "Każde zdarzenie trafia do brokera dwa razy; konsumenci rozpoznają kopię.",
            "idempotencja",
            "violet",
            {"duplicate": True},
        ),
        Scenario(
            "broker-outage",
            "Chwilowy brak RabbitMQ",
            "Przez 12 s relay nie może publikować. Zamówienie jest przyjęte, zdarzenie czeka "
            "w outboxie i wychodzi, gdy broker wraca.",
            "transactional outbox",
            "sky",
            {"broker_outage": 12},
        ),
        Scenario(
            "slow",
            "Wolny serwis",
            "Serwis płatności odpowiada z kilkusekundowym opóźnieniem; reszta czeka cierpliwie.",
            "asynchroniczność",
            "slate",
            {"slow": "payments"},
        ),
    )
}
