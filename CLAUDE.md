# CLAUDE.md — zasady pracy w projekcie OrderFlow

## Cel projektu
OrderFlow to projekt portfolio: system zamówień oparty na zdarzeniach, z demo dla rekrutera.

- **4 serwisy** (FastAPI, async): `orders`, `inventory`, `payments`, `notifications`. Każdy ma
  **własną bazę** (osobna baza i rola we wspólnym Postgresie) i nie czyta cudzych tabel.
  Komunikacja między serwisami wyłącznie przez zdarzenia w RabbitMQ.
- **Transactional outbox:** zdarzenie zapisuje się w tej samej transakcji co dane; osobny relay
  publikuje je do RabbitMQ (publisher confirms). Nigdy nie publikujemy z handlera HTTP ani
  z konsumenta bezpośrednio do brokera.
- **Idempotentni konsumenci:** tabela `processed_events` (klucz: `event_id` + konsument),
  zapis w tej samej transakcji co efekt obsługi. Retry z backoffem (kolejki opóźniające z TTL)
  i dead-letter queue po wyczerpaniu prób.
- **Saga choreograficzna:** zamówienie → rezerwacja towaru → płatność → potwierdzenie.
  Kompensacja: zwolnienie rezerwacji, anulowanie zamówienia.
- **Kontrakty:** wersjonowane schematy zdarzeń (Pydantic) w `orderflow.contracts`; snapshot
  JSON Schema w repo pilnuje zgodności (test).
- **Płatności:** dostawca `fake` (przełączniki awarii) i `stripe` (tryb testowy, klucze od
  właściciela; bez kluczy działa `fake`).
- **Obserwowalność:** logi JSON z `correlation_id` przez wszystkie serwisy, metryki Prometheus.
- **Demo (`web`):** sklep HTMX + Tailwind (jasny/ciemny), konto demo jednym kliknięciem,
  panel na żywo (SSE) z osią czasu zdarzeń, przełączniki symulacji awarii, strona
  „Jak to działa”, limity dla gości, nocny reset danych.

## Stack
- Python 3.12+, FastAPI, Pydantic v2 + pydantic-settings
- SQLAlchemy 2 (async, asyncpg) + Alembic (osobne migracje dla każdego serwisu)
- RabbitMQ (aio-pika), PostgreSQL
- Jinja2 + HTMX + Tailwind CSS (bez SPA)
- pytest (+ pytest-asyncio, respx, testcontainers), ruff, mypy (strict)
- Docker Compose lokalnie; Helm na k3s (wspólny Postgres z innymi projektami, RabbitMQ w chartcie)
- Środowisko dewelopera: Windows + Git Bash + Docker Desktop

## Zasady pracy
1. **Samodzielność.** Rozsądne decyzje podejmujesz sam i zapisujesz je (z uzasadnieniem)
   w podsumowaniu kroku. Rzeczy wymagające akcji właściciela (klucze Stripe, widoczność pakietu
   GHCR, hasło sudo) trafiają do `docs/todo-owner.md` z instrukcją krok po kroku; praca idzie
   dalej z fallbackiem.
2. **Małe kroki.** Jedna zmiana = jedna spójna rzecz.
3. **Testy do każdej funkcji.** Przed zakończeniem kroku:
   `pytest`, `ruff check .`, `ruff format --check .`, `mypy src tests`.
4. **Commity i push** po każdym kroku: Conventional Commits po angielsku
   (`type(scope): description`), potem `git push`. **Bez linii atrybucji** (`Co-Authored-By`,
   `Generated with Claude Code`). Nigdy nie commituj `.env` ani kluczy.
5. **Podsumowanie po kroku:** co i dlaczego, decyzje, wynik testów, otwarte kwestie.
6. **Wdrożenie na serwer tylko po zgodzie właściciela.** Sudo z hasłem: właściciel wpisuje je sam.

## Granice serwisów (obowiązkowe)
- Kod serwisu: `src/orderflow/services/<nazwa>/`. Serwis importuje tylko `orderflow.contracts`,
  `orderflow.shared` i własny pakiet; nigdy innego serwisu ani `orderflow.web`
  (pilnuje test `tests/unit/test_boundaries.py`).
- Każdy serwis ma własne modele, własną bazę (`ORDERFLOW_DATABASE_URL`) i własne migracje
  (`src/orderflow/services/<nazwa>/migrations/`).
- `web` (sklep i panel) rozmawia z serwisami przez ich HTTP API i czyta zdarzenia z brokera;
  nie dotyka ich baz.
- Zmiana zdarzenia: nowa wersja schematu (np. `OrderPlacedV2`) + upcaster ze starszej wersji;
  istniejących wersji nie zmieniamy. Po zmianie: `orderflow export-schemas`.

## Konwencje kodu
- Layout `src/`, typowanie wszędzie (mypy strict), I/O asynchroniczne.
- Konfiguracja wyłącznie przez zmienne środowiskowe (`ORDERFLOW_*`), bez sekretów w repo.
- Logi przez `logging` (formatter JSON w `orderflow.shared.logs`); nigdy `print`.
- Ścieżki i komendy muszą działać w Git Bash na Windows oraz w kontenerach Linux.

## Przydatne komendy
```bash
python -m venv .venv && source .venv/Scripts/activate   # Git Bash na Windows
pip install -e ".[dev]"
npm install && npm run build                            # Tailwind + htmx (dla web)
docker compose up --build                               # całość: http://localhost:8000
pytest                                                  # testy integracyjne wymagają Dockera
pytest -m "not integration"                             # tylko szybkie testy
ruff check . && ruff format --check . && mypy src tests
orderflow migrate orders                                # migracje jednego serwisu
orderflow export-schemas                                # snapshot JSON Schema kontraktów
```
