# OrderFlow

[![CI](https://github.com/Tomek93x/orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Tomek93x/orderflow/actions/workflows/ci.yml)

**Zamówienie, które przechodzi przez cztery serwisy, i widać każdy krok.** OrderFlow to
sterowany zdarzeniami system zamówień: cztery asynchroniczne serwisy FastAPI (zamówienia,
magazyn, płatności, powiadomienia), każdy z własną bazą, rozmawiają wyłącznie przez RabbitMQ.
Saga choreograficzna z kompensacją, transactional outbox, idempotentni konsumenci, ponowienia
z backoffem i dead-letter queue. Wszystko widać na żywo w panelu ze ścieżką zdarzeń.

**Demo:** https://orderflow.tomaszherman.eu. Konto demo jednym kliknięciem, bez rejestracji;
płatności są symulowane, dane wracają do stanu początkowego co noc.

![Zamówienie z ponowieniami na żywo](docs/screenshots/order-retry-live.png)

## Co potrafi

- **Sklep** (HTMX + Tailwind, tryb jasny i ciemny, wersja mobilna): produkty ze stanami
  magazynowymi, koszyk, zamówienie z kluczem idempotencji, konto demo jednym kliknięciem.
- **Panel na żywo** (Server-Sent Events): oś czasu zdarzeń zamówienia przez wszystkie serwisy,
  z animacją przepływu między serwisami; osobny widok wszystkich zamówień w systemie.
- **Przełączniki awarii dla jednego zamówienia** (jadą w nagłówkach `x-sim-*` razem ze
  zdarzeniami, więc nie przeszkadzają innym gościom):

  | Przełącznik | Co widać |
  |---|---|
  | awaria płatności | `payment.failed` → zwolnienie rezerwacji → anulowanie zamówienia (kompensacja) |
  | brak towaru | `stock.reservation_failed` → anulowanie, płatność nie jest pobierana |
  | chwilowy błąd dostawcy | 2 nieudane próby, ponowienia po 1 s i 4 s, potem sukces |
  | serwer poczty nie działa | 3 ponowienia i wiadomość ląduje w DLQ; zamówienie jest potwierdzone |
  | duplikat zdarzenia | relay wysyła każde zdarzenie dwa razy, konsumenci ignorują kopie |
  | chwilowy brak RabbitMQ | zdarzenie czeka 12 s w outboxie i wychodzi, gdy broker „wraca” |
  | wolny serwis | +4 s na obsługę zdarzenia w wybranym serwisie |

- **„Jak to działa”**: diagram architektury i opis wzorców; **stan systemu**: oczekujące
  zdarzenia w outboxach, kolejki, DLQ.
- **Operacje**: logi JSON z `correlation_id` we wszystkich serwisach, metryki Prometheus
  (opublikowane/przetworzone zdarzenia, ponowienia, DLQ, długość outboxa, czas obsługi),
  limity zapytań dla gości, nocny reset danych demo.

| | |
|---|---|
| ![Sklep](docs/screenshots/shop.png) | ![Koszyk z przełącznikami awarii](docs/screenshots/cart.png) |
| ![Kompensacja](docs/screenshots/order-compensation.png) | ![Duplikaty w trybie ciemnym](docs/screenshots/order-duplicate-dark.png) |
| ![Panel na żywo](docs/screenshots/live.png) | ![Jak to działa](docs/screenshots/how-it-works.png) |

## Architektura

```mermaid
flowchart LR
    user([Gość]) -->|HTTPS| web[web<br/>sklep + panel SSE]
    web -->|REST| orders
    web -->|REST| inventory
    web -. trace .- trace[(orderflow.trace)]

    subgraph services [Serwisy]
        orders[orders]
        inventory[inventory]
        payments[payments]
        notifications[notifications]
    end

    orders --- odb[(orderflow_orders)]
    inventory --- idb[(orderflow_inventory)]
    payments --- pdb[(orderflow_payments)]
    notifications --- ndb[(orderflow_notifications)]

    orders <-->|outbox → relay| ex{{RabbitMQ<br/>orderflow.events}}
    inventory <--> ex
    payments <--> ex
    notifications <--> ex
    payments -.->|fake / Stripe test| psp[(dostawca płatności)]
```

Każdy serwis to jeden proces: API HTTP, **relay outboxa** i **konsument** w tym samym
kontenerze (osobne zadania asyncio). Serwisy nie znają nawzajem swoich baz ani adresów,
łączy je tylko pakiet `contracts` ze schematami zdarzeń.

| Element | Szczegóły |
|---|---|
| Wymiana | topic exchange `orderflow.events`, klucz routingu = typ zdarzenia (`order.placed`…) |
| Kolejki serwisu | `<serwis>.events`, opóźnienia `<serwis>.events.retry.N` (TTL → powrót), DLQ `<serwis>.events.dlq` |
| Zdarzenia | koperta (`event_id`, `version`, `correlation_id`, `causation_id`) + wersjonowany payload Pydantic; upcastery (`OrderPlaced` v1 → v2) |
| Telemetria panelu | osobna wymiana `orderflow.trace` (best-effort, nie wpływa na sagę) |

## Przepływ zamówienia (saga)

```mermaid
sequenceDiagram
    autonumber
    participant O as orders
    participant I as inventory
    participant P as payments
    participant N as notifications
    O->>O: zapis zamówienia + order.placed w outboxie (1 transakcja)
    O-)I: order.placed
    O-)N: order.placed (adres e-mail)
    I->>I: rezerwacja (SELECT … FOR UPDATE)
    alt towar dostępny
        I-)P: stock.reserved
        P->>P: obciążenie karty (retry przy błędzie chwilowym)
        alt płatność OK
            P-)O: payment.succeeded
            O-)I: order.confirmed (rezerwacja → sprzedaż)
            O-)N: order.confirmed → e-mail
        else płatność odrzucona
            P-)I: payment.failed → zwolnienie rezerwacji (stock.released)
            P-)O: payment.failed → order.cancelled
            O-)N: order.cancelled → e-mail
        end
    else brak towaru
        I-)O: stock.reservation_failed → order.cancelled
        I-)P: stock.reservation_failed (płatność nie startuje)
    end
```

## Decyzje techniczne

**Dlaczego transactional outbox.** Zapis do bazy i publikacja do brokera to dwa systemy, więc
„zapisz, potem wyślij” gubi zdarzenia przy awarii między krokami, a „wyślij, potem zapisz”
publikuje zdarzenia z wycofanych transakcji. Outbox zapisuje zdarzenie w tej samej transakcji
co zmianę stanu; osobny relay wysyła je z potwierdzeniem brokera (publisher confirms) i dopiero
wtedy oznacza jako wysłane. Gwarancja to at-least-once, dlatego konsumenci są idempotentni
(tabela `processed_events` w tej samej transakcji co obsługa; ack po commicie). Relay używa
`FOR UPDATE SKIP LOCKED` (można uruchomić kilka replik) i kolejności po kolumnie `seq`
(`now()` jest takie samo dla wszystkich wierszy jednej transakcji). Budzi go `LISTEN/NOTIFY`
Postgresa, więc nie odpytuje tabeli kilka razy na sekundę.

**Dlaczego choreografia, a nie orkiestracja.** Saga ma cztery kroki i jedną ścieżkę
kompensacji; każdy serwis reaguje na zdarzenia, które go dotyczą, i nikt nie musi znać całego
procesu. Brak centralnego orkiestratora to brak pojedynczego punktu awarii i mniejsze
sprzężenie, a dodanie serwisu (np. wysyłki) nie wymaga zmian w pozostałych. Ceną jest to, że
przepływ trudniej zobaczyć w kodzie, dlatego jest panel ze ścieżką zdarzeń, `correlation_id`
w logach i test, który sprawdza, że mapa „kto konsumuje co” zgadza się z handlerami. Przy
kilkunastu krokach, timeoutach biznesowych albo warunkowych gałęziach wybrałbym orkiestrację
(np. Temporal) z jawną maszyną stanów.

**RabbitMQ zamiast Kafki.** Potrzebne są kolejki zadań z potwierdzeniami per wiadomość,
routing po typie zdarzenia, opóźnione ponowienia i DLQ: RabbitMQ daje to wbudowane (TTL +
dead-letter exchange), a Kafka wymagałaby topiców retry i własnej logiki. Ruch jest mały,
a nie potrzebuję odtwarzania historii ani event sourcingu, które są mocną stroną Kafki.
RabbitMQ zużywa też ok. 90 MiB RAM zamiast kilkuset MiB dla Kafki, co ma znaczenie na
współdzielonym serwerze z limitem 1,5 GiB dla całego projektu.

**Inne decyzje:**
- **Baza na serwis** (osobne role, jeden współdzielony Postgres): serwis nie może przeczytać
  cudzej tabeli; migracje Alembic osobno dla każdego serwisu.
- **Ponowienia przez kolejki opóźniające** (TTL + dead-letter z powrotem do kolejki głównej)
  zamiast `sleep` w konsumencie: konsument nie blokuje się, a próba przeżywa restart.
- **Symulacje w nagłówkach wiadomości**, a nie globalne przełączniki: dwóch gości może
  jednocześnie oglądać sukces i awarię. Kontekst (`contextvars`) przenosi je na zdarzenia
  wysyłane w trakcie obsługi.
- **Pieniądze w groszach** (`int`), czas w UTC, `correlation_id` = id zamówienia.
- **Dostawca płatności za interfejsem**: `fake` (z trybami awarii) i Stripe w trybie testowym
  (PaymentIntents z kluczem idempotencji; klucze `sk_live_` są odrzucane przy starcie).
- **Jeden obraz Dockera** dla wszystkich komponentów; komenda wybiera serwis
  (`orderflow serve orders`).

## Uruchomienie

```bash
docker compose up --build    # http://localhost:8090, RabbitMQ: http://localhost:15673
```

Bez Dockera dla aplikacji (Postgres i RabbitMQ z compose):

```bash
python -m venv .venv && .venv/Scripts/activate    # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"
npm ci && npm run build                           # CSS Tailwind i HTMX
docker compose up -d postgres rabbitmq
orderflow migrate orders && orderflow serve orders  # analogicznie inventory, payments, notifications, web
```

Narzędzia: `orderflow reset-demo`, `orderflow dlq-replay <serwis>`, `orderflow export-schemas`.

## Testy

```bash
pytest                         # 67 testów, pokrycie 81%; integracyjne startują Postgres i RabbitMQ (testcontainers)
ruff check . && ruff format --check . && mypy src tests
```

| Zakres | Co sprawdza |
|---|---|
| jednostkowe | kontrakty i upcastery, migawka JSON Schema, granice serwisów (brak importów między nimi), dostawcy płatności (Stripe przez respx), limity, prezentacja osi czasu |
| outbox | zdarzenie tylko przy commicie, kolejność, nagłówki, **broker niedostępny** (wstrzymany kontener, relay czeka i wysyła po powrocie), wybudzanie przez NOTIFY |
| konsument | **to samo zdarzenie dwa razy** → jedna obsługa, ponowienia, DLQ, wiadomość nie do odczytania, ponowne przetworzenie DLQ |
| e2e sagi | cztery serwisy w jednym procesie na prawdziwym brokerze i bazach: sukces, **kompensacja** po odrzuconej płatności, brak towaru (prawdziwy i symulowany), ponowienia, duplikaty, DLQ powiadomień, wolny serwis, klucz idempotencji |
| migracje | schemat po migracjach = modele (dla 5 baz) |
| web | strony, CSRF, własność zamówień, limity gości |

CI (GitHub Actions): lint i typy, testy z testcontainers, walidacja chartu Helm (kubeconform),
obraz w GHCR.

## Wdrożenie

Chart Helm (`deploy/helm/orderflow`) na serwerze k3s: pięć Deploymentów (migracje w init
containerach), RabbitMQ jako StatefulSet z panelem dostępnym tylko przez `port-forward`,
NetworkPolicy, CronJob z nocnym resetem, HTTPS przez cert-manager. Limity pamięci łącznie
ok. 1,35 GiB. Szczegóły: [docs/deploy.md](docs/deploy.md).

## Struktura

```
src/orderflow/
  contracts/      # zdarzenia (Pydantic), rejestr wersji, upcastery, JSON Schema
  shared/         # outbox, relay, konsument, broker, logi, metryki, runtime serwisu
  services/
    orders/ inventory/ payments/ notifications/   # modele, handlery, API, migracje
  web/            # sklep, panel SSE, oś czasu, limity, szablony
tests/            # unit/, integration/ (testcontainers), harness.py (cały system w procesie)
deploy/           # compose/, helm/, scripts/
docs/             # deploy.md, interview.md, screenshots/
```
