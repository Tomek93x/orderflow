# OrderFlow: pytania rekrutacyjne i odpowiedzi

Pytania, które mogą paść na rozmowie o tym projekcie, z krótkimi odpowiedziami opartymi na
kodzie. Ścieżki prowadzą do miejsc, które warto mieć w pamięci.

## Ogólne

**1. Opowiedz w dwóch zdaniach, czym jest OrderFlow.**
System zamówień z czterema serwisami (zamówienia, magazyn, płatności, powiadomienia), które
mają własne bazy i rozmawiają tylko przez zdarzenia w RabbitMQ; zamówienie przechodzi przez
sagę z kompensacją. Demo pokazuje na żywo każde zdarzenie i pozwala włączyć awarie
(płatność, brak towaru, brak brokera, duplikaty), żeby zobaczyć kompensację, retry, DLQ
i idempotencję.

**2. Po co mikroserwisy w tak małym systemie?**
Szczerze: w produkcji przy takiej skali wybrałbym modularny monolit. Projekt ma pokazać
problemy systemów rozproszonych, które pojawiają się dopiero przy osobnych bazach i brokerze:
spójność między serwisami, dostarczenie co najmniej raz, duplikaty, kompensację. Granice są
jednak pilnowane jak w monolicie modularnym: test `tests/unit/test_boundaries.py` zabrania
importów między serwisami.

**3. Co było najtrudniejsze?**
Rzeczy, które wychodzą dopiero w testach z prawdziwym brokerem: kolejność zdarzeń w outboxie
(`now()` jest stałe w transakcji, stąd kolumna `seq`), przełącznik „brak brokera” propagowany
na każde zdarzenie sagi (każdy krok czekał 12 s; teraz dotyczy tylko zdarzenia bez
`causation_id`), zawieszanie się zamykania aplikacji, gdy anulowało się połączenie aio-pika
w trakcie handshake'u, i uprawnienia `.erlang.cookie` po restarcie RabbitMQ w k3s.

## Outbox i dostarczanie

**4. Jaki problem rozwiązuje transactional outbox?**
Dual write: baza i broker to dwa systemy bez wspólnej transakcji. Zdarzenie trafia do tabeli
`outbox` w tej samej transakcji co zmiana danych (`orderflow/shared/outbox.py`), a relay
(`shared/relay.py`) publikuje je osobno i oznacza jako wysłane dopiero po potwierdzeniu
brokera (publisher confirms).

**5. Jaką gwarancję daje outbox i co z duplikatami?**
At-least-once: relay może wysłać zdarzenie i paść przed oznaczeniem go jako wysłane. Dlatego
konsumenci są idempotentni: `processed_events(event_id, consumer)` z `ON CONFLICT DO NOTHING`
w tej samej transakcji co efekt obsługi (`shared/consumer.py`). Ack wysyłam po commicie;
jeśli proces padnie między commitem a ackiem, broker dostarczy wiadomość ponownie, a wpis
w `processed_events` sprawi, że zostanie zignorowana.

**6. Czy można uruchomić kilka relayów?**
Tak, `SELECT … FOR UPDATE SKIP LOCKED` sprawia, że repliki biorą rozłączne paczki. Kolejność
jest globalna tylko w obrębie jednej paczki; saga i tak nie zależy od kolejności między
zamówieniami, a w obrębie zamówienia kolejne zdarzenie powstaje dopiero po obsłudze
poprzedniego.

**7. Jak relay dowiaduje się o nowych zdarzeniach?**
`LISTEN orderflow_outbox`: `add_event` wykonuje `pg_notify`, a Postgres dostarcza
powiadomienie dopiero po commicie, więc relay nie szuka wiersza, którego jeszcze nie widać.
Zapasowo sprawdza tabelę co 5 s (utracone powiadomienie, zerwane połączenie). Wcześniej było
odpytywanie co 200 ms, co na współdzielonym serwerze kosztowało CPU przy zerowym ruchu.

**8. Alternatywy dla outboxa?**
CDC (Debezium czyta WAL i publikuje): brak kodu relaya i odpytywania, ale dodatkowa
infrastruktura (Kafka Connect). Listen-to-yourself: publikacja, a stan zapisuje konsument
własnego zdarzenia. Event sourcing: zdarzenia są stanem. Przy jednym Postgresie i czterech
serwisach outbox jest najprostszy.

**9. Co się dzieje, gdy RabbitMQ leży?**
Zamówienia dalej się zapisują (HTTP nie zależy od brokera), zdarzenia czekają w outboxie,
relay przechodzi w wykładniczy backoff do 10 s, a metryka długości outboxa rośnie. Po powrocie
brokera relay wysyła zaległości. Test `test_outbox.py` wstrzymuje kontener RabbitMQ
(`docker pause`) i sprawdza, że nic nie ginie.

## Konsumenci, retry i DLQ

**10. Jak działają ponowienia?**
Kolejki opóźniające `<serwis>.events.retry.N` z TTL (1 s, 4 s, 10 s), które przez
dead-letter exchange wracają do kolejki głównej. Numer próby jest w nagłówku `x-attempt`.
Konsument nie śpi i nie blokuje innych wiadomości, a oczekująca próba przeżywa restart.

**11. Kiedy wiadomość trafia do DLQ?**
Po wyczerpaniu prób albo od razu dla wiadomości nie do odczytania (zły JSON, nieznany typ):
nie ma sensu jej ponawiać. Z DLQ można wiadomości przenieść z powrotem:
`orderflow dlq-replay <serwis>`. Metryka `dead_lettered` pozwala ustawić alert.

**12. Błąd chwilowy czy trwały?**
Dostawca płatności rozróżnia odmowę (trwała: `payment.failed`, kompensacja) od błędu
chwilowego (timeout, 5xx: wyjątek → retry). Przy płatnościach ponowienie jest bezpieczne
dzięki kluczowi idempotencji u dostawcy (`Idempotency-Key` w Stripe = id zamówienia).

**13. Dlaczego prefetch i ack po commicie?**
Prefetch ogranicza liczbę nieobsłużonych wiadomości na konsumenta (backpressure). Ack po
commicie oznacza, że broker usunie wiadomość dopiero, gdy efekt jest trwały.

## Saga

**14. Jak wygląda saga i kompensacja?**
`order.placed` → magazyn rezerwuje (`stock.reserved` albo `stock.reservation_failed`) →
płatności obciążają kartę (`payment.succeeded` / `payment.failed`) → zamówienie potwierdzone
albo anulowane. Kompensacja po odrzuconej płatności: magazyn zwalnia rezerwację
(`stock.released`), zamówienie przechodzi w `cancelled`, powiadomienia wysyłają e-mail.

**15. Choreografia czy orkiestracja, i dlaczego?**
Choreografia: każdy serwis reaguje na zdarzenia, brak centralnego koordynatora, łatwo dodać
nowego konsumenta. Wada: przepływ jest rozproszony w kodzie. Łagodzę to panelem ze ścieżką
zdarzeń, `correlation_id` w logach i testem, że mapa konsumentów w UI zgadza się
z handlerami. Przy dłuższych procesach, timeoutach biznesowych („anuluj, jeśli płatność nie
przyjdzie w 15 min”) wybrałbym orkiestrację z jawną maszyną stanów (Temporal, Step Functions).

**16. Jak uniknąć overbookingu przy równoległych zamówieniach?**
Rezerwacja blokuje wiersze produktów (`SELECT … FOR UPDATE`) w posortowanej kolejności SKU,
co zapobiega zakleszczeniom przy zamówieniach z wieloma pozycjami. Test „brak towaru”
zamawia więcej sztuk niż jest na stanie i sprawdza, że płatność nie startuje; testu
współbieżnych zamówień jeszcze nie ma (dobry kandydat na następny krok).

**17. Co, jeśli zdarzenia przyjdą w złej kolejności?**
Handlery sprawdzają stan: np. `payment.failed` dla zamówienia już anulowanego nic nie zmienia,
a zwolnienie rezerwacji jest idempotentne. Przejścia stanów są jednokierunkowe
(`pending` → `confirmed`/`cancelled`).

**18. Co z podwójnym kliknięciem „Zamawiam”?**
Nagłówek `Idempotency-Key` (unikalny indeks w `orders`): drugie żądanie zwraca istniejące
zamówienie (200 zamiast 201), bez nowego zdarzenia.

## Kontrakty i ewolucja

**19. Jak wersjonujesz zdarzenia?**
Koperta ma `event_type` i `version`; rejestr (`contracts/registry.py`) zna wszystkie wersje,
a upcastery podnoszą starsze do najnowszej (`OrderPlaced` v1 → v2 z `customer_email`).
Istniejących wersji się nie zmienia. Migawka JSON Schema w repo i test wychwytują
przypadkową zmianę kontraktu.

**20. Jak wdrożyć zmianę zdarzenia bez przestoju?**
Najpierw konsumenci, którzy rozumieją nową wersję (upcaster), potem producent, który ją
wysyła. Zmiany tylko dodające (nowe pole opcjonalne) nie wymagają nowej wersji.

## Obserwowalność i demo

**21. Jak śledzisz jedno zamówienie przez cztery serwisy?**
`correlation_id` (= id zamówienia) jest w kopercie każdego zdarzenia, przechodzi przez
`contextvars` do logów JSON (`shared/logs.py`) i nagłówka HTTP `X-Correlation-ID`.
`causation_id` wskazuje zdarzenie, które spowodowało dane, więc da się odtworzyć drzewo.
Panel na żywo dostaje rekordy z osobnej wymiany `orderflow.trace`.

**22. Dlaczego telemetria panelu idzie osobną wymianą?**
Żeby nie mieszać jej z logiką biznesową: publikacja śladu jest best-effort (krótki timeout,
błąd tylko w logu) i nigdy nie blokuje sagi. Web zapisuje ślady i rozsyła je przez SSE.

**23. Jak symulacje awarii nie przeszkadzają innym gościom?**
Przełączniki jadą w nagłówkach `x-sim-*` tylko z danym zamówieniem; `contextvars` przenoszą
je na zdarzenia tworzone podczas obsługi. Globalnych przełączników nie ma.

**24. SSE czy WebSocket?**
Komunikacja jest jednokierunkowa (serwer → przeglądarka), więc SSE wystarcza: zwykły HTTP,
automatyczne wznawianie w przeglądarce, działa przez Traefika bez konfiguracji. Liczba
równoczesnych strumieni na gościa jest ograniczona.

**25. Jakie metryki są najważniejsze?**
Długość outboxa (`orderflow_outbox_pending`: rośnie = broker lub relay ma problem),
nieudane publikacje, zdarzenia przetworzone według wyniku (w tym ponowienia i DLQ) i czas
obsługi zdarzenia (histogram). Brakuje opóźnienia od zapisu do publikacji; to byłaby
następna metryka.

## Testy

**26. Jak testujesz całą sagę?**
`tests/harness.py` uruchamia cztery serwisy w jednym procesie na prawdziwym Postgresie
i RabbitMQ (testcontainers), z osobnym vhostem na test i krótkimi opóźnieniami retry.
Testy czekają na stan (np. zamówienie `confirmed` i wysłany e-mail), a nie na `sleep`.

**27. Jak testujesz idempotencję?**
To samo zdarzenie publikowane dwa razy (oraz przełącznik „duplikat” w relayu): efekt jeden,
a w śladzie widać `duplicate_ignored`.

**28. Czego brakuje w testach?**
Testów obciążeniowych (np. Locust: ile zamówień na sekundę, zanim rośnie outbox) i chaos
testów na klastrze (zabicie poda w trakcie obsługi). Testy kontraktów są tylko po stronie
schematów, bez narzędzia typu Pact.

## Wdrożenie

**29. Jak wygląda wdrożenie?**
Chart Helm: pięć Deploymentów z migracjami w init containerach, RabbitMQ jako StatefulSet
z PVC, NetworkPolicy (do serwisów tylko z przestrzeni nazw, do web tylko z Traefika),
CronJob z nocnym resetem, cert-manager dla HTTPS. Wspólny Postgres z osobną bazą i rolą na
serwis. Sekrety tylko w Secret Kubernetes, przesyłane przez stdin SSH. Panel RabbitMQ nie ma
Ingressu: dostęp przez `kubectl port-forward` i tunel SSH.

**30. Jak zmieściłeś się w 1,5 GiB?**
Jeden obraz dla wszystkich komponentów, jeden proces na serwis (HTTP + relay + konsument),
limity 192 MiB na serwis i 384 MiB dla RabbitMQ z `vm_memory_high_watermark` 200 MiB.
Zmierzone zużycie: ok. 70 MiB na serwis i ok. 90 MiB RabbitMQ.

**31. Co byś zmienił przy prawdziwym ruchu?**
Osobne Deploymenty dla relaya i konsumenta (niezależne skalowanie), więcej replik web
z limitami w Redisie zamiast w pamięci, klaster RabbitMQ z kolejkami quorum, alerty na
długość outboxa i DLQ, tracing OpenTelemetry zamiast własnego śladu, sprzątanie
`processed_events` po czasie dłuższym niż maksymalne okno ponowień.
