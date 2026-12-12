# Wdrożenie: docker compose i k3s (Helm)

OrderFlow działa lokalnie w docker compose, a produkcyjnie na serwerze k3s
(`orderflow.tomaszherman.eu`) obok innych projektów: korzysta ze **wspólnego Postgresa**
(namespace `infra`, osobna baza i rola dla każdego komponentu), a **RabbitMQ** ma we własnym
chartcie. Ogólny opis serwera (k3s, cert-manager, Traefik, kopie zapasowe) jest w
[repozytorium JobRadar, docs/deploy.md](https://github.com/Tomek93x/jobradar/blob/main/docs/deploy.md).

## Lokalnie: docker compose

```bash
docker compose up --build        # sklep: http://localhost:8090
```

| Usługa | Adres |
|---|---|
| sklep i panel na żywo | http://localhost:8090 |
| RabbitMQ (panel zarządzania) | http://localhost:15673 (guest/guest) |
| Postgres | `localhost:5435` (postgres/postgres; bazy `orderflow_*`, hasło = nazwa roli) |

Każdy serwis przy starcie wykonuje własne migracje (`orderflow migrate <serwis>`). Skrypt
`deploy/compose/init-databases.sh` tworzy bazy i role jak `create-app-db` na serwerze.
Metryki: port 9100 w każdym kontenerze (`docker compose exec orders curl -s localhost:9100`).

## Co trafia do klastra

| Komponent | Zasób | Uwagi |
|---|---|---|
| `orders`, `inventory`, `payments`, `notifications` | Deployment + Service (ClusterIP) | init container `orderflow migrate <serwis>`; w kontenerze HTTP, relay outboxa i konsument |
| `web` | Deployment + Service + Ingress | jedyny komponent publiczny; 1 replika (limity i hub SSE w pamięci procesu) |
| RabbitMQ | StatefulSet + PVC 1 GiB | `rabbitmq:4.1-management-alpine`, panel zarządzania tylko przez `port-forward` |
| Nocny reset demo | CronJob 3:30 (Europe/Warsaw) | `orderflow reset-demo` woła `/internal/reset` każdego serwisu (token) |
| NetworkPolicy | 2 polityki | do podów tylko z tej przestrzeni nazw; do `web` dodatkowo Traefik z `kube-system` |
| Bazy | wspólny Postgres (`infra`) | `orderflow_orders`, `orderflow_inventory`, `orderflow_payments`, `orderflow_notifications`, `orderflow_web` |

**Pamięć (limity):** 5 × 192 MiB + RabbitMQ 384 MiB ≈ 1,35 GiB (plus 96 MiB na chwilę dla
nocnego joba). Zmierzone na k3d: ok. 70 MiB na serwis i ok. 90 MiB RabbitMQ.

**CPU w spoczynku:** relay nie odpytuje tabeli kilka razy na sekundę: budzi go
`LISTEN/NOTIFY` Postgresa (NOTIFY wysyłany przy commicie), a zapasowe sprawdzenie jest co 5 s.
RabbitMQ ma wyłączone aktywne czekanie schedulerów Erlanga (`+sbwt none`), a sondy
readiness/liveness to proste połączenia TCP: `rabbitmq-diagnostics` uruchamia przy każdym
wywołaniu całą maszynę Erlanga, co na produkcji trzymało bezczynny broker na 0,2–0,5 CPU.

## Produkcja: pierwsze wdrożenie

Wymagania (już spełnione na serwerze): k3s, cert-manager z `ClusterIssuer` `letsencrypt-prod`,
middleware `infra/redirect-https`, wspólny Postgres, skrypt `create-app-db`. Rekord DNS `*`
wskazuje na serwer, więc `orderflow.tomaszherman.eu` działa bez zmian w DNS.

1. **Obraz:** CI publikuje `ghcr.io/tomek93x/orderflow:sha-<commit>` po każdym pushu do `main`.
   Pakiet musi być publiczny (GitHub, Packages, `orderflow`, Package settings, Change visibility),
   inaczej serwer nie pobierze obrazu bez `imagePullSecrets`.
2. **Bazy i sekrety** (z katalogu repo, Git Bash):
   ```bash
   deploy/scripts/prod-secrets.sh
   ```
   Skrypt raz generuje hasła do `.env.prod` (w `.gitignore`, uprawnienia 600), zakłada przez SSH
   pięć baz i ról (`sudo create-app-db orderflow_<komponent>`, hasło przez stdin) i tworzy Secret
   `orderflow-secrets` w przestrzeni nazw `orderflow`. Niczego nie wypisuje. Można go uruchomić
   ponownie (idempotentny).
3. **Instalacja:**
   ```bash
   deploy/scripts/deploy-prod.sh sha-<commit>
   ```
   Kopiuje chart do `~/orderflow-deploy` na serwerze i wykonuje
   `helm upgrade --install orderflow helm/orderflow -n orderflow -f helm/values-prod.yaml --set image.tag=…`.
4. **Sprawdzenie:**
   ```bash
   ssh admin@77.216.239.177 'kubectl -n orderflow get pods,certificate'
   curl -sI https://orderflow.tomaszherman.eu/health     # HTTP/2 200
   ```

## Aktualizacja i rollback

```bash
deploy/scripts/deploy-prod.sh sha-<nowy commit>
ssh admin@77.216.239.177 'helm history orderflow -n orderflow'
ssh admin@77.216.239.177 'helm rollback orderflow <rewizja> -n orderflow'
```

Migracje są tylko dodające (nowa kolumna, nowa tabela), więc stara wersja działa na nowym
schemacie i rollback nie wymaga cofania migracji. Zdarzenia też są kompatybilne wstecz:
nowa wersja schematu ma upcaster ze starszej.

## Operacje

| Co | Polecenie (na serwerze) |
|---|---|
| Panel RabbitMQ | `kubectl -n orderflow port-forward svc/orderflow-rabbitmq 15672:15672`, a na swoim komputerze `ssh -N -L 15672:127.0.0.1:15672 admin@77.216.239.177`; login z `.env.prod` (`RABBITMQ_USER`, `RABBITMQ_PASSWORD`) |
| Wiadomości w DLQ | panel RabbitMQ, kolejki `*.events.dlq` |
| Ponowne przetworzenie DLQ | `kubectl -n orderflow exec deploy/orderflow-notifications -- orderflow dlq-replay notifications` |
| Reset demo teraz | `kubectl -n orderflow create job --from=cronjob/orderflow-demo-reset reset-now` |
| Logi jednej sagi | `kubectl -n orderflow logs -l app.kubernetes.io/instance=orderflow --prefix \| grep <correlation_id>` |
| Metryki | `kubectl -n orderflow port-forward deploy/orderflow-orders 9100` → http://localhost:9100 |

## Klucze Stripe (opcjonalnie)

Bez klucza działa dostawca `fake`. Z kluczem testowym (`sk_test_…`, instrukcja w
`docs/todo-owner.md`):

```bash
echo 'ORDERFLOW_STRIPE_API_KEY=sk_test_...' >> .env.prod   # albo odkomentuj linię w pliku
deploy/scripts/prod-secrets.sh
ssh admin@77.216.239.177 "kubectl -n orderflow set env deploy/orderflow-payments ORDERFLOW_PAYMENT_PROVIDER=stripe"
```

Klucze `sk_live_` są odrzucane przy starcie serwisu.

## Test chartu na k3d

```bash
docker build -t orderflow:k3d .
k3d cluster create orderflow -p "8091:80@loadbalancer" --kubeconfig-update-default=false --wait
k3d kubeconfig get orderflow > .tools/kubeconfig && export KUBECONFIG=$PWD/.tools/kubeconfig
k3d image import orderflow:k3d -c orderflow
# Postgres z bazami jak w compose + Secret orderflow-secrets (adresy baz, RABBITMQ_*, tokeny)
helm install orderflow deploy/helm/orderflow -n orderflow --set image.repository=orderflow \
  --set image.tag=k3d --set image.pullPolicy=Never --set ingress.host=orderflow.localhost \
  --set ingress.tls.enabled=false --set config.ORDERFLOW_COOKIE_SECURE=false --wait
curl -H 'Host: orderflow.localhost' http://localhost:8091/health
```

**Wynik testu z 12.12.2026 (k3d, k3s 1.31):** wszystkie pody Ready po pierwszej instalacji
(migracje w init containerach), scenariusze przez Ingress działają (sukces, kompensacja, retry,
duplikaty, DLQ), nocny reset przechodzi przez wszystkie serwisy. Test wykrył i naprawiono:
restart RabbitMQ z trwałym wolumenem kończył się błędem uprawnień `.erlang.cookie`
(`fsGroupChangePolicy: OnRootMismatch` + init container). Po dwóch restartach brokera serwisy
same się połączyły i przetwarzały zamówienia dalej.

## Wdrożenie produkcyjne 12.12.2026

- Rewizja 1 (`sha-f9052bf`): bazy i Secret przez `prod-secrets.sh`, instalacja chartu,
  certyfikat Let's Encrypt wystawiony w ok. 45 s.
- Sprawdzone jako gość przez HTTPS: wszystkie strony 200, przekierowanie HTTP → HTTPS (308),
  nagłówki HSTS/CSP/X-Frame-Options, `/internal/reset` bez tokenu → 403, port 15672 niedostępny
  z zewnątrz, strumień SSE przez Traefika.
- Saga na produkcji (ślad zdarzeń z outboxów wszystkich serwisów):
  sukces `order.placed → stock_reserved → payment.succeeded → order.confirmed → notification.sent`;
  odrzucona płatność `… payment.failed → stock_released + order.cancelled`; brak towaru
  `order.placed → stock_reservation_failed → order.cancelled` (płatność `cancelled`, bez obciążenia).
- Rewizja 2: sondy TCP dla RabbitMQ (patrz wyżej). Po restarcie brokera serwisy połączyły się
  same, scenariusze przeszły ponownie.
