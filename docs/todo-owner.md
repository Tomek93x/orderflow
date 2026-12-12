# Do zrobienia przez właściciela

Rzeczy, których nie da się zrobić bez Ciebie. Do czasu ich wykonania projekt działa z fallbackiem
opisanym przy każdym punkcie.

## 1. Klucze Stripe (tryb testowy) — opcjonalne
Fallback: dostawca płatności `fake` (domyślny), z przełącznikami awarii w demo.

1. Załóż konto na https://dashboard.stripe.com (bez aktywacji płatności; wystarczy tryb testowy).
2. Developers → API keys → skopiuj **Secret key** zaczynający się od `sk_test_`.
3. Lokalnie: dopisz do `.env` `ORDERFLOW_STRIPE_API_KEY=sk_test_...` i
   `ORDERFLOW_PAYMENT_PROVIDER=stripe`, potem `docker compose up -d payments`.
4. Produkcja: polecenie w `docs/deploy.md`, sekcja „Klucze Stripe”.

Serwis odrzuca klucze inne niż `sk_test_` (twarda blokada trybu live).
