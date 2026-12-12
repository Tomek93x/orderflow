#!/usr/bin/env bash
# First production setup: databases, roles and the Kubernetes Secret (run from the repo root).
#
# * Generates the passwords once into .env.prod (gitignored, mode 600) and reuses them later.
# * Creates one database + role per component in the shared Postgres (create-app-db on the
#   server, password on stdin) and the Secret orderflow-secrets in the namespace orderflow.
# * Nothing secret is printed or passed on a command line; values travel over SSH stdin.
# Safe to run again (create-app-db and `kubectl apply` are idempotent).
set -euo pipefail

SERVER="${SERVER:-admin@tomaszherman.eu}"
NS="${NS:-orderflow}"
ENV_FILE="${ENV_FILE:-.env.prod}"
COMPONENTS=(orders inventory payments notifications web)
PG_HOST=postgres.infra.svc.cluster.local

if [[ ! -f "$ENV_FILE" ]]; then
  umask 077
  {
    for c in "${COMPONENTS[@]}"; do echo "DB_PASSWORD_${c^^}=$(openssl rand -hex 24)"; done
    echo "RABBITMQ_USER=orderflow"
    echo "RABBITMQ_PASSWORD=$(openssl rand -hex 24)"
    echo "ORDERFLOW_SESSION_SECRET=$(openssl rand -hex 32)"
    echo "ORDERFLOW_ADMIN_TOKEN=$(openssl rand -hex 32)"
    echo "# ORDERFLOW_STRIPE_API_KEY=sk_test_...   (optional, docs/todo-owner.md)"
  } > "$ENV_FILE"
  echo "generated $ENV_FILE"
fi
set -a; # shellcheck disable=SC1090
. "./$ENV_FILE"; set +a

for c in "${COMPONENTS[@]}"; do
  var="DB_PASSWORD_${c^^}"
  printf '%s' "${!var}" | ssh "$SERVER" "sudo create-app-db orderflow_${c}"
done

{
  for c in "${COMPONENTS[@]}"; do
    var="DB_PASSWORD_${c^^}"
    echo "${c^^}_DATABASE_URL=postgresql+asyncpg://orderflow_${c}:${!var}@${PG_HOST}:5432/orderflow_${c}"
  done
  echo "RABBITMQ_USER=${RABBITMQ_USER}"
  echo "RABBITMQ_PASSWORD=${RABBITMQ_PASSWORD}"
  echo "ORDERFLOW_SESSION_SECRET=${ORDERFLOW_SESSION_SECRET}"
  echo "ORDERFLOW_ADMIN_TOKEN=${ORDERFLOW_ADMIN_TOKEN}"
  if [[ -n "${ORDERFLOW_STRIPE_API_KEY:-}" ]]; then echo "ORDERFLOW_STRIPE_API_KEY=${ORDERFLOW_STRIPE_API_KEY}"; fi
} | ssh "$SERVER" "kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f - >/dev/null \
  && kubectl -n $NS create secret generic orderflow-secrets --from-env-file=/dev/stdin --dry-run=client -o yaml \
  | kubectl apply -f -"
echo "secret orderflow-secrets ready in namespace $NS"
