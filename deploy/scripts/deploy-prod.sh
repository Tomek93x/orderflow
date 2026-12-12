#!/usr/bin/env bash
# Install or upgrade OrderFlow on the server: deploy-prod.sh <image tag, e.g. sha-1a2b3c4>
set -euo pipefail
TAG="${1:?usage: deploy-prod.sh sha-<commit>}"
SERVER="${SERVER:-admin@tomaszherman.eu}"

ssh "$SERVER" 'rm -rf ~/orderflow-deploy && mkdir -p ~/orderflow-deploy'
scp -rq deploy/helm "$SERVER":orderflow-deploy/
ssh "$SERVER" "cd ~/orderflow-deploy && helm upgrade --install orderflow helm/orderflow -n orderflow \
  -f helm/values-prod.yaml --set image.tag=$TAG --wait --timeout 10m && kubectl -n orderflow get pods"
