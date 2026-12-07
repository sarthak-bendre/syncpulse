#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export SYNCPULSE_PUBLIC_DEMO=1

if [[ -n ${CODESPACE_NAME:-} && -n ${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-} ]]; then
  export ALLOWED_ORIGINS="https://${CODESPACE_NAME}-3000.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN}"
fi

APP_PORT=3000 docker compose up --build -d --wait
