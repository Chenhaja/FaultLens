#!/usr/bin/env bash
# Explicitly build and start FaultLens alongside the pinned QuickPizza CNB stack.
set -euo pipefail
umask 077

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${FAULTLENS_ENV_FILE:-${ROOT}/.env.real-model}"
if [[ -f "$ENV_FILE" ]]; then
  chmod 600 -- "$ENV_FILE"
  if [[ "$(stat -c '%a' -- "$ENV_FILE")" != 600 ]]; then
    printf '%s\n' 'FaultLens env file must have mode 600; run chmod 600 .env.real-model.' >&2
    exit 1
  fi
  # Normalize Windows CRLF before sourcing this trusted deployment shell file.
  sed -i 's/\r$//' "$ENV_FILE"
  set -a
  . "$ENV_FILE"
  set +a
fi
RUNTIME="${FAULTLENS_RUNTIME_DIR:-${ROOT}/.runtime/faultlens}"
QUICKPIZZA="${QUICKPIZZA_RUNTIME_DIR:-${ROOT}/.runtime/quickpizza}"
REPOSITORY="https://cnb.cool/dlmycc/faultlens-demo-env.git"
REVISION="${FAULTLENS_SOURCE_REVISION:-}"

if [[ ! "$REVISION" =~ ^[0-9a-f]{40}$ ]]; then
  printf '%s\n' 'FAULTLENS_SOURCE_REVISION must be an explicitly reviewed 40-character commit SHA.' >&2
  exit 1
fi
if [[ ! -d "$QUICKPIZZA/.git" ]] || [[ ! -f "$QUICKPIZZA/compose.grafana-local-stack.monolithic.yaml" ]]; then
  printf '%s\n' 'Pinned QuickPizza Compose checkout is missing; this script does not initialize or modify it.' >&2
  exit 1
fi

if [[ ! -e "$RUNTIME" ]]; then
  mkdir -p -- "$(dirname -- "$RUNTIME")"
  git init --quiet "$RUNTIME"
  git -C "$RUNTIME" remote add origin "$REPOSITORY"
  git -C "$RUNTIME" fetch --depth=1 origin "$REVISION"
  git -C "$RUNTIME" checkout --quiet --detach FETCH_HEAD
fi
if [[ ! -d "$RUNTIME/.git" ]] ||
   [[ "$(git -C "$RUNTIME" remote get-url origin)" != "$REPOSITORY" ]] ||
   [[ "$(git -C "$RUNTIME" rev-parse HEAD)" != "$REVISION" ]] ||
   [[ -n "$(git -C "$RUNTIME" status --porcelain)" ]]; then
  printf '%s\n' 'FaultLens source checkout identity or clean-worktree check failed; no reset or overwrite was attempted.' >&2
  exit 1
fi
if [[ ! -s "$RUNTIME/.local/deepseek-v41/tokenizer.json" ]]; then
  printf '%s\n' 'The separately verified V4.1 tokenizer artifact must be provisioned at .local/deepseek-v41/tokenizer.json before building.' >&2
  exit 1
fi

# Require the values that the Compose file interpolates without printing them.
for name in QUICKPIZZA_DB_PASSWORD GRAFANA_ADMIN_PASSWORD \
  FAULTLENS_DB_PASSWORD FAULTLENS_AUTH_USER FAULTLENS_AUTH_PASSWORD \
  FAULTLENS_MODEL_URL FAULTLENS_MODEL_NAME FAULTLENS_MODEL_API_KEY \
  FAULTLENS_MODEL_THINKING FAULTLENS_MODEL_ALLOW_EGRESS FAULTLENS_PUBLIC_ORIGINS \
  FAULTLENS_MAX_INPUT_TOKENS FAULTLENS_MAX_OUTPUT_TOKENS \
  FAULTLENS_MODEL_CONTEXT_TOKENS FAULTLENS_TOKEN_RESERVE \
  PGADMIN_DEFAULT_EMAIL PGADMIN_DEFAULT_PASSWORD; do
  if [[ -z "${!name:-}" ]]; then
    printf 'Missing required CNB environment variable: %s\n' "$name" >&2
    exit 1
  fi
done
if ! python3 -c 'import json, os, sys; value = json.loads(os.environ["FAULTLENS_PUBLIC_ORIGINS"]); sys.exit(0 if isinstance(value, list) and value and all(isinstance(item, str) and item for item in value) else 1)' 2>/dev/null; then
  printf '%s\n' 'FAULTLENS_PUBLIC_ORIGINS must be a non-empty JSON array of non-empty strings.' >&2
  exit 1
fi
if [[ ! "$QUICKPIZZA_DB_PASSWORD" =~ ^[0-9a-fA-F]{32,}$ ]] ||
   [[ ! "$FAULTLENS_DB_PASSWORD" =~ ^[0-9a-fA-F]{32,}$ ]]; then
  printf '%s\n' 'Database passwords must each be at least 32 random hexadecimal characters.' >&2
  exit 1
fi

COMPOSE=(docker compose --project-name quickpizza-cnb --project-directory "$QUICKPIZZA" --env-file /dev/null
  -f "$QUICKPIZZA/compose.grafana-local-stack.monolithic.yaml"
  -f "$ROOT/compose.override.yaml"
  -f "$ROOT/compose.faultlens.yaml")
export FAULTLENS_SOURCE_DIR="$RUNTIME"
"${COMPOSE[@]}" config --quiet
"${COMPOSE[@]}" up -d --build faultlens-db faultlens-migrate faultlens-api faultlens-worker pgadmin
"${COMPOSE[@]}" ps -a
printf '%s\n' \
  'FaultLens and pgAdmin Compose start command completed; health and functionality are not thereby verified.' \
  'FaultLens API and pgAdmin preview ports are published; the dedicated databases remain private.' \
  'Restrict CNB preview access. Never publish resolved Compose configuration or container environment.'
