# FaultLens + QuickPizza CNB

This private CNB repository runs the pinned QuickPizza telemetry demo. To add FaultLens, publish a reviewed FaultLens source commit to the `faultlens-source` branch of this repository, then set CNB personal variables before starting it.

## Required variables

Existing QuickPizza stack:

- `QUICKPIZZA_DB_PASSWORD`
- `GRAFANA_ADMIN_PASSWORD`

FaultLens source and runtime:

- `FAULTLENS_SOURCE_REVISION`: full 40-character SHA of the reviewed `faultlens-source` commit.
- Provision the separately SHA-verified DeepSeek V4.1 `tokenizer.json` at `.runtime/faultlens/.local/deepseek-v41/` after the pinned source checkout is created; do not add it to Git.
- `FAULTLENS_DB_PASSWORD`: a separate random hexadecimal password, not the QuickPizza DB password.
- `FAULTLENS_AUTH_USER` and `FAULTLENS_AUTH_PASSWORD`: restricted UI/API Basic Auth credentials.
- `FAULTLENS_MODEL_URL`, `FAULTLENS_MODEL_API_KEY`, `FAULTLENS_MODEL_NAME=deepseek-flash`, `FAULTLENS_MODEL_THINKING`, `FAULTLENS_MODEL_ALLOW_EGRESS`.
- `FAULTLENS_TEMPO_URL` (defaults to the private Compose service `http://tempo:3200`); optionally set `FAULTLENS_TEMPO_USERNAME` with `FAULTLENS_TEMPO_PASSWORD`, or `FAULTLENS_TEMPO_BEARER_TOKEN` when the Tempo endpoint requires authentication.
- `FAULTLENS_PUBLIC_ORIGINS`: JSON array of exact allowed origins, e.g. `FAULTLENS_PUBLIC_ORIGINS='["https://<preview-host>","http://<preview-host>"]'`.
- `FAULTLENS_MAX_INPUT_TOKENS`, `FAULTLENS_MAX_OUTPUT_TOKENS`, `FAULTLENS_MODEL_CONTEXT_TOKENS`, and `FAULTLENS_TOKEN_RESERVE`.
- Optionally `FAULTLENS_PREVIEW_PORT` (defaults to `8001`).

Inject credentials through CNB personal variables or a trusted shell-format `.env.real-model` beside the launcher (`FAULTLENS_ENV_FILE` overrides its path). The launcher sets this file to mode 600, normalizes CRLF to LF, then sources it with export enabled; it may override existing environment values. Only source a deployment file you trust, never enable shell tracing, and never commit secrets, `.env` files, tokenizer artifacts, or local smoke artifacts. The model endpoint must use HTTPS; no model request is made merely by starting containers.

## Start and inspect

After the base stack is already running with `bash start.sh`:

```bash
bash start-faultlens.sh
```

This builds the pinned source, starts a dedicated FaultLens PostgreSQL database, applies explicit migrations, then starts the API and one supervised Worker. Loki and Prometheus are reached only through Compose DNS (`loki:3100`, `prometheus:9090`); neither telemetry service nor either database has a host-published port. Only the configured FaultLens preview port is added. Verify the CNB preview is access-restricted before use.

The command's success is not a health, Loki smoke, or model compatibility claim. Logs may contain sensitive operational data; review locally and redact before sharing. Stop FaultLens services without deleting their database volume with:

```bash
docker compose --project-name quickpizza-cnb --project-directory .runtime/quickpizza --env-file /dev/null \
  -f .runtime/quickpizza/compose.grafana-local-stack.monolithic.yaml \
  -f compose.override.yaml -f compose.faultlens.yaml stop faultlens-api faultlens-worker faultlens-migrate faultlens-db
```

Do not run `docker compose down -v`; that deletes persistent volumes. To inspect status, use the same Compose files with `ps -a`. Never share expanded Compose config, inspect output, or process environment.
