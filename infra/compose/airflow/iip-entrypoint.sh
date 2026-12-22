#!/usr/bin/env bash
# Writes the simple auth manager's passwords file from AIRFLOW_ADMIN_PASSWORD, then hands over
# to the image's own entrypoint. The password is read from the environment by Python, so it
# never appears on a command line, in `ps` output or in a log line.
set -euo pipefail

if [[ -n "${AIRFLOW_ADMIN_PASSWORD:-}" ]]; then
  python - <<'PY'
import json, os
path = os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"]
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as f:
    json.dump({"admin": os.environ["AIRFLOW_ADMIN_PASSWORD"]}, f)
PY
fi
unset AIRFLOW_ADMIN_PASSWORD

exec /entrypoint "$@"
