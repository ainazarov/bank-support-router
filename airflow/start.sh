#!/bin/bash
set -euo pipefail

# A fresh metadata database has only the Admin role until FAB synchronizes standard permissions.
airflow sync-perm
if ! airflow users list --output json | python -c 'import json, sys; sys.exit(not any(u["username"] == "dispatch" for u in json.load(sys.stdin)))'; then
    airflow users create --username dispatch --role User --firstname Dispatch --lastname Operator \
        --email dispatch@example.invalid --password "$AIRFLOW_DEMO_PASSWORD"
fi

airflow scheduler &
scheduler=$!
airflow webserver &
webserver=$!
trap 'kill -TERM "$scheduler" "$webserver" 2>/dev/null || true; wait || true' EXIT
# Recreate both processes if either exits. Docker's restart policy handles recovery.
wait -n
exit 1
