#!/bin/sh
set -eu

while true; do
    if dbt build; then
        touch /tmp/router-dbt-ready
    else
        rm -f /tmp/router-dbt-ready
        exit 1
    fi
    sleep "${DBT_INTERVAL_SECONDS:-300}"
done
