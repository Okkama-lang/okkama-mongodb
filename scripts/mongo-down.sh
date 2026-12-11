#!/usr/bin/env bash
# Stops the test servers; --remove also deletes the containers and their data.
set -euo pipefail
for NAME in "${MONGODB_CONTAINER:-okkama-mongodb-test}" "${MONGODB_STANDALONE_CONTAINER:-okkama-mongodb-standalone}"; do
    if [[ "${1:-}" == "--remove" ]]; then
        docker rm -f "$NAME" >/dev/null 2>&1 || true
    else
        docker stop "$NAME" >/dev/null 2>&1 || true
    fi
done
