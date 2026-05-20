#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COUNCIL_DB="${COUNCIL_DB:-/tmp/council.db}"
if [ ! -f "$COUNCIL_DB" ]; then
  bash scripts/init-db.sh "$COUNCIL_DB"
fi

export COUNCIL_DB
export COUNCIL_PORT="${COUNCIL_PORT:-18791}"
export COUNCIL_HOST="${COUNCIL_HOST:-127.0.0.1}"
export COUNCIL_MOCK_BEHAVIOR="${COUNCIL_MOCK_BEHAVIOR:-success}"

exec python3 -m council.server
