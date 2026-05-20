#!/usr/bin/env bash
set -euo pipefail

DB_PATH="${1:-./council.db}"
SCHEMA="$(dirname "$0")/../spec/schema-v2.sql"

sqlite3 "$DB_PATH" < "$SCHEMA" >/dev/null
echo "Initialized $DB_PATH"
