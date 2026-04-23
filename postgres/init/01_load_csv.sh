#!/bin/bash
set -euo pipefail

export PGPASSWORD="${POSTGRES_PASSWORD}"

for file in /data/csv/*.csv; do
  echo "Loading ${file}"
  psql -v ON_ERROR_STOP=1 \
    --username "${POSTGRES_USER}" \
    --dbname "${POSTGRES_DB}" \
    --command "\\copy staging.mock_data FROM '${file}' WITH (FORMAT csv, HEADER true)"
done
