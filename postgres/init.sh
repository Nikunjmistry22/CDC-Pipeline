#!/bin/bash
# Runs once, the first time the Postgres volume is created.
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
     -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
     -v cdc_password="$CDC_DB_PASSWORD" \
     -f /opt/cdc/schema.sql
