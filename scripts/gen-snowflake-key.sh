#!/usr/bin/env bash
# Create a key pair for the Snowflake connector user, write the private key into .env,
# and print the public key to paste into snowflake/00_setup.sql.
# The key is unencrypted: fine for a learning project, not for production.
set -euo pipefail

mkdir -p secrets
if [ -f secrets/rsa_key.p8 ]; then
  echo "secrets/rsa_key.p8 already exists; delete it first to make a new key." >&2
  exit 1
fi

openssl genrsa 2048 2> /dev/null | openssl pkcs8 -topk8 -inform PEM -out secrets/rsa_key.p8 -nocrypt
openssl rsa -in secrets/rsa_key.p8 -pubout -out secrets/rsa_key.pub 2> /dev/null
chmod 600 secrets/rsa_key.p8

# The connector wants the key body only: no BEGIN/END lines, no line breaks.
private_key=$(grep -v "PRIVATE KEY" secrets/rsa_key.p8 | tr -d '\n')
public_key=$(grep -v "PUBLIC KEY" secrets/rsa_key.pub | tr -d '\n')

test -f .env || cp .env.example .env
if grep -q '^SNOWFLAKE_PRIVATE_KEY=' .env; then
  sed -i "s|^SNOWFLAKE_PRIVATE_KEY=.*|SNOWFLAKE_PRIVATE_KEY=${private_key}|" .env
else
  echo "SNOWFLAKE_PRIVATE_KEY=${private_key}" >> .env
fi

echo "Private key written to .env (SNOWFLAKE_PRIVATE_KEY) and secrets/rsa_key.p8."
echo
echo "Paste this public key into snowflake/00_setup.sql where it says <PUBLIC_KEY>:"
echo
echo "$public_key"
