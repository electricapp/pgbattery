#!/bin/sh
# Start a node of the test cluster with passwords: its config with `scram` in
# place of `trust`, read from where pgbattery is started, and the superuser's
# password where libpq looks for it.
set -eu

umask 077
printf '*:*:*:postgres:%s\n' "$SUPERUSER_PASSWORD" > "$PGPASSFILE"
sed 's/^pg_auth_mode = "trust"$/pg_auth_mode = "scram"/' /app/pgbattery.toml > /tmp/pgbattery.toml
grep -q '^pg_auth_mode = "scram"$' /tmp/pgbattery.toml
unset SUPERUSER_PASSWORD
umask 022
cd /tmp
exec "$@"
