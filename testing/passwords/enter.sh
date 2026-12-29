#!/bin/sh
# Start a node of a test cluster with passwords: the superuser's where libpq
# looks for it, and the node's config, if it says `trust`, with `scram` in its
# place, where pgbattery is started.
set -eu

umask 077
printf '*:*:*:postgres:%s\n' "$SUPERUSER_PASSWORD" > "$PGPASSFILE"
sed 's/^pg_auth_mode = "trust"$/pg_auth_mode = "scram"/' /app/pgbattery.toml > /tmp/pgbattery.toml
grep -q '^pg_auth_mode = "scram"$' /tmp/pgbattery.toml
unset SUPERUSER_PASSWORD
umask 022
cd /tmp
exec "$@"
