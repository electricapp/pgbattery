#!/usr/bin/env bash
#
# Build the image a release publishes, and try it: started as DEPLOYMENT.md says,
# as a cluster of one node, it has to take a write from a client with a password.
#
# Usage:
#   scripts/release-image.sh <pgbattery for Linux> <PostgreSQL major> <image tag>

set -euo pipefail

cd "$(dirname "$0")/.."

context=$(mktemp -d)
node=
trap '[ -z "$node" ] || docker rm --force --volumes "$node" >/dev/null; rm -rf "$context"' EXIT

cp "$1" "$context/pgbattery"
docker build --build-arg PG_MAJOR="$2" --file Dockerfile.release --tag "$3" "$context"

# shellcheck disable=SC2016 # the container's shell expands it
node=$(docker run --detach "$3" sh -c '
  umask 077 && echo "*:*:*:postgres:a-secret" > ~/.pgpass &&
  pgbattery init --output pgbattery.toml --pg-data-dir ~/data &&
  exec pgbattery run --bootstrap')

for _ in $(seq 60); do
  if said=$(docker exec "$node" psql --no-password -h 127.0.0.1 -U postgres \
    -c 'CREATE TABLE tried (at timestamptz)' 2>&1); then
    echo "release-image: $3 runs PostgreSQL $2 and takes writes"
    exit 0
  fi
  sleep 1
done
docker logs "$node" >&2
echo "release-image: $3 takes no write: $said" >&2
exit 1
