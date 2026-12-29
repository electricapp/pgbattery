#!/usr/bin/env bash
#
# Run every test of the supervisor that needs real servers, in the official
# images: the ignored tests of its crate, which find the server binaries by
# PGBATTERY_PG_BIN_DIR.
#
# Usage:
#   scripts/real-postgres-tests.sh [major version...]

set -euo pipefail

cd "$(dirname "$0")/.."

versions=("$@")
[ $# -gt 0 ] || versions=(17 18)

build=(cargo test)
if [ "$(uname -s)" != Linux ]; then
  machine=$(uname -m)
  # The images' glibc floor, as in dev-image.sh.
  build=(cargo-zigbuild test --target "${machine/arm64/aarch64}-unknown-linux-gnu.2.36")
fi
binaries=$("${build[@]}" --locked -p pgbattery-supervisor --lib --tests --no-run \
  --message-format=json | jq -r 'select(.profile.test == true) | .executable // empty')

log=$(mktemp)
trap 'rm -f "$log"' EXIT
for version in "${versions[@]}"; do
  echo "== PostgreSQL $version"
  for binary in $binaries; do
    # As a user who may run a server.
    docker run --rm --user postgres --entrypoint /tests \
      --mount "type=bind,source=$binary,target=/tests,readonly" \
      --env PGBATTERY_PG_BIN_DIR="/usr/lib/postgresql/$version/bin" \
      --env PGPASSFILE=/tmp/pgpass \
      "postgres:$version" --ignored --nocapture --test-threads=1
  done | tee "$log"
  grep -qE '^test result: ok\. [1-9]' "$log" || {
    echo "real-postgres-tests: no test ran against PostgreSQL $version" >&2
    exit 1
  }
done
