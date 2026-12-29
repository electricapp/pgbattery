#!/usr/bin/env bash
#
# Build the Linux binary a release ships, for any system from 2018 on: a plain
# build runs only where glibc is as new as on the machine that built it.
# ci.yml builds it the same way on every push.
#
# Usage:
#   scripts/release-binary.sh <x86_64|aarch64> <file to write>
#
# It needs uv, and `rustup target add <x86_64|aarch64>-unknown-linux-gnu`.

set -euo pipefail

cd "$(dirname "$0")/.."

# RHEL 8, Debian 10 and Ubuntu 20.04 have this one or a newer one.
glibc=2.28
target="$1-unknown-linux-gnu"

# Paths of the build host are data in the binary (panic locations, tracing's
# call sites), which `strip` cannot remove.
export RUSTFLAGS="--remap-path-prefix=$PWD=/src --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
uv run --no-project --with ziglang==0.17.1 --with cargo-zigbuild==0.25.1 -- \
  cargo zigbuild --release --locked --bin pgbattery --target "$target.$glibc"
mkdir -p "$(dirname "$2")"
cp "target/$target/release/pgbattery" "$2"
