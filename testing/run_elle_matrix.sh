#!/usr/bin/env bash
# Run Elle × attack matrix.
#
# Host prerequisites, none of which CI needs saying because its image has them.
# Each missing one costs a whole run: the matrix reports an infrastructure ERROR
# and the cause is a single line inside an artifact.
#   lein       builds the Elle uberjar          brew install leiningen
#   java       the checker runs from a jar      PATH=/opt/homebrew/opt/openjdk/bin:$PATH
#              macOS ships a stub at /usr/bin/java that answers `lein version`
#              and then fails the checker with "Unable to locate a Java Runtime".
#   psql       the workload shells out to it    brew install libpq && brew link --force libpq
#   timeout    macOS has none; gtimeout serves  brew install coreutils
#   .env       PGBATTERY_MANAGEMENT_API_TOKEN, or export it
#
# Usage:
#   testing/run_elle_matrix.sh                   # every attack this cluster can run
#   testing/run_elle_matrix.sh kill              # single attack
#   testing/run_elle_matrix.sh kill partition    # subset
#   testing/run_elle_matrix.sh --list-attacks    # print ALL_ATTACKS, one per line
#
# The storage attacks run on the cluster whose disks can lie:
#   export COMPOSE_FILE=docker-compose.lazyfs.yml
#   docker compose up -d --build && testing/run_elle_matrix.sh
#
# Environment:
#   ELLE_PROFILE=full|smoke  Density preset. `full` (default) is the
#                            exploratory config: 6 workers, 500 commits in each
#                            clean stretch, 4 faults. `smoke` is the PR-path
#                            config: 4 workers, 300 commits, 1 fault.
#   ELLE_SEED=<int>          Pin the worker RNG seed to replay one run. Default
#                            is a fresh random seed per attack per run.
#   ELLE_SHARD=i/n           Run only shard i of n, slicing this cluster's
#                            attacks round-robin. Ignored when attacks are named.
#   ELLE_WORKLOAD, ELLE_WORKERS, ELLE_KEYS, ELLE_CLEAN_OPS, ELLE_FAULT_WAVES,
#   ELLE_TIMEOUT             Override individual knobs. Docker Desktop's loopback
#                            proxy runs this workload ~50x slower than CI, and
#                            wants ELLE_CLEAN_OPS=50.
#   ELLE_SKIP_BUILD=1        Trust an already-present uberjar.
#
# Each attack produces testing/artifacts/elle-<attack>/ with:
#   matrix_meta.json     — seed and density. Written BEFORE the run, so even a
#                          crashed run is replayable.
#   harness.log          — full harness console output
#   history.json         — raw Op dump (empty for txn / list-append workloads)
#   history.elle.json    — Elle-formatted history
#   elle_result.json     — parsed ElleResult
#   history_stats.json   — record-type counts (written by the aggregator)
#   results.json         — overall verdict + per-attack metadata. Only a run in
#                          which every fault landed writes it.
#   elle_stderr.log      — JVM stderr (debugging)
#
# Exit code 0 if every attack passes; 1 if any attack found an anomaly;
# 2 if any attack hit infrastructure failure (which includes "the history was
# too thin to falsify anything" — see aggregate_elle_results.py).

set -eu

CLUSTER_ATTACKS=(
  kill
  partition
  freeze
  transfer
  cascade
  quorum_loss
  asymmetric_partition
  network_slow
  network_loss
  clock_skew
  pg_only_kill
  fsync_stall
  flap_partition
  membership_change
  chaos_storm
)
# These need a disk that can lie, so they run on docker-compose.lazyfs.yml. It
# has no libfaketime, so the others do not.
STORAGE_ATTACKS=(
  fsync_drop
  bit_flip
)
ALL_ATTACKS=("${CLUSTER_ATTACKS[@]}" "${STORAGE_ATTACKS[@]}")

# Answered before anything else so CI can ask for the canonical attack lists
# without a JDK, docker, or a built uberjar.
case "${1:-}" in
  --list-attacks) printf '%s\n' "${ALL_ATTACKS[@]}"; exit 0 ;;
  --list-storage-attacks) printf '%s\n' "${STORAGE_ATTACKS[@]}"; exit 0 ;;
esac

case "${COMPOSE_FILE:-}" in
  *lazyfs*) CLUSTER=lazyfs; RUNNABLE=("${STORAGE_ATTACKS[@]}") ;;
  *) CLUSTER=default; RUNNABLE=("${CLUSTER_ATTACKS[@]}") ;;
esac

# Ensure the Elle uberjar exists (build it on first run, or whenever the
# shim source has changed). The script is idempotent and a no-op when
# everything is already built.
#
# ELLE_SKIP_BUILD=1: trust an already-present uberjar and skip build_elle.sh.
# CI splits build (build-elle-jar job, has lein+JDK) from run (matrix job, only
# downloads the jar artifact). The matrix job has no lein, and build_elle.sh's
# freshness stamp isn't part of the artifact, so calling it there would try to
# rebuild and fail with "leiningen not found". The downloaded jar is
# authoritative; just verify it's present.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
JAR_PATH="$SCRIPT_DIR/third_party/elle/elle-cli-standalone.jar"
if [ "${ELLE_SKIP_BUILD:-0}" = "1" ]; then
  if [ ! -f "$JAR_PATH" ]; then
    echo "[ERR] ELLE_SKIP_BUILD=1 but uberjar is missing: $JAR_PATH" >&2
    exit 2
  fi
  echo "[OK] ELLE_SKIP_BUILD=1 — using prebuilt uberjar at $JAR_PATH"
else
  "$SCRIPT_DIR/build_elle.sh"
fi

# ── Attack selection ─────────────────────────────────────────────────────────
# Sharding slices RUNNABLE round-robin, so the union of shards 1..n is exactly
# this cluster's attacks by construction — no attack list is duplicated in
# YAML where it could drift, and no attack can be dropped without the shard
# banner below saying so. Round-robin (not contiguous) spreads the expensive
# attacks (chaos_storm, flap_partition) across shards.
if [ "$#" -gt 0 ]; then
  ATTACKS=("$@")
  if [ -n "${ELLE_SHARD:-}" ]; then
    echo "[WARN] ELLE_SHARD=${ELLE_SHARD} ignored — attacks were named on the command line"
  fi
elif [ -n "${ELLE_SHARD:-}" ]; then
  case "$ELLE_SHARD" in
    [0-9]*/[0-9]*) ;;
    *)
      echo "[ERR] ELLE_SHARD must be 'i/n' with integers, got '${ELLE_SHARD}'" >&2
      exit 2
      ;;
  esac
  shard_index="${ELLE_SHARD%%/*}"
  shard_count="${ELLE_SHARD##*/}"
  case "${shard_index}${shard_count}" in
    *[!0-9]*)
      echo "[ERR] ELLE_SHARD must be 'i/n' with integers, got '${ELLE_SHARD}'" >&2
      exit 2
      ;;
  esac
  if [ "$shard_count" -lt 1 ] || [ "$shard_index" -lt 1 ] || [ "$shard_index" -gt "$shard_count" ]; then
    echo "[ERR] ELLE_SHARD='${ELLE_SHARD}' out of range (need 1 <= i <= n)" >&2
    exit 2
  fi
  ATTACKS=()
  idx=0
  for a in "${RUNNABLE[@]}"; do
    if [ $(( idx % shard_count + 1 )) -eq "$shard_index" ]; then
      ATTACKS+=("$a")
    fi
    idx=$(( idx + 1 ))
  done
  if [ "${#ATTACKS[@]}" -eq 0 ]; then
    echo "[ERR] shard ${shard_index}/${shard_count} is empty — more shards than the" \
      "${#RUNNABLE[@]} attacks the ${CLUSTER} cluster runs" >&2
    exit 2
  fi
  echo "[INFO] shard ${shard_index}/${shard_count} of the ${CLUSTER} cluster runs ${#ATTACKS[@]} of" \
    "${#ALL_ATTACKS[@]} attacks: ${ATTACKS[*]}"
  echo "[INFO] the remaining $(( ${#ALL_ATTACKS[@]} - ${#ATTACKS[@]} )) attacks run in the other" \
    "shards of this workflow; coverage is complete only across all of them"
else
  ATTACKS=("${RUNNABLE[@]}")
  echo "[INFO] the ${CLUSTER} cluster runs ${#ATTACKS[@]} of ${#ALL_ATTACKS[@]} attacks;" \
    "the rest need the other one (see COMPOSE_FILE above)"
fi

# macOS ships no `timeout`; coreutils installs it as `gtimeout`. Without this
# the harness dies rc=127 and the matrix reports an infrastructure ERROR whose
# cause is one line deep in a log.
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_BIN=timeout
elif command -v gtimeout >/dev/null 2>&1; then
  TIMEOUT_BIN=gtimeout
else
  echo "[ERR] no timeout(1) on PATH. Install GNU coreutils (brew install coreutils)." >&2
  exit 2
fi

# ── Density ──────────────────────────────────────────────────────────────────
# Elle builds its dependency graph from *committed* transactions, so the key
# count is set where contention is highest without the aborts swallowing the
# history: at 6 workers, 10 keys aborts 62% of the transactions, and 3 keys
# commits a thirtieth as many.
#
# Workers come in multiples of 3 because the harness pins worker i to gateway
# port i % 3; an uneven count loads one gateway (and one node) harder than the
# others and biases which workers get wedged when a node dies.
#
# The harness counts commits and not seconds: a slow machine takes longer and
# leaves the same history. `linreg.attacks.drive` has the order of the faults.
PROFILE="${ELLE_PROFILE:-full}"
case "$PROFILE" in
  full)
    P_WORKERS=6
    P_KEYS=10
    P_CLEAN_OPS=500
    P_WAVES=4
    ;;
  smoke)
    P_WORKERS=4
    P_KEYS=10
    P_CLEAN_OPS=300
    P_WAVES=1
    ;;
  *)
    echo "[ERR] unknown ELLE_PROFILE='${PROFILE}' (expected 'full' or 'smoke')" >&2
    exit 2
    ;;
esac
# A storage attack is a schedule of its own: a quorum covers for one bad disk,
# so it waits for that node to be whole again before it touches another.
if [ "$CLUSTER" = lazyfs ]; then
  P_WAVES=1
fi

WORKLOAD="${ELLE_WORKLOAD:-list-append}"
WORKERS="${ELLE_WORKERS:-$P_WORKERS}"
KEYS="${ELLE_KEYS:-$P_KEYS}"
CLEAN_OPS="${ELLE_CLEAN_OPS:-$P_CLEAN_OPS}"
WAVES="${ELLE_FAULT_WAVES:-$P_WAVES}"
TIMEOUT="${ELLE_TIMEOUT:-600}"

random_seed() {
  # 31-bit seed from the kernel CSPRNG. $RANDOM is only 15 bits and awk's
  # srand() is seeded from time(), which collides for attacks that start in
  # the same second.
  od -An -N4 -tu4 < /dev/urandom | tr -d ' \n' | awk '{printf "%d\n", $1 % 2147483646 + 1}'
}

git_sha="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

if [ -n "${ELLE_SEED:-}" ]; then
  seed_policy="pinned to ${ELLE_SEED} for every attack (replay mode)"
else
  seed_policy="fresh random per attack, printed below and recorded in matrix_meta.json"
fi

echo "═══ Elle matrix configuration ═══"
echo "  profile:   $PROFILE"
echo "  workload:  $WORKLOAD (workers=$WORKERS keys=$KEYS clean_ops=$CLEAN_OPS)"
echo "  faults:    $WAVES per run"
echo "  seeds:     $seed_policy"
echo "  attacks:   ${#ATTACKS[@]} (${ATTACKS[*]})"
echo "  per-attack timeout: ${TIMEOUT}s"

overall_rc=0

for attack in "${ATTACKS[@]}"; do
  seed="${ELLE_SEED:-$(random_seed)}"
  artifact_dir="testing/artifacts/elle-$attack"
  replay="${COMPOSE_FILE:+COMPOSE_FILE=$COMPOSE_FILE }ELLE_SEED=$seed ELLE_PROFILE=$PROFILE testing/run_elle_matrix.sh $attack"

  echo
  echo "═══ Elle × $attack (seed=$seed, profile=$PROFILE) ═══"
  rm -rf "$artifact_dir"
  mkdir -p "$artifact_dir"

  # Written before the run so a crash, timeout, or OOM still leaves behind the
  # seed and density needed to reproduce it.
  cat > "$artifact_dir/matrix_meta.json" <<META
{
  "attack": "$attack",
  "seed": $seed,
  "seed_pinned": $([ -n "${ELLE_SEED:-}" ] && echo true || echo false),
  "replay": "$replay",
  "profile": "$PROFILE",
  "workload": "$WORKLOAD",
  "workers": $WORKERS,
  "keys": $KEYS,
  "clean_ops": $CLEAN_OPS,
  "waves": $WAVES,
  "timeout_s": $TIMEOUT,
  "git_sha": "$git_sha",
  "started_at": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
META

  # The harness clears what an attack before it left behind before it begins.
  set +e
  "$TIMEOUT_BIN" "$TIMEOUT" uv run --project testing testing/linearizability_register.py \
    --workload "$WORKLOAD" \
    --check elle \
    --attack "$attack" \
    --workers "$WORKERS" \
    --keys "$KEYS" \
    --clean-ops "$CLEAN_OPS" \
    --waves "$WAVES" \
    --artifact-dir "$artifact_dir" \
    --seed "$seed" 2>&1 | tee "$artifact_dir/harness.log"
  rc="${PIPESTATUS[0]}"
  set -e

  case "$rc" in
    0) echo "  [PASS] $attack (seed=$seed)" ;;
    1) echo "  [FAIL] $attack - Elle found anomalies. Replay: $replay"
       overall_rc=$((overall_rc == 2 ? 2 : 1)) ;;
    124) echo "  [TIMEOUT] $attack - exceeded ${TIMEOUT}s. Replay: $replay"; overall_rc=2 ;;
    *) echo "  [ERROR] $attack - rc=$rc. Replay: $replay"; overall_rc=2 ;;
  esac
done

echo
echo "═══ Aggregating ═══"
set +e
ELLE_EXPECT_ATTACKS="${ATTACKS[*]}" \
  ELLE_EXPECT_PROFILE="$PROFILE" \
  uv run --project testing testing/aggregate_elle_results.py
agg_rc=$?
set -e
# The aggregator is the authority on evidence-level failures (missing
# artifacts, empty or implausibly thin histories, faults that never landed).
# Take the worse of the two verdicts; 2 (infrastructure) outranks 1 (anomaly).
if [ "$agg_rc" -gt "$overall_rc" ]; then
  overall_rc=$agg_rc
fi

exit "$overall_rc"
