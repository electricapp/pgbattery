#!/usr/bin/env bash
# Run the proofs and hold the run to suite.tsv and ledger.tsv (README.md).
#
#   proofs/run.sh [push]     the proofs every push runs
#   proofs/run.sh slow       those that only the nightly run has time for
#   proofs/run.sh nightly    all of them
#   proofs/run.sh build      compile them all, and prove nothing
#   proofs/run.sh lint       check the two tables against the code; no Kani
#
# All but `lint` take crate names after them, to do that for those alone.
#
# One solver at a time, each under a time limit and a memory limit on its
# process tree. What a proof set off by either limit says is not a verdict, so
# it is an error like any other proof that did not finish.
set -euo pipefail
cd "$(dirname "$0")/.."

readonly SUITE=proofs/suite.tsv LEDGER=proofs/ledger.tsv GREEN=proofs/green.tsv
readonly CRATES="pgbattery-core pgbattery-supervisor pgbattery"
readonly KANI=(-Z unstable-options -Z stubbing -Z c-ffi)
readonly PUSH_SECONDS=60 NIGHTLY_SECONDS=600
# Of the 16 GiB a runner has. Two of the slow proofs need more than 4.
readonly PUSH_GIB=4 NIGHTLY_GIB=10

errors=0
error() {
  printf 'error: %s\n' "$*" >&2
  errors=$((errors + 1))
}

# A table without its header and comments.
rows() { awk -F'\t' '!/^#/ && NF && seen++' "$1"; }

# Every proof in the code: `crate<TAB>module::path::name`.
proofs_in_code() {
  git ls-files -co --exclude-standard -- '*proofs.rs' | while read -r file; do
    awk -v file="$file" '
      BEGIN {
        crate = "pgbattery"; path = file
        if (match(path, /^crates\/[^\/]*\//)) {
          crate = substr(path, 8, RLENGTH - 8); path = substr(path, RLENGTH + 1)
        }
        sub(/^src\//, "", path); sub(/\.rs$/, "", path); gsub(/\//, "::", path)
      }
      /^#\[kani::proof\]/ { proof = 1 }
      proof && /^fn / { name = $2; sub(/\(.*/, "", name); print crate "\t" path "::" name; proof = 0 }
    ' "$file"
  done | sort
}

lint() {
  local problem
  while read -r problem; do error "$problem"; done < <(
    # A difference below is a finding to print, not a failure to stop at.
    set +e
    rows "$SUITE" | awk -F'\t' -v crates="$CRATES" '
      BEGIN { split(crates, list, " "); for (i in list) known[list[i]] = 1 }
      NF != 4 { print "suite.tsv: " NF " columns, not 4: " $0; next }
      !($1 in known) { print "suite.tsv: unknown crate " $1 }
      $3 != "holds" && $3 !~ /^fails: ./ { print "suite.tsv: unknown verdict \"" $3 "\" for " $2 }
      $4 != "push" && $4 != "nightly" { print "suite.tsv: unknown tier \"" $4 "\" for " $2 }
      ($2 ~ /::must_fail_/) != ($3 ~ /^fails/) { print "suite.tsv: name and verdict disagree for " $2 }
      seen[$1, $2]++ { print "suite.tsv: listed twice: " $2 }
    '
    # Every family has proofs, one of them made to fail.
    rows "$LEDGER" | awk -F'\t' '
      NF != 7 { print "ledger.tsv: " NF " columns, not 7: " $0; next }
      $4 !~ /^(proved|open|tested|blocked|out)$/ { print "ledger.tsv: unknown status \"" $4 "\" for " $2 }
      $5 == "" || $5 == "-" { print "ledger.tsv: " $2 " gives no bounds or reason" }
      ($4 ~ /^(proved|open)$/) != ($6 != "-") { print "ledger.tsv: " $2 " is " $4 " and lists proofs: " $6 }
      { families[$1]; if ($6 ~ /must_fail_/) guarded[$1] }
      END { for (family in families) if (!(family in guarded)) print "ledger.tsv: nothing in family " family " is made to fail" }
    '
    # The three lists of proofs are one list.
    diff <(proofs_in_code) <(rows "$SUITE" | cut -f1,2 | sort) |
      sed -n 's/^< /suite.tsv lacks a proof in the code: /p; s/^> /suite.tsv names no proof in the code: /p'
    diff <(rows "$SUITE" | cut -f2 | sed 's/.*:://' | sort) \
      <(rows "$LEDGER" | cut -f6 | tr ' ' '\n' | grep -v '^-$' | sort -u) |
      sed -n 's/^< /ledger.tsv does not cite: /p; s/^> /ledger.tsv cites an unknown or repeated proof: /p'
    # Every function in the ledger is in the file it is said to be in.
    rows "$LEDGER" | cut -f2,3 | while IFS=$'\t' read -r function file; do
      [ -f "$file" ] || { echo "ledger.tsv: no file $file"; continue; }
      grep -qw "${function##*::}" "$file" || echo "ledger.tsv: no $function in $file"
    done
    # Every definition it names is in that spec.
    rows "$LEDGER" | cut -f7 | tr ' ' '\n' | grep -v '^-$' | sort -u | while IFS=. read -r spec name; do
      grep -qE "^$name(\([^)]*\))? ==" "tla/$spec.tla" || echo "ledger.tsv: no $name in tla/$spec.tla"
    done
  )
}

# The file that holds proof $2 of crate $1, as a digest of what is in it now.
digest() {
  local path="${2%::*}" root=src
  [ "$1" = pgbattery ] || root="crates/$1/src"
  git hash-object "$root/${path//:://}.rs" 2>/dev/null | cut -c1-12
}

# "proved" in the ledger takes a green run of each proof cited, recorded for the
# proof file as it is now: a bound changed since voids the record.
lint_recorded() {
  local problem
  while read -r problem; do error "$problem"; done < <(
    {
      # Never empty, or awk would take the ledger for this list.
      echo none
      rows "$GREEN" | while IFS=$'\t' read -r crate name recorded _; do
        [ "$recorded" != "$(digest "$crate" "$name")" ] || echo "${name##*::}"
      done
    } | awk -F'\t' '
      NR == FNR { green[$1]; next }
      FNR == 1 || $4 != "proved" { next }
      { count = split($6, cited, " ")
        for (i = 1; i <= count; i++) if (!(cited[i] in green))
          print "ledger.tsv: " $2 " is called proved, and green.tsv has no run of " cited[i] " as it is now" }
    ' - "$LEDGER"
  )
}

# Put the proofs of crate $1 named in file $2 on record, with their seconds.
record() {
  local crate="$1" name millis
  {
    printf 'crate\tproof\tfile\tseconds\n'
    {
      # Of the others, those there still are.
      rows "$GREEN" | awk -F'\t' -v crate="$crate" -v suite="$SUITE" '
        FILENAME == suite { listed[$1, $2]; next }
        FILENAME != "-" { new[$1]; next }
        ($1, $2) in listed && !($1 == crate && $2 in new)
      ' "$SUITE" "$2" -
      while IFS=$'\t' read -r name millis; do
        printf '%s\t%s\t%s\t%s\n' "$crate" "$name" "$(digest "$crate" "$name")" "$((millis / 1000))"
      done <"$2"
    } | sort
  } >"$GREEN.new"
  mv "$GREEN.new" "$GREEN"
}

# The processes below $1, itself included: `pid rss name`.
tree() {
  ps -axo pid=,ppid=,rss=,comm= | awk -v root="$1" '
    { parent[$1] = $2; line[$1] = $1 " " $3 " " $4 }
    END {
      for (pid in parent) {
        at = pid
        for (hops = 0; at != root && at > 1 && hops < 64; hops++) at = parent[at]
        if (at == root) print line[pid]
      }
    }'
}

# Run "$@", killing any solver whose process tree outgrows the limit. A run that
# is stopped takes its solver with it.
watched() {
  local child solver used status=0
  "$@" &
  child=$!
  trap 'tree "$child" | cut -d " " -f 1 | xargs kill 2>/dev/null; exit 143' INT TERM
  while kill -0 "$child" 2>/dev/null; do
    for solver in $(tree "$child" | awk '$3 ~ /(cbmc|kissat)$/ { print $1 }'); do
      used=$(tree "$solver" | awk '{ sum += $2 } END { print sum + 0 }')
      if [ "$used" -gt $((gib * 1024 * 1024)) ]; then
        echo "memory limit: a solver reached $((used / 1024)) MiB and was stopped"
        kill -9 "$solver" || true
      fi
    done
    sleep 1
  done
  wait "$child" || status=$?
  trap - INT TERM
  return "$status"
}

# Cargo names the crates of two worktrees alike, so one that builds where the
# other has can be handed its code. Kani's folder is marked with the tree that
# built it, and emptied when that is not this one.
own_build_folder() {
  local folder="${CARGO_TARGET_DIR:-target}/kani"
  if [ "$(cat "$folder/built-from" 2>/dev/null)" != "$PWD" ]; then
    rm -rf "$folder"
    mkdir -p "$folder"
    echo "$PWD" >"$folder/built-from"
  fi
  echo "proving $(git rev-parse HEAD)$(git diff --quiet HEAD || echo ' with local changes')"
  echo "  from $PWD, built in $folder"
}

# Compile crate $1 as Kani does. Nothing else reads the proofs, so code that they
# use can change under them unseen.
build_crate() {
  local log="$2/$1.build.log"
  if ! cargo kani -p "$1" --lib "${KANI[@]}" --only-codegen >"$log" 2>&1; then
    grep -A 12 '^error' "$log" | head -n 60
    error "$1: its proofs do not compile; the log is $log"
  fi
}

# Run crate $1's proofs of the tiers in $2 and print what is wrong with them.
run_crate() {
  local crate="$1" tiers="$2" seconds="$3" dir="$4" file name
  local expected="$dir/$crate.tsv" json="$dir/$crate.json" log="$dir/$crate.log"
  rows "$SUITE" | awk -F'\t' -v crate="$crate" -v tiers="$tiers" \
    '$1 == crate && index(tiers, $4) { print $2 "\t" $3 }' >"$expected"
  [ -s "$expected" ] || return 0

  local command=(cargo kani -p "$crate" --lib "${KANI[@]}" -j 1)
  command+=(--output-format terse --harness-timeout "${seconds}s" --export-json "$json" --exact)
  for file in proofs/c/*.c; do command+=(--c-lib "$file"); done
  while IFS=$'\t' read -r name _; do command+=(--harness "$name"); done <"$expected"
  rm -f "$json"
  echo "== $crate: $(wc -l <"$expected" | tr -d ' ') proofs"
  # Kani's own exit status is not the verdict: what follows recounts it.
  watched "${command[@]}" >"$log" 2>&1 || true
  grep '^memory limit' "$log" || true
  if [ ! -s "$json" ]; then
    tail -n 40 "$log"
    error "$crate: Kani wrote no results; its log is $log"
    return 0
  fi

  jq -r '.verification_results.results[]
    | [ .harness_id, .status, .duration_ms,
        ([.checks[] | select(.status == "Failure" or .status == "Error") | .description | ltrimstr("\"") | rtrimstr("\"")] | unique | join("; ")),
        ([.checks[] | select(.status == "Unsatisfiable") | .description] | unique | join("; ")),
        (.checks | length) ]
    | @tsv' "$json" | sort >"$dir/$crate.results"

  local problem
  while read -r problem; do error "$problem"; done < <(
    awk -F'\t' -v green="$dir/$crate.green" '
      function wrong() {
        if (!($1 in want)) return "ran, and nobody asked for it"
        if ($6 == 0) return "reached no verdict (time or memory limit, or the solver failed)"
        if (want[$1] == "holds" && $4 != "") return "fails: " $4
        if (want[$1] == "holds" && $2 != "Success") return "did not hold: " $2
        if (want[$1] != "holds" && "fails: " $4 != want[$1])
          return "should have failed with \"" substr(want[$1], 8) "\", and gave \"" $4 "\""
        return $5 != "" ? "covers nothing: " $5 : ""
      }
      NR == FNR { want[$1] = $2; next }
      { ran[$1]; problem = wrong() }
      problem != "" { print $1 " " problem; next }
      { print $1 "\t" $3 >green }
      END { for (name in want) if (!(name in ran)) print name " did not run" }
    ' "$expected" "$dir/$crate.results"
  )
  [ ! -s "$dir/$crate.green" ] || record "$crate" "$dir/$crate.green"
}

main() {
  # `watched` reads `gib`.
  local mode="${1:-push}" crates="${*:2}" tiers seconds gib crate dir
  case "$mode" in
    lint) ;;
    build)
      dir="${CARGO_TARGET_DIR:-target}/proofs"
      mkdir -p "$dir"
      own_build_folder
      for crate in ${crates:-$CRATES}; do build_crate "$crate" "$dir"; done
      [ "$errors" -eq 0 ] || exit 1
      echo "proofs: every one compiles"
      return ;;
    push) tiers="push" seconds=$PUSH_SECONDS gib=$PUSH_GIB ;;
    slow) tiers="nightly" seconds=$NIGHTLY_SECONDS gib=$NIGHTLY_GIB ;;
    nightly) tiers="push nightly" seconds=$NIGHTLY_SECONDS gib=$NIGHTLY_GIB ;;
    *) echo "usage: proofs/run.sh [push|slow|nightly|build|lint] [crate...]" >&2; exit 2 ;;
  esac

  lint
  if [ "$mode" != lint ]; then
    dir="${CARGO_TARGET_DIR:-target}/proofs"
    mkdir -p "$dir"
    rm -f "$dir"/*.results "$dir"/*.green "$dir"/*.tsv
    own_build_folder
    for crate in ${crates:-$CRATES}; do
      [[ " $CRATES " == *" $crate "* ]] || error "no crate $crate"
      run_crate "$crate" "$tiers" "$seconds" "$dir"
    done

    local expected ran purposely should
    expected=$(cat "$dir"/*.tsv | wc -l | tr -d ' ')
    should=$(cat "$dir"/*.tsv | grep -c $'\tfails: ' || true)
    ran=$(cat "$dir"/*.results 2>/dev/null | awk -F'\t' '$6 > 0' | wc -l | tr -d ' ')
    purposely=$(cat "$dir"/*.results 2>/dev/null | awk -F'\t' '$1 ~ /::must_fail_/ && $4 != ""' | wc -l | tr -d ' ')
    echo "expected $expected proofs, ran $ran; expected $should to fail on purpose, saw $purposely"
    [ "$expected" = "$ran" ] || error "ran $ran of $expected proofs"
    [ "$should" = "$purposely" ] || error "$purposely of $should proofs failed on purpose"
    echo "slowest:"
    cat "$dir"/*.results 2>/dev/null | sort -t$'\t' -k3,3nr | awk -F'\t' 'NR <= 5 { printf "  %6.1f s  %s\n", $3 / 1000, $1 }'
  fi
  # After a run, which may just have put it on record.
  lint_recorded

  if [ "$errors" -ne 0 ]; then
    echo "$errors error(s)" >&2
    exit 1
  fi
  echo "proofs: $mode${crates:+ of $crates} ok"
}

main "$@"
