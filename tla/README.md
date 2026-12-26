# Formal models of pgbattery's core safety properties, **machine-checked** with TLC.

#

# Spec → code mapping for lint lives in [`code_map.toml`](code_map.toml)

# (not header-comment scraping). Spec comments may still describe the mapping

# for humans.

> **Validation.** `make check` (below) runs every spec through TLC and fails
> on any violation, then runs the counterexample models and fails if any of them
> _passes_. The model checker (`tla2tools.jar`) is pinned by version + SHA-256 in
> the `Makefile`, so every run — local or CI — uses an identical, verified
> binary. CI runs the same target: `.github/workflows/tla.yml`.

## Run

```bash
cd tla/
make check                      # download (pinned) + check ALL specs + counterexamples
make check-large                # the nightly models (more nodes, wider bounds)
make check-counterexamples      # the models that must fail, and how
make check-lease_fencing        # one spec, full TLC output
make tools                      # just fetch + verify the jar
make clean                      # remove downloaded jar + TLC state
```

Requires a JDK ≥ 11. The `Makefile` auto-detects a working `java`, else Homebrew
`openjdk@21`. On macOS install it with **`brew install openjdk@21`** (a formula —
no `sudo`; the `--cask`/Toolbox needs root and isn't required). `check-large`
also needs `timeout(1)` — macOS ships none, so `brew install coreutils`.

Each spec has two models. `<spec>.cfg` is what every PR runs: the smallest model
that can exhibit the property at all. `<spec>.large.cfg` is the nightly one, and
its header says which axis it widens, why that axis rather than another, and the
measurement behind the choice. Node count is not always the right axis —
`clearance` carries a whole WAL per node and becomes intractable at five over
several terms, where a second write buys more. `check-large` fails rather than
skips when a spec has no large config.

`<spec>.alt-<name>.cfg` is a third kind, and the distinction from `large` is the
point: it is the same spec at another setting **the binary can be running**, not
a wider bound on the same one. `clearance.alt-five-nodes.cfg` exists because a
cluster may have five voters, where a write and a clearing share a single node.
These run in `check-specs` beside `<spec>.cfg`, so a PR passes both; they are
optional, because most specs have a single interesting point in their constant
space.

A third kind of model is a **counterexample**: `<spec>.inv-<name>.cfg` disables
one mechanism the safety argument rests on and names, in an `EXPECT-VIOLATION:`
header, the invariant TLC then has to report. A run that succeeds is the failure,
and so is one that fails for a different reason — a parse error or a violated
`ASSUME` is not a counterexample. This is the same rule the Python harnesses live
under: an assertion nobody has watched fail is an assertion whose passing means
nothing. Every spec has one, and `make check-counterexamples` fails when a spec
does not — a target that silently skipped one would read as coverage.

| Spec                    | Mechanism disabled                                       | Invariant that must then break  |
| ----------------------- | -------------------------------------------------------- | ------------------------------- |
| `lease_fencing`         | hold-down anchored at the campaign it wins               | `AtMostOneWriteAuthority`       |
| `read_lease`            | evidence counted from the asking, not the answer         | `RelaysOnlyUnderTheLease`       |
| `read_lease`            | the answer runs to the leader's fence, not its lease     | `RelaysOnlyUnderTheLease`       |
| `read_lease`            | no answer until writes are open again                    | `RelaysOnlyUnderTheLease`       |
| `read_lease`            | no session ended before the last answer has run out      | `RelaysOnlyUnderTheLease`       |
| `clearance`             | each of the five rules it rests on, one config each      | `AckedSurvives`                 |
| `timeline_verification` | pg_rewind's divergence gate                              | `TimelineMonotonic`             |
| `cutover_authority`     | green refuses to self-elect while blue unreachable       | `FailClosedWhenBlueUnreachable` |
| `cutover_authority`     | arming requires holding authority (`inv-green-self-arm`) | `AtMostOneWriteAuthority`       |

Each switch is a `CONSTANT` defaulting to the safe value in every other model,
so the mechanism is disabled only where a counterexample is the expected result.

## What each spec checks

| Spec                        | Verified property                                                        |
| --------------------------- | ------------------------------------------------------------------------ |
| `lease_fencing.tla`         | At most one node holds **write authority** across leadership transfer    |
| `read_lease.tla`            | A follower relays reads only while its leader's lease holds              |
| `clearance.tla`             | An acknowledged write is on every later leader that opens                |
| `timeline_verification.tla` | PostgreSQL timelines stay bounded and never decrease across promotions   |
| `cutover_authority.tla`     | Track C: ≤1 `(epoch, cluster)` writable; green never self-elects (U1/U4) |

`cutover_authority.tla` models one direction: blue is the donor and only blue
arms honestly. The `GreenSelfArm` defect action models green arming with the
handler's holds-authority guard removed — the guard that stops a boot-fenced
recipient from self-electing — and `inv-green-self-arm.cfg` requires TLC to
produce that U1 counterexample. The reverse cutover — the recipient arming
from TRANSFERRED to hand authority back — is covered by
`bluegreen-rollback-drill` and by
`the_cluster_that_gave_authority_away_cannot_arm_itself_back`, not by the
model. Blue's guard in the spec stays faithful either way: after a transfer
the donor does not hold authority, so it still cannot arm.

## Properties (checked by each `.cfg`)

**`lease_fencing.tla`** — passes (533,517 distinct states)

- `AtMostOneWriteAuthority` — at most one node has a valid lease **and** writable
  PG at any instant. **Non-vacuous, and not on the honour system**: leadership
  transfers in the model, so a deposed and a new leader coexist, and
  `lease_fencing.inv-anchor-not-restamped.cfg` is a checked config in which TLC
  produces the two-writer counterexample.
- `SelfFenceOnQuorumLoss` — a leader that stops getting acks loses write authority
  within `QuorumTimeout` of its last ack. This is the bound the hold-down is sized
  against, and the one that actually ends a deposed leader's authority, since
  `QuorumTimeout < LeaseDuration`.
- `OneLeaderPerTerm` — Raft's election safety, here **derived** rather than
  assumed: elections and acks both name the majority that took part, and voters
  grant only strictly higher terms.
- Quorums are node sets, not an ack counter, which is what makes the RW-1 shape —
  a deposed leader holding a quorum that excludes the winner — a reachable state,
  and what makes quorum intersection a consequence instead of a premise.
- Time is modeled **relatively** (bounded countdowns advanced by one global tick),
  not as an absolute clock, so the state space stays small and finite. The tick's
  length is the binary's, not the model's: `lint_matrix.py` derives it from
  `DEFAULT_LEASE_DURATION` and requires `QuorumTimeout` and `HoldDown` to land on
  the shipped milliseconds, and `VoteDelay` to sit at the boundary they admit
  (`HoldDown - QuorumTimeout`). Without that, retuning a constant in Rust leaves
  every model passing about a system nobody runs.
- Scope: what WAL the winner holds is `clearance.tla`'s, and message
  loss appears only as a candidacy that did not win in time. `VoteDelay` is the
  network bound the argument cannot escape — a vote slower than
  `LeaseDuration - QuorumTimeout` breaks the inequality, and no lease scheme
  bounds that without assuming it.

**`read_lease.tla`**

- `RelaysOnlyUnderTheLease` — whenever a follower's evidence of its leader's lease
  still holds, the leader has not fenced itself since its writes last opened, and
  no successor has opened. The question and its answer may each take any time,
  either process may freeze, and the lease may go early, to a hand-over or a
  higher term.
- `NoPromiseOutlivesTheHoldDown` — the sessions kept for such an answer are free
  to end before a successor opens, so keeping them costs contract L1 nothing.
- Takes one thing from `lease_fencing.tla`: a successor opens no earlier than
  `QuorumTimeout` after the deposed leader's last quorum ack.
- Scope: that writes open again only over standbys that hold what the primary
  shows is taken as given. The simulation holds the write gate to it.

**`clearance.tla`**

- `AckedSurvives` — whoever leads with an open primary holds every write a
  client was told is committed. Raft elects anybody, whatever WAL it has, as
  often as `MaxTerm` allows, and an old primary goes on writing.
- Before a leader opens, a majority settles in its term: a standby leaves any
  older leader, an old primary stops confirming commits, and each then says
  where its WAL ends. The leader opens only if it has all of that. No clock is
  in the argument.
- Each rule has a counterexample that drops it: a standby that settles while it
  streams, an old primary that goes on confirming, a node that attaches to a
  leader not yet cleared, a leader that asks nobody, and a primary that confirms
  a commit from before its promotion. The last is Raft's rule that a leader
  counts replicas only for entries of its own term; PostgreSQL keeps it because
  no session outlives a promotion.
- Checked at three nodes over three later terms, and in
  `clearance.alt-five-nodes.cfg` at five over one.
- Does **not** model handing the leadership to a voter with more WAL. That it
  ends is `a_hand_over_always_goes_up` in `governor/settlement.rs`.

**`timeline_verification.tla`** — passes (3,208 distinct states)

- `TypeOK` + `TimelineMonotonic` — timelines stay bounded and a promotion only ever
  advances a node's timeline. No action in the base model can lower one, so
  `timeline_verification.inv-rewind-lowers-timeline.cfg` adds the one that can —
  a pg_rewind onto a source behind the node being rewound — and TLC catches the
  backwards step.
- Does **not** claim "no two primaries share a timeline" — false in the partition
  model. Single-primary safety lives in `lease_fencing.tla` (Raft); the `pg_rewind`
  data-loss gate is proved over `rewind_divergence_decision` itself.

## Checked against the running binary

A passing model says nothing about a binary that does something else, so the
binary records the transitions the specs model (`SpecEvent`,
`src/observability/spec_trace.rs`) and two live runs are held to them. Each rule
cites the definitions here that it refines, which `lint_matrix.py` resolves, and
the lint fails if any spec is cited by no rule.

| Spec                         | Rules                       | Live run                                                                 |
| ---------------------------- | --------------------------- | ------------------------------------------------------------------------ |
| `lease_fencing`, `clearance` | `testing/trace_check.py`    | `trace-validation`: a failover past a partitioned, running leader        |
| `timeline_verification`      | `testing/trace_timeline.py` | the same run                                                             |
| `read_lease`                 | `testing/trace_lease.py`    | the same run                                                             |
| `cutover_authority`          | `testing/trace_cutover.py`  | `bluegreen-cutover`, `bluegreen-cutover-cli`, `bluegreen-rollback-drill` |

A run fails on a violation, on a rule that decided no instance, and on a drift
(a regression's shape written into that run's own trace) that its rule misses.
An event evicted before it was read makes an instance unverifiable, never
violated.

## Code mapping

The specs check which steps can follow which. What the functions that take those
steps do, for every term, time and position, is proved over the shipped code:
`proofs/ledger.tsv` says which definition here each proof implements.

Each spec's header maps its TLA+ variables and actions to the Rust that implements
them, by file and function (not line number, which rots). The supervisor lives in
the `crates/pgbattery-supervisor/` workspace crate
(`crates/pgbattery-supervisor/src/process/`), not `src/supervisor/` (a re-export shim).

The mapping is a lint, not a comment. `lint_matrix.py`'s "TLA specs name real
code" resolves every `.rs` path a spec names against the workspace, and requires
the identifiers cited alongside it — anything with an underscore, or written with
empty parentheses — to be in that file. An entry naming one source claims every
line indented past it, so a citation that wraps is still read against the file it
named. A line naming several sources claims nothing, since there is no saying
which of them a name on it belongs to. A rename that leaves a spec behind fails
the lint rather than leaving a passing model checker describing a program that is
gone.
