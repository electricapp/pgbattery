# Hardening Roadmap

Verification work not yet done, ordered by how much confidence it buys. The
prose sections explain each gap and why it matters; the "Execution plan" at the
end is the same content as tracked tasks, and the document is complete when it
holds no tasks.

This file describes only what is still open. A task that lands is deleted from
it — the account of what was wrong and how it was fixed belongs in the commit
that fixed it, and a register that keeps them is a changelog with a checkbox
column.

Existing verification is inventoried in `CLAUDE.md`; correctness contracts live
in `docs/CONTRACTS.md`; state-machine truth sources in `docs/STATE_MACHINE.md`.
This document is about what those layers **cannot** currently catch.

## The bar

The goal is that an adversarial distributed-systems reviewer — the Jepsen kind —
finds nothing we did not already know and document. That splits into two
different problems, and only the first is a testing problem:

1. **Anomalies our harness cannot find.** Addressed by the tiers below.
2. **Design properties no amount of green testing answers.** Fencing is
   SQL-level, and the internal PostgreSQL port trusts the cluster network. These
   need a design change, and are the first tasks of the execution plan.

## Why a bug would escape today

Every gap below is one of three kinds. Sorting by kind is more useful than
sorting by component, because each kind needs a different investment.

### Class A — the fault cannot be produced

There are two versions of this. The second is worse, and it is not theoretical.

**A1: the fault silently fails to inject, and the test passes anyway.** Every
confirmed instance below was found by adding effect verification (or by
auditing the oracle), never by the test itself going red:

| What                                                                                                                                                        | Consequence                                                                                                               |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `iptables` was never installed in the runtime image                                                                                                         | all three nightly asymmetric-partition cases injected nothing; their `iptables -D ... \|\| true` cleanup no-opped too     |
| every fault `exec` ran as unprivileged `postgres` (the image ends `USER postgres`; `NET_ADMIN` is granted to the container, not to an unprivileged process) | `tc netem` could never inject latency — `RTNETLINK answers: Operation not permitted`                                      |
| `elle.yml` set a per-run `COMPOSE_PROJECT_NAME` while the harness addressed docker objects literally                                                        | `partition` and `flap_partition` were no-ops in CI                                                                        |
| `correctness_lite.py` had the same literal names under `correctness-lite.yml`'s per-run project                                                             | the partition fault window was empty, making I5 vacuous for it                                                            |
| `transfer_leader_after` read the API token from a `.env` CI never wrote                                                                                     | `transfer` posted unauthenticated and transferred nothing                                                                 |
| a LazyFS fault worker was parked before its read loop, and writing to the control FIFO succeeds whether or not anything is reading                          | every `lazyfs::` command was accepted and never executed                                                                  |
| LazyFS listed a directory by telling the kernel every file in it was 0 bytes long, until the next stat                                                      | a base backup listing `pg_wal` made the WAL senders read nothing: the dirty-crash suite failed before injecting any fault |
| the linearizability checker read only 2,000 operations of a longer history, from a guessed starting value                                                   | a stale read outside them was "linearizable", and a write in flight at their edge was a violation                         |
| the register workload's compare-and-swaps expected a random value out of a million                                                                          | none ever committed, so nothing checked one                                                                               |
| libfaketime shares one lock between a process and its children, and takes it in every `stat()`                                                              | a `SIGKILL` inside it froze all of pgbattery: a killed `pg_upgrade` read as an upgrade that never recovers                |
| libfaketime moves `CLOCK_MONOTONIC` with `CLOCK_REALTIME` on amd64, and not on arm64                                                                        | the lease clock moved with the injected wall-clock skew, so every clock-skew case on CI tested the opposite of its claim  |
| `*.bin` in `.gitignore` swallowed the Raft frame goldens                                                                                                    | two always-on frame-compat tests panicked on a clean checkout; they had only ever run against the author's working tree   |
| the four Track C chaos cases carried `expect_exit: null` and printed instead of asserting                                                                   | each accepted any outcome, including a harness crash, while the checklist ticked them as done                             |
| a Track C sequence check called `setval(pg_get_serial_sequence(...))` on a plain `bigint` column                                                            | the function returned NULL, the `WHERE ... IS NOT NULL` guard made it a no-op, and U3 passed having advanced nothing      |
| the bluegreen boot-fence probe ran before the app role existed on green, and read every psql failure as "fenced"                                            | "green is fenced read-only from boot" printed on `role does not exist`; the headline U1 boot check could not fail         |
| the mid-freeze chaos case killed hardcoded `node1` — the container hosting the writer's only gateway — and asserted zero acks                               | zero acks was guaranteed by the writer's own gateway dying; a cluster dual-accepting through the survivors passed         |
| two Track B W1 ledgers compared row COUNTS against the acked count                                                                                          | a write committed-but-unacked on the writer's own error path offset a genuinely lost acked key                            |
| `@app.command()` decorated the `_unfreeze` helper in the pg-major proof, not `main`                                                                         | invoking the proof performed a silent unfreeze and exited 0; the proof body had never run                                 |

The lesson is the durable part: **a fault must verify its own effect and fail
loudly, and the harness must not assume its environment.** Every one of these
passed for months. `docker-compose.yml` sets `name: pgbattery`, so literal names
work locally and only break under CI's per-run project — the worst possible
failure shape. The libfaketime one adds a second lesson, which is to run a case
everywhere it is meant to run: arm64 does not fake the monotonic clock, so the
oracle passed on a developer machine and had never once run in CI.

The LazyFS one is the sharpest illustration, because the harness _did_ check
something: it checked that writing to the FIFO succeeded. It always does. LazyFS
opens the FIFO `O_RDWR` when it creates it, so a write succeeds whether or not
the worker thread behind it is alive, and that success was read as confirming the
fault fired. The distinction is only visible in LazyFS's own log, which is why
`[filesystem].logfile` is set and why `verify_lazyfs_fault_channel` sends a
deliberately unknown command and waits for the worker to echo it back.
**Checking that a fault was _requested_ is not checking that it was _executed_.**

The three Track C rows add a fourth shape: **a gate that checks a name rather
than a behaviour.** `lint_matrix` required every FATAL contract to declare an
inversion and checked that the name resolved somewhere in the tree — so
`docs/CONTRACTS.md` and `src/commands/upgrade/blue_green.rs` both satisfied it,
and U1–U5 shipped with nothing that could turn red. The gate now requires a
matrix case, a test function, a `testing/` harness, or an `inv-` model config,
and `test_an_inversion_that_cannot_fail_is_refused` holds it there.

The related power bug: workers pinned to a killed leader's gateway spun on
connection-refused at roughly 2800 attempts/second, producing 56,600 of 56,665
`:info` records in one CI run while two surviving workers committed every real
transaction. A nightly Elle run advertised ~10^5 operations and delivered ~385
real ones.

That lesson has a twin on the reading side. `docker exec` against a restarting
container answers nothing, and silence is not an answer: a reader that treats it
as one aborts on its first iteration the wait it exists to perform.
`ContainerNotRunning` separates _I could not look_ from _I looked and it is
absent_; `No such container` stays outside that class, being topology drift.
**An unreachable node is an absence of evidence, never evidence of absence** —
read wrong it fails loudly in a harness, and in a checker it would pass while
blind. The hardest place to see this is where the fault being measured is what
makes the node unreadable, as in `torn_raft.py`: a failed `exec` returns no
records, which is exactly what a log holding no tear returns.

There is a fourth shape, and it is the most expensive one here: a harness gate
that makes a failure rarer without touching what caused it. **A gate that changes
a failure rate without naming a mechanism is a placebo until proven otherwise**,
and the tell is usually in its own log — a wait that returns in `elapsed_sec=0.0`
measured nothing. Worse than the placebo is a lint added to enforce it, which
certifies a guarantee that does not exist.

The precondition shape has a sharper form: the product can discard the fault
itself, and a harness that does not know its starting state reads that as
tolerance. Damage a node's Raft store before the leader has filled it and nothing
that counts is damaged: the node joins all the same. A green from the product
correctly throwing the fault away is indistinguishable from a green from the
product surviving it. Suites that damage a node therefore require it to be a
committed voter, in every node's view, first.

**A2: the fault class does not exist.** Every fault in the default matrix is a
_clean_ fault: SIGKILL, container stop, network disconnect, SIGSTOP.
`docker kill` leaves the host page cache intact and the kernel still flushes
dirty pages, so none of them can discard an un-fsynced write. The dirty-crash and
torn-write suites and Elle's storage attacks are the separate answer to that, and
they run against `docker-compose.lazyfs.yml`.

### Class B — the violation cannot be observed

The silent kind, and the one worth worrying about most.

Split-brain detection in `correctness_lite.py` is _control-plane_: it asks what
nodes **say** about Raft leadership once a fault is over. A deposed leader whose
fence has not landed yet is Raft-consistent and PostgreSQL-writable at the same
time, which no leader-ID-agreement check can see.

`dual_writability_prober.py` closes that hole for L1 specifically, and only for
L1. It is data-plane: it races real writes at every internal PostgreSQL port —
three or five, by `--topology` — on a 50 ms round period and asks the database,
not the control plane, which node accepted. Its own floor is that round period —
a dual-write window shorter than 50 ms is still invisible — and it measures one
property, so **every other contract remains control-plane-observed.**

A sampler has two ways to report nothing, and they look identical. It can watch
a healthy system, or it can fail to watch: run over a stretch in which the
transition never happened at all. Both give a clean zero. **A sampling harness
has to see the transition it exists to observe**, or a green from it says only
that it looked away. `prober.run_across` therefore goes on until another node
takes the writes, however long that takes.

Time decides nothing either. A step or a script waits for a state, and its
timeout only ends a hang; a pause for a number of seconds is a guess that a slow
machine turns into a red, or into a green that tested nothing. The one length
that is an input is that of a fault, which is held for a span of the system's
own timers (`fault_timing.py`). `lint_sleeps.py` fails on any other sleep.
Landing faults on the timers' boundaries is the simulation's work (Tier 4).

### Class C — the schedule cannot be explored

The simulation (Tier 4) sweeps orderings of the governor and the reconciler, and
replays any of them. Nothing does for what it models: the supervisor, the
gateway, and a real PostgreSQL.

There, each integration case takes minutes and explores exactly one OS-chosen
interleaving, chosen for it rather than by it, and a failure is only half
replayable: every harness that draws randomly records its seed and prints the
command that repeats it, so the harness's own choices come back, while the
cluster's timing does not — the same faults land in the same order against a
system free to schedule them differently.

## Risk-window register

The windows this design has, and what watches each one. These are named in the
code and the harnesses by their `RW-N` id, so this is the definition list for
those names rather than a record of work — a row leaves only when the window
itself stops existing.

| #     | Window                                                                                                                                                          | Contract | Watched by                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| RW-1  | A deposed leader keeps a quorum without the winner of the election, and is acknowledged until the last vote is cast, however late that is                       | L1       | Closed by the hold-down, which runs from the win. Proved for every time a vote may take (`governor/raft/proofs.rs`), modelled with explicit quorum sets in `lease_fencing.tla`, and broken in each by counting from the campaign, as in the simulation at short election timeouts (`corpus/l1-wins-by-a-late-vote.json`). It is a part of the lease, so the fence also closes a primary that its node finds open when it is elected again (`corpus/l1-elected-again-over-an-open-primary.json`). `trace-validation` counts each open from the votes; live in `five_node_suite.py` Phase 2c with the prober running, nightly in `ha-ci.yml` (`five-node-nightly`) |
| RW-2  | Post-promotion window: a freshly promoted primary acknowledging commits with zero standby acks                                                                  | W1, R2   | `post_promotion_sync_gap.py`, which enters the window on protocol state rather than a sleep; the commit is refused                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| RW-3  | Async fallback then `pg_rewind` discarding genuinely acked WAL                                                                                                  | W1       | `rewind_loss.py` forces the fallback and counts the survivors. The loss is real, and the fallback has to be asked for                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| RW-4  | Fencing failure tail: wedged postmaster, exhausted connection slots, or a backend in uninterruptible I/O surviving `pg_terminate_backend`                       | L1, L2   | `fencing_tail.py` wedges PostgreSQL, costs the node quorum, and races the prober across the whole window                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| RW-5  | Direct writers on the internal PostgreSQL port bypassing the gateway's lease check entirely                                                                     | L1       | `dual_writability_prober.py` writes every internal port at 50 ms resolution. The `trust` perimeter itself is open (task below)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| RW-6  | Follower gateway routing writes to a deposed primary during the Raft detection interval, stopped only by the old leader's own lease                             | W1       | `follower_gateway_routing.py` (`follower-gateway-deposed-primary`) cuts the leader's Raft port both ways with its PostgreSQL reachable, writes through every follower gateway, and asserts from each row's accepting server and commit time that no deposed-side write follows the new primary's first                                                                                                                                                                                                                                                                                                                                                           |
| RW-7  | A node restored from an old backup, Raft directory intact, standing for election after a long leaderless window                                                 | L3       | It may win, and does not open: a leader needs all the WAL a majority settled on in its own term (`settlement::judge`), and hands over to the voter with the most                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| RW-9  | `demote()` holding the supervisor mutex across stop, rewind and recovery, stalling the lease tick, health watchdog and LSN reporting behind it                  | L1       | The lease fence runs on its own PostgreSQL session; `governor::fence::run` is handed that session and the lease, never the supervisor mutex                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| RW-10 | Join and rejoin edges: a clone source deposed mid-copy, orphan slots pinning WAL, a learner dying mid-join, a wiped bootstrap node impersonating the cluster    | R1, V2   | `join_edges.py`, six cases, run in CI                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| RW-11 | `SetSyncMode` state disagreeing with the mode in force, on the leader or on a voter yet to apply it, so async's allowance stands while sync acknowledges writes | W1, L3   | The mode is in no rule for who may lead (`tla/clearance.tla`, and a standing schedule in the simulation). It still sets how much a rewind may discard; `sync_mode_agreement.py` sees the flag follow the leader's live GUC back out of fallback                                                                                                                                                                                                                                                                                                                                                                                                                  |

## Tier 4 — Deterministic simulation

The main test this project is moving to, in the style of TigerBeetle's
simulator. The Docker suites remain as checks of the real servers and shrink as
the simulation covers what they were written for.

`src/governor/simulation/` runs three or five nodes from one seed: the
production governor, reconciler, lease fence, Raft store, RPC framing and
hand-over, over a model network and PostgreSQL. It picks the orderings every
other test fixes (Class C), and a failing seed replays byte for byte.

The Raft store runs over a drive simulated byte by byte: a power loss keeps any
part of what was not synced, and the seed adds changed bits, lost, torn and
misdirected writes, reads that fail or answer with something else, failed syncs,
and disks that stall or fill up. The WAL and the pages of PostgreSQL are damaged
by the record and by the row. R3 in `docs/CONTRACTS.md` says what each may cost.

A seed draws the mix as well as the timing: which kinds of fault are on, how
often and how long, the timers, the workload. Half the runs also aim at one
timer and strike a step before it runs out, as it does, or a step after. When
the faults stop, a bare majority is healed and must serve while the rest stays
broken; then all of it is. A failure shrinks to the smallest schedule that
still fails and prints the one line that replays it on its commit, and that
schedule joins `simulation/corpus/`, which every push runs. A schedule still
means the same faults at the same times after the code changes; a seed means
the same run only on its commit. A sweep fails when it never came to a
situation, or never bracketed a timer, that it claims to test
(`simulation/coverage.rs`). `simulation.yml` searches new seeds every night.

Its clients run transactions over several rows, and every run ends by holding
all of them to T1 and T2 (`docs/CONTRACTS.md`). The checker works from what the
clients saw, as Elle does, and passes a history only by an order that replays
it: one it cannot decide fails the run. What the model assumes PostgreSQL does
with a transaction is the list at the head of
`simulation/postgres/transactions.rs`, each entry with its source.

What it models instead of running, so cannot find a bug in:

- **PostgreSQL**, which is not ours to simulate. The simulation is only as true
  as its model, so a conformance test is to hold that to a real server, and
  Jepsen runs on the real thing (Tier 6).
- **How the supervisor learns and acts.** What a demotion does and what a rewind
  may discard are the supervisor's own functions. The probes they are asked with
  and the programs that carry them out are the model's: no probe is misread
  there, no standby is headed for a dead timeline or holds the beginning of a
  record alone, and no WAL is recycled.
- **The gateway.** Its clients ask its own `route`, `backend_stale` and lease
  where to go and when to stop, and some write past it, which finds a second
  primary. Nothing parks, migrates or replays a session, or parses the wire.
- **Joining, membership changes and node start-up**, which go through the
  management API's HTTP server and the data directory's files. The founding
  members change only where an operator removes a lost one.

## Tier 5 — Connect the specs to the binary

The TLA+ specs are non-vacuous, and both halves of their mapping onto the
binary are enforced. Statically, `lint_matrix.py` resolves the code each spec
names and holds `lease_fencing`'s ticks to the milliseconds the binary ships.
Dynamically, the binary records the transitions they model (`SpecEvent`),
and live runs are held to them. `trace-validation` checks a failover against
`lease_fencing`, `clearance` and `timeline_verification`; the blue-green cases that complete a handoff check it
against `cutover_authority`. Each rule cites the spec definitions it refines,
which lint resolves, and each drift written into the real trace must trip its
rule and none it does not name.

What the traces do not reach: an answer is recorded as the node settles, and
that it confirms nothing afterwards is held to `clearance` by the simulation and
by `settled_wal.rs` against a real PostgreSQL. Each run sees one scenario
(a Raft-only partition of the leader; a handoff with every node up), so an
abort, a forced transfer or a donor lost mid-cutover is held to the spec only by
the model and the chaos cases' own assertions. Write state is observed at the
fence's 100 ms tick, so a writable interval shorter than a tick can pass
unrecorded. A node whose PostgreSQL was stopped follows its leader with no
timeline compared, and records none.

## Tier 6 — Real Jepsen

Strict serializability of multi-key transactions, through the gateway and across
failover, tested with Jepsen's own clients, nemeses and checkers on five Linux
hosts, sharing nothing with the harnesses here (`jepsen/README.md`). A plain
PostgreSQL under the same workload is the control: an anomaly it shows too is
not ours.

What it does not reach: storage faults, and clocks beyond one test, which runs on
virtual machines, since containers share their host's. No schedule crashes a
single backend, or cancels a commit's wait, the case contract L4 leaves open.

## Tier 7 — Proofs of the shipped code

A test samples; a proof covers every input within its stated bounds. The
decisions that carry the contracts are small pure functions, which is what
[Kani](https://github.com/model-checking/kani) checks, after the method of
[pgrust](https://github.com/malisper/pgrust/tree/main/proofs).
`proofs/ledger.tsv` lists each one with its bounds and what it assumes, and
`proofs/README.md` gives the rules. A new decision of that kind gets a row there
and a proof in the commit that adds it.

## No accepted risks

A schedule that breaks a contract is a defect, however rare. How likely it is
decides nothing, and no case is closed by writing it down. Two things may stand
here instead of a fix: a boundary of the fault model, with the argument that no
protocol can do better, and a mode an operator has to ask for by name. What
stood here as a risk and is neither is a task below: a restarted node whose disk
lost what it confirmed, writers on the internal port, a function that leaves
session state, and a fence that needs an answer from PostgreSQL. The async
fallback has to be asked for by name (`async_fallback_after_ms`).

## Exit criteria

The roadmap is done when:

1. Every FATAL contract has an oracle that measures the contract rather than a
   proxy for it, and a paired inversion test proving that oracle can fail.
   **Met, and mechanically.** `lint_matrix.py` fails when a FATAL row in the
   Contract-to-Test Index leaves its Inversion column empty, so this one cannot
   drift back out without going red.
2. Durability claims survive a dirty crash, not just a clean one. **Met.**
   `durability_crash.py` (W1 and R2 against un-fsynced writes on LazyFS),
   `torn_write.py`, `torn_raft.py` and `wal_enospc.py` all run against
   `docker-compose.lazyfs.yml`, and each refuses a green until its inversion has
   gone red.
3. Any failure found in CI can be replayed from a seed. **Met where orderings
   are searched.** A failing simulation prints one line that runs it again byte
   for byte, on any machine: `simulation.yml` compares the same seeds on two
   every night. The suites over real servers print the command that repeats
   their faults, and cannot repeat the cluster's timing: a failure there that
   does not come back is reproduced by teaching the simulation the fault.
4. Every risk window is closed by design, with an invariant that a planted bug
   can break. **Not met**: the first tasks below.
5. The specs are checked against traces from the running binary. **Met.**
   `trace-validation` checks a failover's trace against `lease_fencing`,
   `clearance` and `timeline_verification`, and the completed blue-green
   handoffs theirs against `cutover_authority`. Each fails unless every rule
   decided an instance and every injected drift was caught, and lint fails if
   no rule cites a spec. An event the ring evicted makes an instance
   unverifiable, never violated.

What is left is the tasks below, each of which widens what one of these covers.

## Execution plan

Everything above, restated as independently committable tasks.

Rules that apply to every task, so they are not repeated per line:

- **A task is not done until its oracle has been shown to fail.** Build the
  inversion first — inject the violation the task exists to catch, watch the new
  check go red, then fix or heal and watch it go green. An oracle never observed
  failing is indistinguishable from one that cannot fail, which is the defect
  this whole document is about.
- **Faults verify their own effect and fail loudly.** No task may add a fault
  that can silently no-op. Derive container and network names from the active
  compose project; never hardcode.
- **Update `docs/STATE_MACHINE.md` in the same commit** as any change to
  consensus, supervisor, lease, replication, fencing, or gateway-routing state.
- **Delete the task from this file in the same commit** that lands it, and edit
  the register if it retires or changes a risk window. The commit message is
  where the account of the work goes.

Tasks carry no size estimate: every one of them is in scope now. The first
twelve are contracts that can be broken today or are not shown to hold, and go
before all others.

- [ ] **Rebuild a member though a page of its leader is damaged** (V2, R3).
      `pg_basebackup` checks every page and fails at a bad one. So a node that has
      to be cloned stays out for as long as such a leader leads, and the bad page
      stays where every client reads it. The model's clone succeeds.
      **Done when** a leader whose copy fails for its own page hands over to a
      node that has a good one, and is rebuilt itself; the simulation refuses the
      copy as PostgreSQL does, and a planted bug that leaves it at that is caught.

- [ ] **Let no query on a standby hold up a new leader** (V1). A query can hold a
      standby's replay for `max_standby_streaming_delay`, and until it ends that
      standby follows nobody over a fork: a commit that needs it waits as long.
      **Done when** following a cleared leader ends what holds the replay, and the
      simulation has such queries.

- [ ] **Wait for no copy where a majority could serve without one** (V1). A leader
      cut off from node 2 hears node 1 alone, which wrote past the fork and has to
      be rewound or cloned. Commits wait for that copy, hours for a large database,
      though node 1 has every acknowledged write and node 2 could stream from it
      as it is. The simulation excuses it (`waits_for_a_clone` in `schedule.rs`):
      6 of 150 runs of two cuts broke V1 once it asked whether anybody could do
      better.
      **Done when** leadership goes to a member that serves without a copy, the
      excuse is granted only where nobody could, and a planted bug that waits all
      the same is caught.

- [ ] **Hand over though nobody streams** (V1). A leader that reaches no other
      node's PostgreSQL, and hears one voter's Raft, keeps its lease by that
      voter. Its commits wait for ever, though the two others could serve. It
      hands over only to a standby that streams from it, since only that one has
      all it wrote, and none does. In a simulated run, three nodes took no write
      for the 35 s that it lasted.
      **Done when** such a leader hands over to a voter that a cleared majority
      follows, the simulation can cut PostgreSQL's port alone, and a planted bug
      that asks only the streaming ones is caught.

- [ ] **Count on no standby whose disk hangs** (V1). It answers Raft and keeps its
      connection, and confirms nothing. A leader counts it until
      `wal_sender_timeout` ends that, and waits 10 s more for standbys before it
      hands over. With slow links and a leader that lost WAL besides, three
      healthy nodes of five took no write for 35 s
      (`corpus/v1-counts-on-a-disk-that-hangs.json`): in 43 of 60 runs, and in
      none without the hung disk. Why the next leader opens no writes in the 5 s
      after three standbys stream from it is not known.
      **Done when** no commit waits for a voter that says its disk takes no write
      (`RpcType::CouldConfirm`), and that schedule is kept as one that stays fixed.

- [ ] **Tell where a node's WAL ends whenever a decision rests on it** (L3, V2).
      `pg_waldump` says it from PostgreSQL 15 on, and 13 is supported. It does not
      where a promotion renamed the old timeline's last file to archive it. A
      crashed primary can then claim more than it holds, and a standby whose disk
      lost WAL waits for an operator, who cannot tell either.
      **Done when** the end is read on every supported version and past a renamed
      file, or the versions that cannot are refused, with a test for each.

- [ ] **Destroy no confirmed copy before another exists** (W1). A clone and a
      rewound copy are made beside what a node holds. Two paths still ask nobody.
      A backup restored over a node's directory is older than what the node
      confirmed. And the removal of a voter takes its copy away by what
      `pg_stat_replication` says of the others, where a dead connection stays
      listed for a while.
      **Done when** no path gives up a directory with writes this node gave its
      word for, unless a voter besides the leader has them or a complete new copy
      stands beside the old one; the simulation checks the rule after every step,
      and a planted bug on each path is caught.

- [ ] **Let nothing hold the fence up** (L1, L2). It ends last and kills a server
      it cannot close, but it shares its threads with everything else: on a host
      with one CPU a call that blocks stops the fence too. And a program that an
      upgrade started goes on when the node ends.
      **Done when** the fence has a thread and a runtime of its own, a planted
      call that blocks every other thread does not delay it, and no program this
      process started outlives it.

- [ ] **Take no restarted node at its word alone** (W1, L3). A disk can lose what
      its node had confirmed, and its Raft store with it. That node cannot know.
      Back before the others have a leader, it counts for the majority that
      clears one, though the write is on the node that is away. A node that has
      restarted counts fully again once a cleared leader has compared it. Until
      then a leader needs the word of every voter, or an operator's for those
      that are lost.
      **Done when** the simulation has a disk lose confirmed writes and its Raft
      store at any moment, with any one other node away, no write is lost without
      an operator's word, `tla/clearance.tla` says the same, and a cluster that
      lost power as a whole still opens by itself.

- [ ] **Let nobody but the cluster write on the internal port** (L1, T1). It
      trusts whoever reaches it, and what is written there goes past the lease.
      **Done when** a client that is not a member's gateway or supervisor is
      refused by PostgreSQL itself, on every node and in every role, and
      `dual_writability_prober.py` shows that.

- [ ] **Lose the disk of one of two voters in the simulation** (W1). A write is on
      a majority of the voters, of two on both. The proofs say so for every
      number of them, and no run has yet lost a disk while there were two.
      **Done when** the simulation does, through every change from one to three
      voters and back, and a leader of two that waits for nobody is caught.

- [ ] **Move no session whose state the gateway cannot vouch for** (S1).
      `SELECT my_func()` counts as movable, though the function may have made a
      temporary table or taken a session's advisory lock. The client goes on
      without either, and is not told.
      **Done when** a session that has called a function PostgreSQL does not ship
      is moved only if the server it leaves says that nothing is left, and is
      ended otherwise; the oracle against real servers has such functions.

- [ ] **Simulate the gateway, joining and membership**, at three and five nodes.
      **Done when** clients go through the gateway, nodes join, leave and return
      emptied in a sweep, and a planted bug in each is caught.

- [ ] **Hold the model PostgreSQL to a real one.** Run the same operations against
      both and compare what the simulation relies on.
      **Done when** each behaviour the model claims is compared, and changing the
      model in any of them fails the test.

- [ ] **See the proofs hold in CI** (Tier 7). They have run on a Mac alone, and
      `proofs.yml` has yet to run.
      **Done when** a push and a nightly run of `proofs.yml` are green.

- [ ] **Prove the red-nightly issue live.** `red-nightly.yml` keeps one issue
      per scheduled workflow whose newest scheduled run is not green, and only
      its unit tests have exercised it: it runs from `main` alone. Take a
      workflow whose newest scheduled run is green. `gh run rerun <id>`, then
      `gh run cancel <id>`, must open its issue; `gh run rerun <id>`, left to
      finish, must close it.
      **Done when** a deliberately failed scheduled run opens the issue and
      the following green run closes it.
