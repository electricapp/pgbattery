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
   SQL-level, the internal PostgreSQL port trusts the cluster network, and a
   deposed leader holding a quorum that excludes the election winner is a
   documented open window. These need either a design change or an explicit
   published stance. They are tracked in "Accepted risks" and in the README's
   Known Limits, because a reviewer will otherwise write that section for us.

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
tolerance. Damage a node's Raft store while it is mid-join and the store is never
opened, so nothing has cause to refuse it; `run_join_flow` wipes and rejoins, and
the damage is simply gone. A green from the product correctly throwing the fault
away is indistinguishable from a green from the product surviving it. Suites that
damage a node therefore require it to be a committed voter, in every node's view,
first.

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

| #     | Window                                                                                                                                                          | Contract | Watched by                                                                                                                                                                                                                                                                                             |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| RW-1  | Deposed leader retains a quorum excluding the election winner, so its last ack can be later than the winner's first sight of leaderlessness                     | L1       | `lease_fencing.tla` with explicit quorum sets, and its counterexample model; live in `five_node_suite.py` Phase 2d with the prober running, nightly in `ha-ci.yml` (`five-node-nightly`)                                                                                                               |
| RW-2  | Post-promotion window: a freshly promoted primary acknowledging commits with zero standby acks                                                                  | W1, R2   | `post_promotion_sync_gap.py`, which enters the window on protocol state rather than a sleep; the commit is refused                                                                                                                                                                                     |
| RW-3  | Async fallback then `pg_rewind` discarding genuinely acked WAL                                                                                                  | W1       | `rewind_loss.py` forces the fallback and counts the survivors. The loss is real and accepted — see Accepted risks                                                                                                                                                                                      |
| RW-4  | Fencing failure tail: wedged postmaster, exhausted connection slots, or a backend in uninterruptible I/O surviving `pg_terminate_backend`                       | L1, L2   | `fencing_tail.py` wedges PostgreSQL, costs the node quorum, and races the prober across the whole window                                                                                                                                                                                               |
| RW-5  | Direct writers on the internal PostgreSQL port bypassing the gateway's lease check entirely                                                                     | L1       | `dual_writability_prober.py` writes every internal port at 50 ms resolution. The `trust` perimeter itself is an accepted risk                                                                                                                                                                          |
| RW-6  | Follower gateway routing writes to a deposed primary during the Raft detection interval, stopped only by the old leader's own lease                             | W1       | `follower_gateway_routing.py` (`follower-gateway-deposed-primary`) cuts the leader's Raft port both ways with its PostgreSQL reachable, writes through every follower gateway, and asserts from each row's accepting server and commit time that no deposed-side write follows the new primary's first |
| RW-7  | A node restored from an old backup, Raft directory intact, standing for election after a long leaderless window                                                 | L3       | It may win, and does not open: a leader needs all the WAL a majority settled on in its own term (`settlement::judge`), and hands over to the voter with the most                                                                                                                                       |
| RW-8  | Failover-anchor lifecycle under coalesced watch transitions: a missed clear or missed re-stamp makes the hold-down read an ancient anchor                       | L1       | `failover_anchor.py` (`failover-anchor-lifecycle`, nightly) drives the live lifecycle and asserts on the anchor's age from `/debug/state`; `trace-validation` checks every write-gate open against its anchor and against the instant its node first saw the term                                      |
| RW-9  | `demote()` holding the supervisor mutex across stop, rewind and recovery, stalling the lease tick, health watchdog and LSN reporting behind it                  | L1       | The lease fence runs on its own PostgreSQL session; `governor::fence::run` is handed that session and the lease, never the supervisor mutex                                                                                                                                                            |
| RW-10 | Join and rejoin edges: a clone source deposed mid-copy, orphan slots pinning WAL, a learner dying mid-join, a wiped bootstrap node impersonating the cluster    | R1, V2   | `join_edges.py`, six cases, run in CI                                                                                                                                                                                                                                                                  |
| RW-11 | `SetSyncMode` state disagreeing with the mode in force, on the leader or on a voter yet to apply it, so async's allowance stands while sync acknowledges writes | W1, L3   | The mode is in no rule for who may lead (`tla/clearance.tla`, and a standing schedule in the simulation). It still sets how much a rewind may discard; `sync_mode_agreement.py` sees the flag follow the leader's live GUC back out of fallback                                                        |

## Tier 4 — Deterministic simulation

The main test this project is moving to, in the style of TigerBeetle's
simulator. The Docker suites remain as checks of the real servers and shrink as
the simulation covers what they were written for.

`src/governor/simulation/` runs three or five nodes from one seed: the
production governor, reconciler, lease fence, RPC framing and hand-over, over a
model network, Raft disk and PostgreSQL. It picks the orderings every other
test fixes (Class C), and a failing seed replays byte for byte.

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

What it models instead of running, so cannot find a bug in:

- **PostgreSQL**, which is not ours to simulate. The simulation is only as true
  as its model, so a conformance test is to hold that to a real server, and
  Jepsen runs on the real thing (Tier 6).
- **The supervisor crate.** Demoting, rewinding and promoting are written again
  in `simulation/postgres.rs` as the model's own decisions, not
  `process/follow.rs` and `process/rewind.rs`, which read a live server.
- **The gateway.** Clients write to every node directly, which finds a second
  primary and says nothing about parking or migrating a session.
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

What it does not reach: clocks, which containers share with their host, and
storage faults. No schedule crashes a single backend, or cancels a commit's
wait, the case contract L4 leaves open.

## Tier 7 — Proofs of the shipped code

A test samples; a proof covers every input within its stated bounds. The
decisions that carry the contracts are small pure functions, which is what
[Kani](https://github.com/model-checking/kani) checks. The rules are
[pgrust](https://github.com/malisper/pgrust/tree/main/proofs)'s: prove the
shipped function and never a copy of it; where PostgreSQL has the same function,
prove the two equal; keep one ledger that states each proof's bounds and never
calls a test a proof; keep proofs that must fail, so that a broken rig cannot
pass; and treat every counterexample as a finding.

## Accepted risks

Deliberate, documented, and not scheduled. Revisit if the deployment model
changes.

- **Fencing is SQL-level.** `default_transaction_read_only` plus client-backend
  termination requires PostgreSQL to still answer its supervisor. A wedged
  postmaster escalates to process exit and container restart, so the container
  runtime is the real backstop. Outside a restart-policy environment, a writable
  zombie primary can persist.
- **`trust` auth on the internal port.** The fencing perimeter assumes only the
  gateway and cluster peers reach PostgreSQL directly. This is a deployment
  requirement, not a guarantee the binary enforces.
- **Async fallback trades RPO for availability.** With no standby streaming for the
  disconnect timeout, the leader drops to asynchronous replication and the
  published RPO becomes non-zero. Measured rather than asserted: `rewind_loss.py`
  forces the fallback and counts the survivors.
- **A new leader waits for a voter that cannot say where its WAL ends**, since
  that one may hold acknowledged writes. It opens once a majority has answered,
  so of three nodes with one lost, both others have to: a PostgreSQL that hangs,
  does not start or has yet to replay its WAL keeps the cluster closed (V1).
- **A node that lost flushed writes still counts.** Of three nodes, an
  acknowledged write is sure to be on two. If the disk of one loses it, and its
  Raft store with it, that node does not know. Back before the others have a
  leader, it says where its WAL ends now, and with the third, which may never
  have had the write, that is a majority: a leader opens without it (W1). Raft
  assumes the same of its own log. `fsync_drop` keeps the node down until the
  survivors have a leader, so it does not test this.
- **A function body that leaves session state is migrated.** `SELECT my_func()`
  parses to a `SelectStmt`, which has its own `classify_statement` arm, so a
  function that creates a temp table or takes a session advisory lock is
  classified migratable and the gateway will move the connection. Closing this
  needs catalog introspection of the target function on the hot read path, which
  is the one place the design deliberately keeps off `libpg_query`. Note this is
  _not_ reachable by changing the `_ => Unmodeled` fallback polarity: a
  `SelectStmt` never reaches that arm.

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
4. Every risk window is either covered by a test, closed by design, or listed in
   Accepted risks with a rationale. **Met.**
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

Tasks carry no size estimate: every one of them is in scope now.

- [ ] **Check strict serializability in the simulation.** Clients read and run
      multi-key transactions, and every history is checked against real time.
      **Done when** a sweep checks every history, and a planted stale read, lost
      update and write skew are each caught from a printed seed.

- [ ] **Run the supervisor's own decisions in the simulation** instead of the
      model's copy of them: what a demotion does, and what a rewind may discard.
      **Done when** the model decides nothing that `process/follow.rs` or
      `process/rewind.rs` does, and a wrong `StandbyAction` breaks a contract.

- [ ] **Simulate the gateway, joining and membership**, at three and five nodes.
      **Done when** clients go through the gateway, nodes join, leave and return
      emptied in a sweep, and a planted bug in each is caught.

- [ ] **Inject storage faults from the seed** into Raft's store and the WAL: lost,
      torn and misdirected writes, flipped bits, slow and full disks.
      **Done when** each fault is shown to have happened, no contract breaks while
      a quorum's disks are sound, and removing a protection is caught.

- [ ] **Have a deposed primary settle only once its commits wait.** One whose sync
      list was empty gets one that names nobody (`leave_older_leaders` in
      `reconciler/follow.rs`), and says where its WAL ends (`process/settle.rs`)
      before its checkpointer has read that list. Until then a session that opened
      a read-write transaction of its own still has its commit acknowledged, past
      the end the new leader was told. It takes a committed async fallback. The
      list was seen unread on 18.7 with the checkpointer stopped; a lost write is
      not demonstrated.
      **Done when** a test on a real server stops the checkpointer, sees such a
      commit acknowledged after the node has settled, and then sees it wait.

- [ ] **Open with a survivor whose restored backup is older than its record.** It
      had confirmed more than its server holds, and says so (`GaveUp`). Once the
      node that has the rest is lost for good, the two survivors stay closed, also
      with `--accept-write-loss`: what was given up may still be in a directory
      that holds a database. Emptying that one should help. Found by reading, not
      demonstrated.
      **Done when** a simulated schedule shows the survivors closed, and an
      operator opens them by a step that `docs/RUNBOOK.md` names.

- [ ] **Clone a node whose rewind needs WAL the leader has recycled.** A rewound
      node takes no session before it has the leader's WAL from the fork on. If
      that is recycled already, it waits for as long as that leader leads
      (`await_consistency` in `process/follow.rs` clones it only for another one):
      the cluster is a copy short, and with a second node lost it does not serve.
      Found by reading, not demonstrated.
      **Done when** a test on a real server recycles that WAL during the rewind,
      shows the node waiting, and then sees it cloned.

- [ ] **Hold the model PostgreSQL to a real one.** Run the same operations against
      both and compare what the simulation relies on.
      **Done when** each behaviour the model claims is compared, and changing the
      model in any of them fails the test.

- [ ] **Prove the decisions that carry the contracts** with Kani (Tier 7): the
      clearing of a leader, the lease and the hold-down, what a rewind may discard, the sync
      quorum, LSN and timeline parsing, and the frame codec.
      **Done when** a ledger lists each with its bounds, CI checks them, and each
      family has a proof that must fail.

- [ ] **Run Jepsen in CI, and with its clock faults** (Tier 6). The tests have run
      by hand on LXC containers alone, whose clocks cannot be moved apart.
      **Done when** a run of `jepsen.yml` is green, the two broken clusters it
      must catch included, and a run with `--nemesis clock` on nodes made by
      `bin/nodes up --vm` is reported.

- [ ] **Prove the red-nightly issue live.** `red-nightly.yml` keeps one issue
      per scheduled workflow whose newest scheduled run is not green, and only
      its unit tests have exercised it: it runs from `main` alone. Take a
      workflow whose newest scheduled run is green. `gh run rerun <id>`, then
      `gh run cancel <id>`, must open its issue; `gh run rerun <id>`, left to
      finish, must close it.
      **Done when** a deliberately failed scheduled run opens the issue and
      the following green run closes it.

- [ ] **Delete `overnight_test.py`** (Class B). No workflow runs it, and it
      pauses for literal seconds throughout. Its read-only Raft directory and
      its rotation of the TLS certificates need a case each first, unless one
      has them already.
      **Done when** it is gone, and `SLEEPS_UNREAD` in `lint_matrix.py` with it.
