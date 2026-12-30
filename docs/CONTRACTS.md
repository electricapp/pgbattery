# pgbattery Correctness Contracts

This document formally defines the correctness contracts for pgbattery. The
**machine registry** is [`docs/contracts.yaml`](contracts.yaml) (IDs, severities,
FATAL inversions). Narrative lives here; `lint_matrix.py` reads the YAML.

Every CI test case must reference at least one contract ID. A violation of any
FATAL contract is a release-blocking bug.

---

## Write Contracts

### W1 — ACKed Write Durability (FATAL)

An acknowledged write (connection received success response) must survive every
supported fault (leader crash, network partition, rolling restart, one node's
disk failing it) and appear exactly once in the final database state.

The promise holds while sync is the committed mode, and nothing else is ever
committed unless an operator set `async_fallback_after_ms`: without a standby,
commits wait. Where it is set, from the commit of
`SetSyncMode{active: false}` to the commit of the return, async is in force: the
leader acknowledges what no standby has, and a failover may lose it. Up to
16 MB of WAL is discarded (the async RPO); a former primary holding more
refuses to discard it and stays out. The return is committed once commits wait
for the standbys again and those hold everything acknowledged until then, so
from there on the promise covers those writes too.

A write that as many standbys as sync requires held when it was acknowledged
survives in either mode (L3), so async risks only the others. An acknowledgement
does not say which it was, so without knowing the committed mode a client can
rely on the async promise only.

No node gives up a copy that it gave its word for before another whole one exists
besides the leader's. A node that has to be cloned keeps its directory until the
clone beside it is whole, so the leader can be lost for good at any moment of
that. A backup that an operator has restored over a node's directory, and the
removal of a voter, do not ask yet (`HARDENING.md`, "Destroy no confirmed copy
before another exists").

A disk fails a node by losing what it reported flushed, or by changing it. The
write is then on the others, so the node must take what it lost from them, and
must neither lead without it nor hand a client a value nobody wrote. One disk at
a time: if every copy of a write is lost, no contract covers it. The promise is
not kept yet if the node is back before the others have a leader (`HARDENING.md`,
"Take no restarted node at its word alone").

**Violation**: data loss or duplicate write after failover; a damaged value
served as though it were good.

**Tests**: `acked-write-durability`, `failover-commit-boundary`, I1/I2/I3 in
`correctness-lite-invariants`. Under faults the clean matrix cannot produce:
`testing/durability_crash.py` (un-fsynced writes discarded with the process),
`testing/torn_write.py` (a half-written WAL segment or control file), and
`testing/wal_enospc.py` (the leader unable to allocate its next WAL segment).
For one disk failing its node, with clients writing throughout, the Elle
matrix's storage attacks: `fsync_drop` (a standby and then the leader lose
flushes they vouched for) and `bit_flip` (a table page and the WAL of the
leader change by a bit). Their inversions take the quorum and the page checksum
away, and Elle must refuse both.

---

### W2 — At-Most-Once Write Delivery (FATAL)

No write may be committed more than once. The PRIMARY KEY constraint on the
cluster must hold under all replication paths including split-brain recovery.

**Violation**: duplicate rows after failover, replication slot replay, or rogue
promotion.

**Tests**: `concurrent-writes-failover`, `rogue-pg-promote`, I3 / B3 / B4 in
`correctness-lite-invariants`.

B3 and B4 are the load-bearing oracles here: a sum-conservation check cannot
see a transfer applied twice, so B3 asserts each attempted transfer id appears
at most once (exactly once if acked) in `bank_ledger`, and B4 reconciles every
balance against the distinct ledger entries.

---

### W3 — DDL Atomicity (FATAL)

CREATE TABLE, CREATE INDEX, and other DDL must be fully committed or fully
absent after failover. Partial schema state (table without its PRIMARY KEY,
orphaned index without its table) must never persist.

**Violation**: catalog inconsistency after failover mid-DDL.

**Tests**: `ddl-failover`.

---

## Leadership Contracts

### L1 — Single Writable Leader (FATAL)

At most one node may be in write-accepting state at any point in time.
Two concurrent nodes with valid leases constitute a split-brain violation.

**Violation**: two nodes both accepting writes concurrently.

**Tests**: `stale-leader-fencing`, `rogue-pg-promote`, I4 in
`correctness-lite-invariants`. Directly, by racing concurrent writes at all
three internal PG ports: `testing/dual_writability_prober.py`, run standalone
and again inside `testing/wal_enospc.py`'s full-disk window. That a deposed
leader's lease ends before its successor's begins is proved for every time, also
for votes that take any time to come in (`no_two_nodes_hold_authority_at_once` in
`governor/raft/proofs.rs`; bounds and assumptions in `proofs/ledger.tsv`). That
no two nodes lead one term, which it assumes, the simulation checks at every
election.

---

### L2 — Lease-Fenced Write Rejection (FATAL)

With synchronous replication in force, no write whose entire lifespan falls
inside a quorum-loss window may be acknowledged: it waits for a standby that is
gone, and the lease then fences the leader.

In a committed async fallback a write waits for nobody, so the leader may
acknowledge until its lease runs out, one lease after it last heard a quorum.
Those writes carry the async mode's loss bound (L3), like every other one it
acknowledges. After that lease, none may be acknowledged in either mode.

A node that shuts down gives its lease up, and is held to the same: the fence
runs until PostgreSQL is gone, and kills it if it can be neither fenced nor
stopped, whatever hangs.

**Violation**: with sync in force, an acked write inside a majority-loss window;
in async fallback, one acked more than a lease into it; a server left running by
a process that has shut down.

**Tests**: `majority-loss`, `async-degraded-durability`, I5 in
`correctness-lite-invariants`. In `src/governor/simulation/`, clients of the
internal port write on through every lapse and every shutdown, also one that
finds the supervisor's lock taken.

An ack whose lifespan only _overlaps_ the quorum-loss window is outside this
contract's letter and is reported as the non-fatal `I5-WARN` observation rather
than silently dropped from the analysis.

---

### L3 — LSN-Safe Promotion (FATAL)

A primary opens only on a leader that has every write that as many standbys as
sync requires held when it was acknowledged. Before it opens, a majority of
voters stops confirming commits to any older leader and says where its WAL ends,
and the leader has all of it.
One that lacks some hands the leadership to the voter with the most. Whom Raft
elects does not depend on WAL, and neither does the contract on the replication
mode.

**Violation**: a leader promotes, or opens writes, without such a write, causing
unrecoverable data loss.

**Tests**: `tla/clearance.tla` and its five counterexamples; proved over the
shipped `judge` for up to five voters
(`no_leader_of_five_opens_without_a_write_there_is` in
`governor/settlement/proofs.rs`); unit and property tests in
`governor/settlement.rs`
(`a_leader_one_byte_short_waits_for_the_others_and_then_hands_over`,
`a_hand_over_always_goes_up`); `crates/pgbattery-supervisor/tests/settled_wal.rs`
against a real PostgreSQL; every schedule of the simulation, and
`a_write_acknowledged_as_sync_returns_survives_the_leader`.
`testing/torn_raft.py` covers the storage side of the same property: a node
whose `raft.db` was torn must tolerate the damage cleanly or refuse to start,
never come back voting on a store nothing vouched for.

---

### L4 — Reads Under the Leader's Lease (FATAL)

A read through any node's gateway is answered by the leader while its lease
holds, so it sees every write acknowledged before it began. A deposed leader's
PostgreSQL goes on answering reads, and its fence makes commits visible that no
other node holds, so no gateway passes on what it answers after that lease. A
follower's gateway relays only while it can show that the lease holds, by the
leader's answer to a question it asked. A lease that lapsed and came back
covers no read until writes are open again, which takes standbys that hold
every commit readable on the leader. A lease given up early, to a hand-over, a
higher term or a shutdown, ends no session before the last answer given to a
follower has run out, and a primary found at boot is not started before then.
This is the rule by which gateways keep T1. Under a committed async fallback,
until the leader has its sync list back, nothing is waited for: a value that was
read can be lost with the leader, as an acknowledged write can (W1).

One commit escapes it, readable before a standby holds it with writes open
throughout: one whose client cancels its wait, which PostgreSQL answers with a
warning. The gateway holds back no cancel: it cannot see the wait, and a backend
can enter it between a look and the signal. Holding every cancel would leave a
client stuck on its commit for as long as no standby answers. A backend that
crashes releases such commits too, but takes the server with it
(`restart_after_crash = off`), and a server that starts serves nobody until
writes open.

**Violation**: a gateway passes on an answer that the leader gave without its
lease, or relays to a leader that shows commits too few standbys hold.

**Tests**: `a_follower_stops_relaying_to_a_leader_without_a_quorum` in
`governor/cluster_tests.rs`, and the unit tests of
`gateway/handlers/lease_gate.rs`. Missing a successor's writes takes five nodes:
only there can a follower be cut off with a leader that has lost its majority.
Reading a commit that is then lost takes three: a leader is cut off for longer
than its quorum timeout, heals before anyone else is elected, and dies. Its
followers name it throughout, so they relay to it before its lease is back as
well as after. For the time after,
`a_returned_lease_serves_nobody_until_a_standby_holds_what_was_released` in
`governor/reconciler/mod.rs` and the simulation hold the write gate to this
contract. For a lease that goes early, the simulation looks at what a server
shows whenever it ends sessions or starts while a gateway relays to it. The rule
itself is `tla/read_lease.tla`.

---

## Liveness Contracts

### V1 — Bounded Failover Recovery (non-fatal / SLO)

After a supported fault (leader crash, single-node failure), a writable leader
must be elected within 30 seconds on a healthy 3-node cluster. A leader whose
disk hangs has failed too, and is taken for failed once one small write on it has
not ended for 10 seconds (`governor/disk_watch.rs`).

One case is outside the 30 seconds. With one node down, the leader opens only
once the other has said where its WAL ends (L3), and a PostgreSQL that has
restarted cannot say so before it has replayed all the WAL it holds. That is the
WAL since its last restartpoint, about 5 minutes (`checkpoint_timeout`) or 1 GB
(`max_wal_size`) of writes, and whatever it had received and not replayed. Writes
stay closed for that long, and the leader's log names the voter and what it
answered (`Replaying`).

A standby can neither lead nor follow a new leader before it has replayed what it
received. So a query on a standby that is in the way of that is cancelled at once
(`max_standby_streaming_delay` and `max_standby_archive_delay` are 0). If an
operator raises these with `ALTER SYSTEM`, or sets `recovery_min_apply_delay`,
there is no bound.

Nor does the time count in which a node that the majority needs is copying its
database. That takes as long as the database is large, and until it is done the
node can acknowledge nothing. One that streams from the leader, and is rebuilt
for a damaged page, goes on acknowledging meanwhile.

And if every running node that has the most WAL has a damaged page, a node that
has to be copied cannot be, and one that has less cannot know that nothing of the
rest was acknowledged. Which of them to give up is an operator's to say
(`docs/RUNBOOK.md` §11).

The same goes for WAL that a voter told the leader of and that its disk has lost
since. The voter may have confirmed what was in it. The leader opens once
somebody else turns out to have it, or an operator says to go on without
(`cluster remove --accept-write-loss`).

A leader can also be cut off from the standbys its commits wait for, or from the
port of every other PostgreSQL, and keep its lease by a voter that streams
nothing. A connection that died, or whose standby has a disk that hangs, is given
up after 10 seconds. Three seconds later the leader looks for a voter that a
majority could follow as it is, and hands over to it. Only where there is none
does anybody wait for a copy (`reconciler/succession.rs`).

**Violation**: cluster stuck with no leader for > 30 seconds after a supported
fault.

**Tests**: `wait_cluster` timeout budgets in `ha-sequential`,
`ha-controlplane-pr` (`max_wait_cluster_seconds: 90`).

---

### V2 — Follower Resync (non-fatal / SLO)

A node that falls behind or whose data directory is corrupted must
automatically resync from the leader (via pg_basebackup) and rejoin the cluster
without operator intervention. It needs room for a second copy: its own stays
until the new one is whole (W1).

A page that fails its checksum is such corruption. A standby that has met one is
rebuilt. A leader hands over to a standby that has none, and is rebuilt then. A
page that nobody has read is not known to be damaged. If nobody has a good copy
of everything, V1 says what follows.

**Violation**: node never rejoins after corruption or extended partition.

**Tests**: `diverged-node-rejoin`, `rewind-past-recycled-wal`, `wal-hole-resync`, `wal-hole-resync-across-timeline`, `storage-fault-recovery`, and the Elle matrix's `fsync_drop` and `bit_flip`, which wait for each damaged node to hold everything again.

---

## Session Contracts

### S1 — In-Transaction Failover Behavior (FATAL)

An open transaction on the old leader must be terminated (connection closed or
error returned to client) during failover. It must never be silently committed
on the new leader.

**Violation**: phantom commit of an in-flight transaction on the new leader.

**Tests**: `failover-commit-boundary`, `prepared-transaction-semantics`.

---

### S2 — Session Continuity Post-Failover (non-fatal / SLO)

Idle client sessions connected to the gateway must reconnect to the new leader
within the gateway's probe interval. Long-lived idle sessions may be
disconnected; the client is responsible for reconnection.

**Tests**: `gateway-connection-survival`, `session-semantics-contract`.

---

## Transaction Contracts

What a transaction is promised depends on how its session reached the server.

### T1 — Strict Serializability Through the Gateway (FATAL)

The answered `SERIALIZABLE` transactions of gateway sessions have the effect of
running one at a time, in an order that puts each after every one answered
before it began. The same holds for a transaction that wrote through a node's
internal port and was answered.

A transaction whose `COMMIT` was not answered ran once or not at all, and ran if
any other has read what it wrote.

Under a committed async fallback a failover may drop the last commits of the
log (W1), and the next one may bring them back in place of what was committed
since. A transaction on a dropped branch goes with it, one that only read
included. What remains is strictly serializable.

PostgreSQL documents only that `SERIALIZABLE` has _some_ serial order. The order
in time comes from the cluster: one writable primary (L1), answers only under
the leader's lease (L4), and commits visible before they are answered. A read of
the one commit that escapes L4 can be of a value that a failover then loses.
Lower isolation levels get what PostgreSQL gives them.

**Violation**: a cycle of dependencies among answered transactions: a stale
read, a lost update, write skew, a read of what never committed or what a
failover then lost, or an answered commit that later reads lack.

**Tests**: `src/governor/simulation/serializability.rs` over every simulated
schedule, Elle in `testing/run_elle_matrix.sh`, and Jepsen (`jepsen/README.md`).

---

### T2 — Standby Reads Are a Prefix of the Log (FATAL)

A `REPEATABLE READ` transaction on the internal port of a node in recovery sees
the state after some number of the log's commits: whole transactions, and no
commit without all those before it. Later transactions of one session never see
fewer.

It is not promised:

- **recency** — an acknowledged commit may be missing, because
  `synchronous_commit = on` waits for a standby to flush and not to replay;
- **durability** — a standby shows what it has replayed, acknowledged or not. Of
  five nodes the leader and one standby are no majority, so a failover can lose
  a commit that a standby has shown;
- **agreement with the primary's order** — commits that one standby reply
  releases become visible on the primary in any order, so a primary may show the
  second of two where a standby shows the first;
- **serializability** — a hot standby has no `SERIALIZABLE`, and its
  `REPEATABLE READ` may see a state between two transactions that no serial order
  of the primary's passes through (PostgreSQL manual, 13.6).

A session that needs any of these goes through the gateway. The internal port of
a node that is **not** in recovery promises a read-only session nothing: a
deposed primary ends its sessions every 100 ms, and one that reads in between
reads the past.

**Violation**: a standby shows part of a transaction, a commit without an
earlier one, or less than it showed the same session before.

**Tests**: `src/governor/simulation/truth.rs` over every simulated schedule.

---

## Replication Contracts

### R1 — No Replication Slot Leak (FATAL)

Physical replication slots for departed or crashed nodes must not accumulate
indefinitely. Orphaned slots that block WAL recycling must be cleaned up
automatically by the leader's reconciler.

**Violation**: pg_replication_slots contains inactive physical slots after
a node restarts or is removed.

**Tests**: `replication-slot-no-leak`.

---

### R2 — Synchronous Replica Acknowledgment (FATAL)

While at least one synchronous standby is present, the leader must not serve a
write ACK until the write has been flushed to the standby's WAL.

With more than one standby, no majority of the voters may lack an acknowledged
write, whoever joins, is promoted or is removed.

**Violation**: acked write not on standby disk before leader crash, or a change
of voters that leaves a majority without it.

**Tests**: `acked-write-durability` (sync replication path). The standby's own
flush is only observable when nothing can cover for it, which is
`testing/durability_crash.py` in `cluster-crash` mode; `testing/torn_write.py`
and `testing/torn_raft.py` cover what survives when a write reaches the disk
only in part. `crates/pgbattery-supervisor/tests/sync_list.rs` holds a real
PostgreSQL's checkpointer, on which it depends whether a commit waits at all. A
change of voters is held to it by the unit and property tests of
`governor/reconciler`, and a standby whose disk lied about that flush by the Elle
matrix's `fsync_drop`.

---

### R3 — Damaged Storage Costs No More Than a Quorum Tolerates (FATAL)

A disk may lose what was never synced, and it may also be wrong: a changed bit,
a write that never landed or landed in another's place, a read that fails or
answers with something else, a sync that fails, no space, no progress.

- **While a quorum of nodes has disks that kept what they were given, and can be
  reached**, no acknowledged write is lost, no vote is taken back, and that
  quorum serves (V1). The node with the bad disk may refuse to start, stop, or
  be rebuilt from the leader. It never answers from data it cannot vouch for.
- **Past that** the cluster may stop, and may need an operator. It still
  answers nothing it cannot vouch for: L1, L2 and the vote hold whatever is
  damaged. One limit: at three nodes a write is acknowledged on two. If one of
  them loses it with its disk while the other is away, the two that are left can
  elect a leader without it. That is two faults, and no node can tell: recovery
  does not say that WAL is gone. A third node that is being rewound counts for
  nothing until that is done.

What each store vouches with:

- The Raft store is read from the disk once and checked whole as it opens, and
  every write is in both of redb's commit slots before it is acknowledged. It
  opens with what it acknowledged, and perhaps the one write that failed or was
  under way, or not at all. What it opens with it owes from then on, also what
  only the page cache still had: an open commits that to both slots anew, and
  checksums tell a later one if the disk lacks some of it.
- PostgreSQL reads a page whose checksum fails as an error. Its WAL carries a
  CRC, but crash recovery ends at a damaged record as it does at the end of the
  log, so only another copy shows that WAL is gone. A crashed primary therefore
  comes back as a standby, which writes nothing in that place and says no more
  than it holds.

**Violation**: a store that opens with another vote or log than it acknowledged;
an acknowledged write gone with a quorum's disks good and in reach; a primary
that goes on without WAL it had acknowledged.

**Tests**: `src/governor/simulation/`: `storage_faults.rs` damages both stores
from the seed and knows which of the two rules a run is under, and
`store_trials.rs` holds the Raft store to it fault by fault. On real servers,
`testing/torn_raft.py`, `storage-fault-recovery` and the Elle matrix's
`bit_flip`.

---

## Upgrade / cutover contracts (Track C)

Clusters are named by `Config::cluster_id`; "blue" and "green" below are the
roles a cluster plays in one migration, not identifiers the code compares.

### U1 — Cross-Cluster Single Write Authority (FATAL)

At most one `(epoch, cluster_id)` accepts client writes. The generalization of
L1 across both clusters. `CutoverAuthorityState::holds_client_write_authority`
is the single read; authority in transit (SEALED/DRAINING) belongs to nobody.

Enforced at two points, because a gateway-only fence is not sufficient by this
project's own standard: the gateway holds or relays, and the supervisor
revokes client DML on the local primary.

**Violation**: confirmed acceptances on both clusters for overlapping windows.

**Inversions**: `tla/cutover_authority.inv-green-self-elect.cfg`;
`tla/cutover_authority.inv-green-self-arm.cfg` (arming claims authority for
the local cluster, so an arm without the holds-authority guard self-elects a
boot-fenced recipient);
`test_a_cluster_without_authority_never_reports_holding_it`;
`test_a_fence_that_covers_nothing_is_refused` (SEAL reports success while the
app role still writes to the internal port).

### U2 — Cutover Drain Completeness (FATAL)

Every write acked by blue before SEAL is present on green after TRANSFER.

The gate is the subscriber's confirmed LSN against the LSN blue recorded at
SEAL, and SEAL fences before reading it. Committing SEAL first, or taking the
LSN from the caller, leaves acked writes past the recorded LSN.

**Violation**: missing pre-seal ack on green.

**Inversions**: `test_a_drain_short_of_the_final_lsn_is_refused`;
`test_matching_row_counts_do_not_prove_a_drain` (row-count equality passes on a
history that is missing a key).

### U3 — Sequence Non-Collision (FATAL)

After cutover, no sequence on green issues a value blue already issued.

**Violation**: green sequences not advanced past blue.

**Inversions**: `test_an_unadvanced_sequence_is_caught`;
`test_a_recipient_refusing_the_advance_is_a_contract_failure` (a sequence
missing on the recipient errors at the advance endpoint's regclass cast —
`pg_get_serial_sequence` would return NULL and make `setval` a silent no-op,
so the check would pass while blind).

### U4 — Fail-Closed Cutover (FATAL)

When the current epoch cannot be confirmed from a committed source, no cluster
takes authority. A recipient never lifts its own fence on a timeout, and a
gateway with no confirmed relay address holds rather than falling back to its
local Raft leader.

"Confirmed from a committed source" is literal across clusters: the recipient
reads the donor's status from a strict majority of the donor's own nodes and
requires all of them to describe this exact handoff. Silence counts against —
a minority cannot hold a Raft commit, so a minority cannot prove one.

**Violation**: green writable while blue unreachable before TRANSFER, or green
lifting its fence on fewer than a majority of blue's nodes.

**Inversions**: `tla/cutover_authority.inv-green-self-elect.cfg` (the accept
action with its attestation guard removed);
`test_an_unconfirmable_authority_holds_rather_than_guessing`;
`a_minority_of_donor_nodes_cannot_confirm_a_handoff`;
`silence_counts_against_the_handoff`.

### U5 — Reverse-Drain Completeness (FATAL)

While rollback is reported available, every write green has acked is on blue
or captured in the reverse slot, which must predate green's first accepted
write.

**Violation**: fence lifted before the reverse slot exists, plus a write in the gap.

**Inversions**: `test_a_write_missing_from_the_reverse_stream_is_caught`;
`test_the_reverse_handoff_names_its_slot_and_clears_sequences_first`.

---

## Contract-to-Test Index

Human-readable summary. **Lint enforces inversions from `docs/contracts.yaml`**,
not this table. Keep the two aligned when editing.

Every FATAL contract carries an **inversion**: a case or test that feeds the
oracle data it must reject, proving the oracle can fail.

| Contract                          | Severity | Primary Tests                                                                                                                                                                                                              | Inversion (proves the oracle can fail)                                                                                                                                                                                                                                                |
| --------------------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| W1                                | FATAL    | `acked-write-durability`, `failover-commit-boundary`, `correctness-lite-invariants` I1/I2, `testing/durability_crash.py`, `testing/torn_write.py` (WAL/control), `testing/wal_enospc.py`, Elle `fsync_drop` and `bit_flip` | Elle `fsync_drop_everywhere`, `assert-sanity-acked`, `assert-sanity-acked-dup`, `assert-sanity-chaos-oracle{,-post,-full}`, plus each durability suite's own inverted mode: `testing/durability_crash.py` weakened, `testing/torn_write.py` mangled, `testing/wal_enospc.py` unfilled |
| W2                                | FATAL    | `concurrent-writes-failover`, `rogue-pg-promote`, `correctness-lite-invariants` I3/B3/B4                                                                                                                                   | `assert-sanity-concurrent`, `assert-sanity-cascade-atomicity`, unit: `test_duplicate_ledger_row_flags_b3`                                                                                                                                                                             |
| W3                                | FATAL    | `ddl-failover`                                                                                                                                                                                                             | `assert-sanity-ddl`                                                                                                                                                                                                                                                                   |
| L1                                | FATAL    | `stale-leader-fencing`, `rogue-pg-promote`, `correctness-lite-invariants` I4, `dual-writability-prober`, `testing/wal_enospc.py` (prober across the full-disk window)                                                      | unit: `test_two_confirmed_acceptances_is_a_fatal_violation`, `test_split_brain_signal_flags_l2`                                                                                                                                                                                       |
| L2                                | FATAL    | `majority-loss`, `async-degraded-durability`, `correctness-lite-invariants` I5                                                                                                                                             | unit: `test_contained_ack_is_fatal_i5`, `test_fence_failure_signal_flags_l2`                                                                                                                                                                                                          |
| L3                                | FATAL    | proof: `no_leader_of_five_opens_without_a_write_there_is`, unit: `a_hand_over_always_goes_up`, `testing/torn_raft.py` — a torn `raft.db` must tolerate or refuse, never vote on a store nothing vouched for                | unit: `test_emergency_fence_without_confirmation_flags_l3`, proof: `must_fail_one_confirmation_fewer_is_enough`, the simulation's `OpensWithoutAsking` and `SettlesWhileStreaming`, `testing/torn_raft.py` run with the store mangled past repair                                     |
| L4                                | FATAL    | unit: `a_follower_stops_relaying_to_a_leader_without_a_quorum`, `a_client_waits_for_the_lease_to_be_shown_again`; live: `trace-validation`, whose `trace_lease` rule holds a follower's evidence to its leader's fence     | unit: `an_answer_that_outlived_the_leaders_lease_is_withheld`; `tla/read_lease.inv-evidence-from-arrival.cfg`, `tla/read_lease.inv-answer-runs-to-lease-end.cfg`; the drift in `testing/trace_lease.py`                                                                               |
| Linearizability (single-register) | FATAL    | `linearizability-register`                                                                                                                                                                                                 | `testing/test_checker_sanity.py` — every `assert_flagged` case, Elle `bit_flip_unchecked`                                                                                                                                                                                             |
| V1                                | SLO      | `ha-sequential` wait budgets, `ha-controlplane-pr`                                                                                                                                                                         | —                                                                                                                                                                                                                                                                                     |
| V2                                | SLO      | `diverged-node-rejoin`, `rewind-past-recycled-wal`, `wal-hole-resync`, `wal-hole-resync-across-timeline`, `storage-fault-recovery`                                                                                         | `assert-sanity-diverged`                                                                                                                                                                                                                                                              |
| S1                                | FATAL    | `failover-commit-boundary`, `prepared-transaction-semantics`                                                                                                                                                               | `assert-sanity-commit-boundary`                                                                                                                                                                                                                                                       |
| S2                                | SLO      | `gateway-connection-survival`, `session-semantics-contract`                                                                                                                                                                | `assert-sanity-gateway-migration`                                                                                                                                                                                                                                                     |
| T1                                | FATAL    | `src/governor/simulation/` over every schedule, Elle, Jepsen                                                                                                                                                               | unit: `every_sabotage_is_caught`, `a_stale_read_is_g_single_in_real_time`, `write_skew_is_g2`, `a_history_it_cannot_decide_is_an_error`; `t1-*.json` in the simulation's corpus                                                                                                       |
| T2                                | FATAL    | `src/governor/simulation/` over every schedule                                                                                                                                                                             | unit: `every_sabotage_is_caught`, `a_standby_may_lag_and_not_go_back`                                                                                                                                                                                                                 |
| R1                                | FATAL    | `replication-slot-no-leak`                                                                                                                                                                                                 | `assert-sanity-slot-leak`                                                                                                                                                                                                                                                             |
| R2                                | FATAL    | `acked-write-durability` (sync path), `testing/durability_crash.py` cluster-crash, `testing/torn_write.py`, `testing/torn_raft.py`                                                                                         | `assert-sanity-acked-dup`, `testing/durability_crash.py` weakened under cluster-crash, `testing/torn_write.py` with full_page_writes off, `testing/torn_raft.py` mangled                                                                                                              |
| R3                                | FATAL    | `src/governor/simulation/`: `a_store_that_opens_answers_with_what_it_acknowledged`, `no_seed_breaks_a_contract`                                                                                                            | `a_store_that_opens_unchecked_is_caught`; `every_sabotage_is_caught`: a store that answers before it syncs, a primary that recovers in place, pages without checksums; `no_kept_failure_comes_back`: a leader kept on a hung disk                                                     |
