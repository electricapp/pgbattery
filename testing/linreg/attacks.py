"""Fault injectors and the attack table.

An attack raises unless its fault took effect: a run whose fault hit nothing
finds no anomaly and would report PASS. `fault_primitives` verifies the effects
and resolves docker names against the active compose project. It returns once
the fault it was meant to provoke has been seen, or was held for its span.
"""

from __future__ import annotations

import contextlib
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import Final

import api_models
import fault_primitives as fp
import settle
import topology
from fault_timing import Span, hold
from linreg.cluster import NODES
from linreg.config import WorkloadConfig
from linreg.records import History
from waiting import T, WaitTimeout, await_until


@dataclass
class InjectorOutcome:
    """Whether a fault fired from a thread finished, and why not if it did not.

    An exception raised in a daemon thread is printed to stderr and then
    discarded: the run continues, finds no anomaly in a workload that was never
    faulted, and reports PASS. So whoever started the thread reads this.
    """

    error: BaseException | None = None
    finished: bool = False


def run_injector(inject: Callable[[], None], outcome: InjectorOutcome) -> None:
    """Call `inject`, recording how it ended."""
    try:
        inject()
    except BaseException as exc:
        outcome.error = exc
    finally:
        outcome.finished = True


EFFECT_TIMEOUT_S: Final[float] = 120.0
"""Ends a hang. The longest failover takes a small part of it."""


def _await(probe: Callable[[], T | None], what: str) -> T:
    try:
        return await_until(probe, budget=EFFECT_TIMEOUT_S, describe=what, interval=0.2)
    except WaitTimeout as exc:
        raise fp.FaultEffectNotObserved(f"no {exc}") from exc


def _leader(*instead_of: str) -> str:
    """Whoever may write, once that is none of `instead_of`. Each node is asked
    of its own lease: the management API names a dead leader until there is a
    new one, and a fault aimed at that one hits nothing."""
    others = [node for node in NODES if node not in instead_of]
    return _await(lambda: fp.find_lease_holder(others), f"lease held by one of {others}")


def _must(cmd: str, timeout_s: float = 10.0) -> None:
    """Run the command a fault consists of; a refusal is no fault."""
    result = fp.run(cmd, timeout_s)
    if not result.ok:
        raise fp.FaultInjectionError(f"{cmd!r} failed ({result.rc}): {result.output.strip()}")


def _api(node: str) -> str:
    return f"http://localhost:{fp.MGMT_PORTS[node]}/api/v1"


def _post(node: str) -> str:
    """The start of a command that posts to `node`, with the token `.env` or
    the environment gives. It fails on any answer but a success."""
    return (
        "[ ! -f .env ] || . ./.env; curl -sS --fail-with-body -X POST --max-time 30 "
        f'-H "x-pgbattery-token: $PGBATTERY_MANAGEMENT_API_TOKEN" {_api(node)}'
    )


def kill_leader() -> None:
    """Kill the leader's container, and see it down."""
    fp.kill_container(_leader())


def partition_leader() -> None:
    """Detach the leader from the cluster network until another node leads."""
    leader = _leader()
    with fp.network_detached(leader):
        _leader(leader)


def freeze_leader() -> None:
    """SIGSTOP pgbattery on the leader until another node leads. Its PostgreSQL
    runs on, and is a primary still when pgbattery wakes."""
    leader = _leader()
    pids = [p.pid for p in fp.read_processes(leader) if p.args.split()[:1] == ["pgbattery"]]
    if not pids:
        raise fp.FaultPreconditionError(f"{leader} runs no pgbattery to freeze")
    signalled = " ".join(map(str, pids))
    _must(fp.compose_exec(leader, f"kill -STOP {signalled}"))
    try:
        fp.verify_processes_stopped(fp.read_processes(leader), target=leader, expected_pids=pids)
        _leader(leader)
    finally:
        _must(fp.compose_exec(leader, f"kill -CONT {signalled}"))


def transfer_leader() -> None:
    """Have the leader hand over to the next node. The endpoint answers with
    success only once somebody else leads."""
    leader = _leader()
    target = NODES[(NODES.index(leader) + 1) % len(NODES)]
    _must(f"{_post(leader)}/cluster/transfer-leadership/{fp.NODE_IDS[target]}", 35.0)


def cascade_kill() -> None:
    """Kill the leader and start it again, and kill whoever leads next."""
    for _ in range(2):
        leader = _leader()
        fp.kill_container(leader)
        fp.start_container(leader)


def quorum_loss() -> None:
    """Kill the followers that are up until the leader has given up its lease;
    restore one to regain quorum."""
    leader = _leader()
    states = {node: fp.read_container_runstate(node) for node in NODES if node != leader}
    followers = [node for node, state in states.items() if state and state.status == "running"]
    if not followers:
        raise fp.FaultPreconditionError(f"{leader} leads with no follower up to kill")
    for node in followers:
        fp.kill_container(node)
    _await(
        lambda: True if fp.read_metric(leader, fp.LEASE_METRIC) == 0.0 else None,
        f"end to {leader}'s lease",
    )
    fp.start_container(followers[0])


def asymmetric_partition() -> None:
    """One-way packet drop until another node leads: the leader can SEND to its
    followers but can't RECEIVE from them.

    Classic split-brain pattern: leader continues sending AppendEntries
    that go unacknowledged (heartbeats blackholed at the inbound side),
    while followers see no leader and start an election. Tests pre-vote +
    lease-step-down logic against bidirectional-reachability assumptions.
    """
    leader = _leader()
    # One window per peer, each verified: the primitive confirms the rule is
    # installed *and* matched packets, so a rule that exists but drops nothing
    # is a failure rather than a quiet pass.
    with contextlib.ExitStack() as stack:
        for peer in (n for n in NODES if n != leader):
            stack.enter_context(
                fp.partition_asymmetric(peer, leader, direction=fp.Direction.INBOUND)
            )
        _leader(leader)


def network_slow() -> None:
    """Hold 250 ms of latency on the leader's eth0 across several leases.

    Tests Raft heartbeat / lease-renewal tolerance to slow links. A
    leader whose AppendEntries take longer than the election timeout to
    arrive at a follower will be deposed even if nothing is actually
    broken.
    """
    with fp.partition_lossy(_leader(), drop_pct=0.0, latency_ms=250):
        hold("2.5 x lease")


def network_loss() -> None:
    """Drop 30% of the packets on the leader's eth0 across several leases.

    Different failure mode from full partition: some RPCs get through
    after retries, some don't. Exposes resends, idempotency, and
    duplicate-handling bugs that clean disconnects can't.
    """
    with fp.partition_lossy(_leader(), drop_pct=30.0, latency_ms=0):
        hold("2.5 x lease")


CLOCK_SKEW_MS: Final[int] = 30_000


def clock_skew() -> None:
    """Jump the leader's clock forward via libfaketime, across several leases.

    The container's libfaketime reads `/tmp/faketime` every call (no
    cache) and applies the offset. Tests `LeaseState`'s claim of
    monotonic-clock immunity: even if wall time jumps, the lease's
    Instant-based math should still expire at the right monotonic moment.
    """
    leader = _leader()

    def ahead_of_host_ms() -> float:
        return fp.read_container_unix_ms(leader) - time.time() * 1_000

    before = ahead_of_host_ms()
    try:
        _must(fp.compose_exec(leader, fp.faketime_write_cmd(CLOCK_SKEW_MS), as_root=False))
        fp.verify_clock_offset(
            target=leader,
            observed_ms=ahead_of_host_ms() - before,
            expected_ms=CLOCK_SKEW_MS,
            tolerance_ms=2_000,
        )
        hold("2.5 x lease")
    finally:
        _must(fp.compose_exec(leader, fp.faketime_write_cmd(0), as_root=False))


def pg_only_kill() -> None:
    """Kill the leader's postgres processes, leaving pgbattery alive.

    Tests the supervisor's PG-death detection in isolation. Different
    from `kill_leader` (which terminates the whole container):
    here, pgbattery sees PG die and must restart it without losing
    leadership unnecessarily, or step down cleanly if restart fails.
    """
    # pkill fails when it finds none to kill.
    _must(fp.compose_exec(_leader(), "pkill -KILL postgres"))


def fsync_stall() -> None:
    """Stop the leader's checkpointer: its PostgreSQL is alive but unhealthy.
    Commits go on, since each backend flushes its own."""
    with fp.sigstop_checkpointer(_leader()):
        hold("1.5 x lease")


def flap_partition() -> None:
    """Repeatedly partition then heal the leader on tight intervals.

    Each cycle cuts whoever leads for one heartbeat, and leaves it be for
    another. Stresses election storm + leader oscillation: every break may
    trigger a new election; every heal may cause the deposed leader to fight
    back.
    """
    for _ in range(8):
        with fp.network_detached(_leader()):
            hold("1 x heartbeat")
        hold("1 x heartbeat")


WITNESS: Final[str] = "docker compose --profile witness"
EMPTY_WITNESS: Final[str] = (
    f"{WITNESS} run --rm --no-deps --entrypoint sh witness -c "
    f"'rm -rf {fp.PG_DATA_DIR}/* {fp.PG_STATE_DIR}/raft/*'"
)


def membership_change() -> None:
    """Kill the leader while a node (the witness) joins, see the join finish
    under whoever leads next, and take the witness out again.

    Two correctness-critical state machines interact: Raft membership change
    and Raft leader election. How far the join has come when the leader dies
    cannot be chosen from out here.
    """
    witness = topology.TOPOLOGY.by_service("witness")
    _must(f"{WITNESS} up -d witness", 60.0)
    leader = _leader()
    fp.kill_container(leader)
    fp.start_container(leader)

    def joined_under() -> str | None:
        # It gives up when the peer it asked is gone, and nothing restarts it.
        fp.run(f"{WITNESS} up -d witness", 60.0)
        now = _leader()
        listed = fp.run(f"curl -sf --max-time 2 {_api(now)}/cluster/members")
        members = api_models.parse_or_none(api_models.Members, listed.stdout)
        return now if members and witness.node_id in members.node_ids else None

    now = _await(joined_under, "end to the witness's join")
    _must(f"{_post(now)}/cluster/remove/{witness.node_id}", 35.0)
    _must(f"{WITNESS} stop witness", 60.0)
    _must(EMPTY_WITNESS, 60.0)
    _must(f"{WITNESS} rm -sf witness", 60.0)


# ─────────────────────────────────────────────────────────────────────────────
# Disk-layer attacks, not implemented
# ─────────────────────────────────────────────────────────────────────────────
#
# Both need changes to the image or to compose. They are registered so that
# `--attack fsync_drop` names what is missing, and are in neither
# `run_elle_matrix.sh`'s ALL_ATTACKS nor the storm's pool until they work.


_FSYNC_DROP_PRECONDITION = (
    "fsync_drop requires libeatmydata preloaded into the postgres process.\n"
    "  To enable, in Dockerfile add:\n"
    "    RUN apt-get update && apt-get install -y libeatmydata1\n"
    "  Modify config/nodeN.toml so pgbattery starts postgres with\n"
    "    env LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libeatmydata.so\n"
    "  ... only after `touch /tmp/fsync_drop_enabled`. The fault-injection\n"
    "  hook below toggles that sentinel + SIGHUPs postgres so fsync()\n"
    "  becomes a no-op only inside the chaos window.\n"
    "  Smoke-validate by running `eatmydata pg_isready`; check that\n"
    "  pg_stat_database shows blks_hit increasing but pg_xact files don't\n"
    "  fsync() during the window.\n"
    "  Then remove this guard and the matching ALL_ATTACKS / chaos_storm\n"
    "  exclusion."
)


def fsync_drop() -> None:
    """True fsync drop via libeatmydata LD_PRELOAD.

    Distinct from `fsync_stall` (SIGSTOP the checkpointer): a real
    fsync drop returns success immediately *without* flushing, so PG
    acks the commit but the data isn't durable.
    """
    raise NotImplementedError(_FSYNC_DROP_PRECONDITION)


_BIT_FLIP_PRECONDITION = (
    "bit_flip requires a corruptible block device under /var/lib/postgresql.\n"
    "  Approach A (recommended): docker-compose sidecar exposing an `nbd-server`\n"
    "  backed by a file. The nbd-client in each pgbattery container mounts it\n"
    "  at /var/lib/postgresql. At fault time, send the nbd-server a SIGUSR1 to\n"
    "  enter corrupt-on-write mode, then SIGUSR2 to restore.\n"
    "  Approach B: dmsetup `flakey` target wrapping a loop device. Requires\n"
    "  privileged: true and CAP_SYS_ADMIN in compose; less portable but no\n"
    "  sidecar.\n"
    "  Either approach: validate by torturing PG with `pgbench -c8 -T30` and\n"
    "  checking that pg_amcheck reports corruption afterward.\n"
    "  Then remove this guard."
)


def bit_flip() -> None:
    """Random bit-flip on writes to the leader's PG data volume: the only test
    of detecting and recovering from on-disk corruption."""
    raise NotImplementedError(_BIT_FLIP_PRECONDITION)


ATTACK_DISPATCH: Final[dict[str, Callable[[], None]]] = {
    "kill": kill_leader,
    "partition": partition_leader,
    "freeze": freeze_leader,
    "transfer": transfer_leader,
    "cascade": cascade_kill,
    "quorum_loss": quorum_loss,
    "asymmetric_partition": asymmetric_partition,
    "network_slow": network_slow,
    "network_loss": network_loss,
    "clock_skew": clock_skew,
    "pg_only_kill": pg_only_kill,
    "fsync_stall": fsync_stall,
    "flap_partition": flap_partition,
    "membership_change": membership_change,
    "fsync_drop": fsync_drop,
    "bit_flip": bit_flip,
}

STORM_KINDS: Final[tuple[str, ...]] = (
    "kill",
    "partition",
    "freeze",
    "transfer",
    "asymmetric_partition",
    "network_slow",
    "network_loss",
    "clock_skew",
    "pg_only_kill",
    "fsync_stall",
    "flap_partition",
)

ATTACKS: Final[tuple[str, ...]] = (*ATTACK_DISPATCH, "chaos_storm")


def attack_named(name: str, seed: int) -> Callable[[], None]:
    """The storm is the one attack that draws, so the run's seed reaches it."""
    return partial(chaos_storm, seed) if name == "chaos_storm" else ATTACK_DISPATCH[name]


def storm_plan(seed: int) -> list[tuple[float, str]]:
    """The (offset, fault) schedule of a storm: 3-5 faults, drawn from `seed`
    alone, so that a failed run can be replayed."""
    rng = random.Random(seed)
    window = Span.parse("12 x lease").seconds()
    offsets = sorted(rng.uniform(0, window) for _ in range(rng.randint(3, 5)))
    return [(at, rng.choice(STORM_KINDS)) for at in offsets]


def chaos_storm(seed: int) -> None:
    """Fire the faults `seed` draws, so that some overlap and some do not."""
    start = time.monotonic()
    faults: list[tuple[str, InjectorOutcome, threading.Thread]] = []
    for at, kind in storm_plan(seed):
        time.sleep(max(0.0, start + at - time.monotonic()))  # input: the drawn schedule
        # Each fault runs in its own thread so a slow one (partition heal)
        # does not hold up the next, and records how it ended: a bare thread
        # drops its exception, and the storm then passed with nothing landed.
        outcome = InjectorOutcome()
        worker_thread = threading.Thread(
            target=run_injector,
            args=(ATTACK_DISPATCH[kind], outcome),
            daemon=True,
            name=f"storm-{kind}",
        )
        worker_thread.start()
        faults.append((kind, outcome, worker_thread))
    _settle_storm(faults)


# Ends a hang: a fault gives up on its effect well before.
STORM_JOIN_TIMEOUT_S: Final[float] = 2 * EFFECT_TIMEOUT_S


def _settle_storm(faults: list[tuple[str, InjectorOutcome, threading.Thread]]) -> None:
    """Wait for every storm fault and report each one that did not land.

    Faults aimed at the leader collide when an earlier one has killed it, so a
    single miss is the storm's nature; a storm in which nothing landed tested
    nothing and fails.
    """
    deadline = time.monotonic() + STORM_JOIN_TIMEOUT_S
    for _, _, thread in faults:
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    landed = [kind for kind, outcome, _ in faults if outcome.finished and outcome.error is None]
    for kind, outcome, _ in faults:
        if outcome.error is not None:
            print(
                f"chaos_storm: {kind} did not land: {type(outcome.error).__name__}: {outcome.error}"
            )
        elif not outcome.finished:
            print(f"chaos_storm: {kind} was still running after {STORM_JOIN_TIMEOUT_S:.0f}s")
    if not landed:
        raise fp.FaultInjectionError(
            f"chaos_storm landed none of its {len(faults)} faults "
            f"({', '.join(kind for kind, _, _ in faults)})"
        )


NO_VERDICT: Final[tuple[type[Exception], ...]] = (
    fp.FaultError,
    WaitTimeout,
    NotImplementedError,
)
"""What ends a run that then says nothing about consistency either way."""

CLEAN_STRETCH_TIMEOUT_S: Final[float] = 300.0


def drive(history: History, inject: Callable[[], None], cfg: WorkloadConfig) -> None:
    """Fire `inject` `cfg.waves` times into the workload that fills `history`.

    Every second fault follows the one before it at once, while the cluster is
    still broken. The others hit a recovered one, after `cfg.clean_ops`
    operations took effect: a checker needs a committed prefix to hang its
    edges on. As many end the run, and close the cycles a fault opened.
    """
    for wave in range(cfg.waves):
        if wave % 2 == 0:
            _clean_stretch(history, cfg.clean_ops)
        inject()
    _clean_stretch(history, cfg.clean_ops)


def _clean_stretch(history: History, ops: int) -> None:
    recover()
    goal = history.effective + ops
    await_until(
        lambda: True if history.effective >= goal else None,
        budget=CLEAN_STRETCH_TIMEOUT_S,
        describe=f"{ops} operations to take effect on a settled cluster",
        interval=0.1,
    )


def recover() -> None:
    """Bring back what the attacks left down, and see the cluster settled.

    Each fault heals its own scope in its own `finally`; the scrub is the
    backstop for a fault that crashed or a run that was interrupted, and raises
    if any residue survives it.
    """
    for node in NODES:
        fp.start_container(node)
    fp.scrub(verify=False)
    settle.healthy_leader()
    fp.scrub()
