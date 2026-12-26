"""Attacks on the disk itself: a flush that never happened, and a bit that changed.

Both need ``docker-compose.lazyfs.yml``, where what a disk holds can be read
behind PostgreSQL's back. Each breaks the disk of one node at a time, because
that is what the quorum is for: an acknowledged write survives it (W1), and the
client is never handed a value nobody wrote.

The other two attacks are their inversions. Each takes the protection away, and
the run must then be refused by the checker, or its green means nothing.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Sequence
from typing import Any, Final

import psycopg
from rich.console import Console

import fault_primitives as fp
import settle
import topology
from linreg.cluster import NODES
from linreg.effects import await_effect, current_leader

LIE_MARKER: Final[str] = "/tmp/lazyfs-fsync-lies"
"""While a node has this file its LazyFS reports flushes it does not make (see
lazyfs.patch). The entrypoint removes it, so a restarted node is honest."""

PAGE_BYTES: Final[int] = 8_192
"""Of a table and of the WAL alike."""

WAL_RECORD: Final[re.Pattern[str]] = re.compile(r"lsn: ([0-9A-F]+)/([0-9A-F]+)")

_console: Final[Console] = Console()


def _say(finding: str) -> None:
    """One line of the attack's evidence in the run's log, unwrapped."""
    _console.print(f"disk: {finding}", markup=False, highlight=False, soft_wrap=True)


def fsync_drop() -> None:
    """A standby and then the leader lose writes their disks said were flushed,
    those of a checkpoint among them: it replaces whole files, which are empty then.

    The leader goes second so that whoever takes over may be the standby that
    lost its writes first and had to fetch them again.
    """
    leader = _settled_leader()
    standby = next(node for node in NODES if node != leader)
    _lose_vouched_writes([standby], checkpoint=True)
    _await_caught_up(standby)
    leader = _settled_leader()
    _lose_vouched_writes([leader], checkpoint=True)
    _await_caught_up(leader)


def fsync_drop_everywhere() -> None:
    """Inversion: every disk lied, so no node holds the writes the cluster acked."""
    _settled_leader()
    # The next one is minutes away then. Without the files a checkpoint replaces
    # no server starts, and there would be no history to refuse.
    for node in NODES:
        _sql(node, "CHECKPOINT")
    _lose_vouched_writes(NODES, checkpoint=False)


def bit_flip() -> None:
    """One bit changes in a table page and one in the WAL of the leader's disk.

    PostgreSQL's page checksum answers for the first, with an error the client
    sees. For the second it is the record checksum, once a crash has PostgreSQL
    replay its WAL, and that says nothing to anyone: replay ends at the damage
    as it would at the end of the log. Every write past it is then gone from
    this node, which must not go on as the leader without them.
    """
    leader = _settled_leader()
    checkpointer = _stop_checkpoints(leader)
    record = _flip_wal_bit(leader)
    refused = _flip_table_bit(leader)
    if refused is None:
        raise fp.FaultEffectNotObserved(f"{leader} served a damaged page, its checksums ignored")
    _say(f"{leader} refused the damaged page: {refused}")
    _in(leader, f"kill -KILL {checkpointer}")
    _await_replay_ended_at(leader, record)
    _await_caught_up(leader)


def bit_flip_unchecked() -> None:
    """Inversion: the same bit in a table page, and nobody looks at the checksum."""
    leader = _settled_leader()
    try:
        _ignore_checksums(leader, "SET ignore_checksum_failure = on", "on")
        refused = _flip_table_bit(leader)
    finally:
        _ignore_checksums(leader, "RESET ignore_checksum_failure", "off")
    if refused is not None:
        raise fp.FaultEffectNotObserved(
            f"{leader}: the damaged page was refused with ignore_checksum_failure on, "
            f"so no client was served it and the checker has nothing to find: {refused}"
        )


def _settled_leader() -> str:
    """The leader, once every node is whole: a quorum covers for one bad disk."""
    for node in NODES:
        fp.verify_lazyfs_mounted(node)
    return settle.healthy_leader()


def _lose_vouched_writes(victims: Sequence[str], *, checkpoint: bool) -> None:
    """Cut the power to `victims` after their disks reported flushes they never made.

    They stay down until the survivors have a leader. A majority of what is left
    holds every acked write; one that includes the disk that lost them may not.
    """
    honest = {victim: _start_lying(victim) for victim in victims}
    if checkpoint:
        for victim in victims:
            _sql(victim, "CHECKPOINT")
    vouched = {victim: _vouch(victim) for victim in victims}
    ids = {victim: fp.container_id(victim) for victim in victims}
    with fp.crash_losing_unsynced_writes(victims):
        for victim in victims:
            _verify_flush_was_a_lie(victim, honest[victim], vouched[victim])
        if set(victims) != set(NODES):
            current_leader(*victims)
        fp.start_containers_by_id(ids)


def _start_lying(node: str) -> int:
    """From here on `node`'s disk makes no flush. Returns a position that WAL
    on the disk does reach past."""
    honest = _flushed(node)
    _await_flush_past(node, honest)
    _in(node, f"touch {LIE_MARKER}")
    return honest


def _vouch(node: str) -> int:
    """A position `node` said it had flushed while its disk was lying.

    The flush in progress when the marker appeared was an honest one, and the
    next was not. One more past that shows PostgreSQL believed it.
    """
    vouched = _await_flush_past(node, _await_flush_past(node, _flushed(node)))
    _await_flush_past(node, vouched)
    return vouched


def _verify_flush_was_a_lie(victim: str, honest: int, vouched: int) -> None:
    """Read the dead node's disk: WAL past `honest`, and none past `vouched`.

    The first is what makes the second mean anything: the same command, on the
    same files, finds a record where there is one.
    """
    script = (
        f"{_dump_cmd(fp.LAZYFS_ROOT_DIR, honest)} && echo HELD-HONEST; "
        f"{_dump_cmd(fp.LAZYFS_ROOT_DIR, vouched)} && echo HELD-VOUCHED"
    )
    found = fp.run(
        f"docker compose run --rm --no-deps --entrypoint sh {victim} -c {shlex.quote(script)}",
        timeout_s=60.0,
    )
    if "HELD-HONEST" not in found.stdout:
        raise fp.FaultPreconditionError(
            f"{victim}: no WAL on its disk past {_lsn(honest)}, which it flushed before "
            f"it started lying, so this cannot tell what was lost: {found.output}"
        )
    if "HELD-VOUCHED" in found.stdout:
        raise fp.FaultEffectNotObserved(
            f"{victim}: its disk holds WAL past {_lsn(vouched)}, flushed while it was "
            f"lying, so no flush was dropped: {found.output}"
        )
    _say(f"{victim} said its WAL was flushed past {_lsn(vouched)}, and its disk has none there")


def _stop_checkpoints(node: str) -> int:
    """Stop the checkpointer, and return its pid. A replay then starts before
    any WAL written from here on. The checkpoint leaves none under way, which
    could hold a page of the table in memory."""
    _sql(node, "CHECKPOINT")
    found = fp.select_pg_processes(fp.read_processes(node), ("checkpointer",))
    if len(found) != 1:
        raise fp.FaultPreconditionError(f"{node}: {len(found)} checkpointers to stop, not one")
    pid = found[0].pid
    _in(node, f"kill -STOP {pid}")
    fp.verify_processes_stopped(fp.read_processes(node), target=node, expected_pids=[pid])
    return pid


def _flip_wal_bit(leader: str) -> int:
    """Flip a bit in a WAL record every node has flushed, and name the record.

    Every standby has it, because they are sent WAL from this disk once it has
    left memory. Its page is full, because PostgreSQL writes the last one again
    as it fills.
    """
    since = _flushed(leader)

    def next_record() -> int | None:
        dumped = fp.exec_in(leader, _dump_cmd(fp.PG_DATA_DIR, since))
        found = WAL_RECORD.search(dumped.stdout)
        return None if found is None else (int(found[1], 16) << 32) | int(found[2], 16)

    record = await_effect(next_record, f"WAL record past {_lsn(since)} on {leader}")
    await_effect(
        lambda: True if _flushed_by_all(leader) > record + PAGE_BYTES else None,
        f"flush by every node of the page that holds {_lsn(record)}",
    )
    located = _sql(leader, f"SELECT * FROM pg_walfile_name_offset('{_lsn(record)}')")
    segment, start = located.split("|")
    # Its transaction id: a record's first eight bytes never cross a page.
    _flip_bit(leader, f"pg_wal/{segment}", int(start) + 4)
    return record


def _await_replay_ended_at(node: str, record: int) -> None:
    """Wait for `node` to read the damaged record back and stop there."""
    # PostgreSQL 19 pads the second half to eight digits.
    where = f"{record >> 32:X}/0*{record & 0xFFFFFFFF:X}"
    complaint = re.compile(rf"incorrect resource manager data checksum in record at {where}\b")

    def complained() -> bool | None:
        logs = fp.run(f"docker compose logs --no-color {node}", timeout_s=60.0)
        return True if complaint.search(logs.stdout) else None

    await_effect(complained, f"end to {node}'s replay at the damaged record {_lsn(record)}")
    _say(f"{node} stopped replaying its WAL at the damaged record {_lsn(record)}")


def _flip_table_bit(leader: str) -> str | None:
    """Flip a bit of a value the clients read, and return PostgreSQL's refusal
    to read it back. `None` if it served a value nobody wrote.

    All under a lock that holds every client off, so that the page is out of
    memory before the bit changes, and what is read next is what was damaged.
    """
    try:
        with _connect(leader) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pageinspect")
            conn.execute("CREATE EXTENSION IF NOT EXISTS pg_buffercache")
            # Whichever workload is running made its table last.
            (table,) = _one(
                conn,
                "SELECT relname FROM pg_class WHERE relname IN ('linreg', 'linappend') "
                "ORDER BY oid DESC LIMIT 1",
            )
            with conn.transaction(force_rollback=True):
                conn.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")
                key, value, path, at = _shortest_value(conn, table)
                await_effect(
                    lambda: True if _evict(conn, table) else None,
                    f"end to the last use of a page of {table}",
                )
                _flip_bit(leader, path, at)
                try:
                    (served,) = _one(conn, f"SELECT val FROM {table} WHERE key = {key}")
                except psycopg.errors.DataCorrupted as refused:
                    return str(refused).strip()
    except psycopg.Error as exc:
        raise fp.FaultInjectionError(f"{leader}: could not damage a table: {exc}") from exc
    if served == value:
        raise fp.FaultEffectNotObserved(f"{leader}: key {key} of {table} reads as it did before")
    _say(f"{leader} SERVED a value of key {key} in {table} that nobody wrote")
    return None


def _shortest_value(conn: psycopg.Connection[Any], table: str) -> tuple[int, object, str, int]:
    """A key, its value, and the file and offset of the byte in the middle.

    The middle is old enough that some client has already read it whole, and
    the shortest is the last that PostgreSQL would compress or store elsewhere.
    """
    key, value, path, block, start, end = _one(
        conn,
        f"SELECT row.key, row.val, pg_relation_filepath('{table}'), page.block, "
        # The key's four bytes come before the value, which ends the row.
        f"lp_off + t_hoff + 4, lp_off + lp_len "
        f"FROM (SELECT ctid, key, val FROM {table} WHERE val::text <> '' "
        f"      ORDER BY octet_length(val::text) LIMIT 1) AS row, "
        f"LATERAL (SELECT (row.ctid::text::point)[0]::int AS block, "
        f"                (row.ctid::text::point)[1]::int AS line) AS page, "
        f"LATERAL heap_page_items(get_raw_page('{table}', page.block)) AS item "
        f"WHERE item.lp = page.line",
    )
    return key, value, path, block * PAGE_BYTES + (start + end) // 2


def _evict(conn: psycopg.Connection[Any], table: str) -> bool:
    """Drop `table` from shared buffers. False while something still pins a page."""
    (skipped,) = _one(conn, f"SELECT buffers_skipped FROM pg_buffercache_evict_relation('{table}')")
    return bool(skipped == 0)


def _flip_bit(node: str, path: str, offset: int) -> None:
    """Flip the low bit of one byte of PGDATA, and read it back off the disk."""
    script = (
        "import os; "
        f"f = os.open('{fp.PG_DATA_DIR}/{path}', os.O_RDWR); "
        f"was = os.pread(f, 1, {offset})[0]; "
        f"os.pwrite(f, bytes([was ^ 1]), {offset}); "
        "os.fsync(f); "
        f"disk = os.open('{fp.LAZYFS_ROOT_DIR}/{path}', os.O_RDONLY); "
        f"print(was, os.pread(disk, 1, {offset})[0])"
    )
    was, now = (int(byte) for byte in _in(node, f'python3 -c "{script}"').split())
    if now != was ^ 1:
        raise fp.FaultEffectNotObserved(
            f"{node}: byte {offset} of {path} was {was} and is {now} on the disk"
        )
    _say(f"{node}: byte {offset} of {path} was {was}, and is {now} on the disk")


def _await_caught_up(node: str) -> None:
    """Wait until `node` has flushed all the leader had, so another may fail."""
    leader = settle.healthy_leader()
    if leader == node:
        return
    target = _flushed(leader)
    await_effect(
        lambda: True if _flushed_by(leader).get(node, 0) >= target else None,
        f"flush by {node} of what {leader} had up to {_lsn(target)}",
    )
    _say(f"{node} holds what {leader} had, up to {_lsn(target)}")


def _flushed_by(leader: str) -> dict[str, int]:
    """How far each standby streaming from `leader` says it has flushed."""
    rows = _sql(
        leader,
        "SELECT host(client_addr), flush_lsn - '0/0' FROM pg_stat_replication "
        "WHERE state = 'streaming' AND flush_lsn IS NOT NULL",
    )
    by_ip = dict(row.split("|") for row in rows.splitlines())
    return {node: int(by_ip[ip]) for node, ip in topology.NODE_IPS.items() if ip in by_ip}


def _flushed_by_all(leader: str) -> int:
    """The least any node says it has flushed; 0 while a standby is not streaming."""
    standbys = _flushed_by(leader)
    if len(standbys) < len(NODES) - 1:
        return 0
    return min(_flushed(leader), *standbys.values())


def _flushed(node: str) -> int:
    """How far `node`'s PostgreSQL says its own WAL is safe on its disk."""
    position = _sql(
        node,
        "SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_receive_lsn() "
        "ELSE pg_current_wal_flush_lsn() END) - '0/0'",
    )
    if not position:
        raise fp.FaultPreconditionError(f"{node}: is a standby that has received no WAL")
    return int(position)


def _await_flush_past(node: str, position: int) -> int:
    """The next flush `node` reports past `position`. The workload is what writes."""

    def further() -> int | None:
        flushed = _flushed(node)
        return flushed if flushed > position else None

    return await_effect(further, f"flush by {node} past {_lsn(position)}")


def _dump_cmd(pgdata: str, position: int) -> str:
    """Print the first WAL record in `pgdata` from `position` on, on the newest
    timeline there. Fails if there is none."""
    wal = f"{pgdata}/pg_wal"
    newest = f"ls {wal} | grep -xE '[0-9A-F]{{24}}' | cut -c1-8 | sort | tail -1"
    return f"pg_waldump -p {wal} -t 0x$({newest}) -n 1 -s {_lsn(position)}"


def _lsn(position: int) -> str:
    return f"{position >> 32:X}/{position & 0xFFFFFFFF:X}"


def _ignore_checksums(node: str, change: str, then: str) -> None:
    """Every connection made after this returns has the setting."""
    _sql(node, f"ALTER SYSTEM {change}")
    _sql(node, "SELECT pg_reload_conf()")
    await_effect(
        lambda: True if _sql(node, "SHOW ignore_checksum_failure") == then else None,
        f"ignore_checksum_failure = {then} on {node}",
    )


def _in(node: str, script: str) -> str:
    """Run a step of the fault in `node`; one that is refused is no fault."""
    done = fp.exec_in(node, script)
    if not done.ok:
        raise fp.FaultInjectionError(f"{node}: {script!r} failed ({done.rc}): {done.output}")
    return done.stdout


def _sql(node: str, query: str) -> str:
    """Ask `node`'s own PostgreSQL, rather than whichever node the gateway names."""
    asked = fp.exec_in(
        node,
        f'psql -h 127.0.0.1 -p {fp.PG_INTERNAL_PORT} -U postgres -v ON_ERROR_STOP=1 -tAc "{query}"',
        as_root=False,
    )
    if not asked.ok:
        raise fp.read_failure(node, f"{query!r}", asked)
    return asked.stdout.strip()


def _connect(node: str) -> psycopg.Connection[Any]:
    return psycopg.connect(
        host="127.0.0.1",
        port=topology.GATEWAY_PORT_BY_NODE[node],
        user="postgres",
        dbname="postgres",
        connect_timeout=5,
        autocommit=True,
    )


def _one(conn: psycopg.Connection[Any], query: str) -> tuple[Any, ...]:
    row = conn.execute(query).fetchone()
    if row is None:
        raise fp.FaultPreconditionError(f"no row for {query!r}")
    return tuple(row)
