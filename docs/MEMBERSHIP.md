# Membership Cheatsheet

Three relevant operations: **start**, **join/promote**, and **remove**.

## Terms

- **Voter** – full data node that participates in Raft elections.
- **Learner** – data node receiving WAL but not yet a voter (safe staging area).
- **Witness** – vote-only node (no PostgreSQL). Optional; most clusters run data nodes only.

## Start

```bash
pgbattery --config pgbattery.toml run
```

The same on every node. Nodes with nothing on their disks found a cluster
together once all the peers in their configuration have said that they are new
too: the one with the lowest id initializes PostgreSQL and a Raft cluster of
itself, and takes the others in. A node that finds its peers in a cluster joins
that. `run --bootstrap` founds one of a single node, and asks nobody.

## Join and Promote

```bash
# Prepare config from existing cluster
pgbattery join --peer <leader-mgmt> --write-config node2.toml --node-id 2
# Edit node2.toml as needed, then start the process
pgbattery --config node2.toml run

# Optional: force promotion once caught up
pgbattery cluster promote 2 --leader <leader-id-or-address>
```

Under the hood:

1. The new node registers as a learner via `/api/v1/cluster/join`.
2. It starts, clones the leader with `pg_basebackup`, and streams WAL until
   within the catch-up threshold. A clone that fails or is cut short, by a power
   cut included, starts over on its own.
3. With `--voter`, the join commits a voter intent for the node, and the
   leader promotes it once its WAL is within the catch-up threshold — whichever
   node leads by then, and across restarts of either side. Without it, the
   operator runs `cluster promote`.

## Removing a Node

```bash
pgbattery cluster remove <node-id> --leader <leader>
# or, to self-remove the current node:
pgbattery cluster remove --self --leader <leader>
```

Removal steps:

- Out of four or six voters, the leader first waits until enough of those that
  stay hold everything it acknowledged (below).
- Leader updates Raft membership.
- Management API drops the node’s replication slot (to avoid WAL bloat).
- Operator stops the process at their convenience.

**The voters left need a majority that answers.** With one of three down, taking
out the other standby would stop the cluster until the first is back. The leader
refuses that with a 409 which names who does not answer. The node that is down
can always be removed.

**A removal can be refused.** An acknowledged write is on a majority of the
voters: on two servers of two or three, on three of four or five. Out of an even
number one copy may leave, so a leader that has opened can always take a dead
node out of two or four voters, whatever state the others are in. Out of three it
may not, unless the other standby holds everything, and out of five unless two of
the others do: if they do not within 10 s, the answer is a 409 that names each
node that is behind and by how many bytes, and nothing has changed. Bring one of
the named nodes back, or wait for it to catch up, and remove again. Promoting a
second or a fourth voter waits in the same way until one more server holds
everything.

**A leader that has not opened refuses every change of voters.** It stays closed
while a voter may hold acknowledged writes that it lacks, and the node to go may
be that one. If that node is gone for good, `cluster remove <node-id>
--accept-write-loss` lets go of what only it holds (`docs/RUNBOOK.md` §1): the
leader opens, and then takes the node out by the rules above. A leader that has
opened ignores the flag.

**Async fallback lets the change through, and can lose acknowledged writes.**
Where `async_fallback_after_ms` is set, and no standby has streamed for that long,
the leader falls back to async, which promises no standby anything, and the
removal goes ahead.
Writes that only the leader and the removed node hold are then on one voter: if
the leader fails before another voter has them, they are gone. Remove a voter in
that state only if none of the others can come back.

**With two voters, writes stop when either is down.** Each needs the other to
elect a leader and to confirm a write, so nothing is lost with one of them, and
nothing is written without it. The answer to the removal of the third says so.

## Bringing a Removed Node Back

A removed node rejoins with `join`, on the data directory it has:

```bash
pgbattery join --peer <any-member> --voter
```

Do that while the cluster has a leader. Without one the node runs on as it is,
stays outside, and logs that it has to be started again.

Once the leader has taken it in, it follows like any member that comes back: from
where its WAL ends, or as a clone if that is past the leader's history or the
leader no longer has the WAL it needs (`docs/STATE_MACHINE.md` §3). A join that
is refused leaves the directory as it was.

The leader's database has to be the same one. `join` compares the node's
`PostgreSQL` system identifier against the leader's `/api/v1/cluster/identity`,
and without a proven match it does not ask to join:

```
Error: Data directory /var/lib/postgresql/data is not empty: it holds a database of lineage Some(7577…), and nothing proves that the leader's (Some(7586…)) replaces it. Remove it first or use an empty directory.
```

Both differing identifiers and an unreadable one on either side count as
unproven, so a peer that re-bootstrapped under the same node id cannot talk this
node into destroying real data. Clearing it is then the operator's call:

```bash
# with the node stopped
rm -rf /var/lib/postgresql/data/* /var/lib/postgresql/raft/*
```

The same path covers a node whose Raft store is lost while the cluster still
lists it: a torn `raft.db`, or a wiped state volume. It asks for a leader until
one takes it in, and needs no operator. If it was a voter, the leader makes it a
learner until it holds the log again, then promotes it, so for that time the
cluster has one voter less. One of two voters returns as the voter it was: without
it the other can commit nothing.

If that one of two was the leader, nobody can lead before it is back, and an
operator has to vouch for it with `join --one-of-two`. What to make sure of first
is in `docs/RUNBOOK.md` §1.

## API Reference

| Endpoint                                 | Purpose                                    |
| ---------------------------------------- | ------------------------------------------ |
| `GET /api/v1/cluster/leader`             | Discover current leader & advertised addrs |
| `GET /api/v1/cluster/members`            | List voters/learners (source for CLI)      |
| `POST /api/v1/cluster/join`              | Register learner (body = `JoinRequest`)    |
| `POST /api/v1/cluster/promote/{node_id}` | Promote learner → voter                    |
| `POST /api/v1/cluster/remove/{node_id}`  | Remove node from membership                |
| `POST /api/v1/cluster/report-lsn`        | Followers report LSN for leader elections  |

`JoinRequest` carries all advertised addresses (`raft`, `pg`, `mgmt`,
`metrics`) so that every node has an accurate view without port guessing.

## Gotchas

- Always ensure the `node_id` in the config matches the one used in CLI/API.
- Witness nodes are optional; do not mix them unless you truly need a quorum
  vote without extra storage.
- If you see `Node ID <n> not found`, run `pgbattery cluster members --node <mgmt>`
  to list the IDs you can target.
- Removing the last voter is disallowed by design.

Keep your config files in version control so you can rebuild nodes quickly, and
prefer `pgbattery join --write-config` when adding hardware—it captures the
current peer list automatically.
