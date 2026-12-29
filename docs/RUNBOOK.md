# Runbook

To use during incidents. Each section is a short checklist; expand only when
you need to.

## 1. No Leader / Writes Blocked

Symptoms: `pgbattery status` shows no leader or clients see `FENCED`.

1. Count running nodes. You need majority.
2. Check Raft port reachability (`nc -z <peer> 5433`).
3. View metrics: `pgbattery_raft_has_quorum` should be 1 on the leader.
4. Restore connectivity; the system elects a new leader automatically.

If the cluster is still leaderless after quorum is restored, restart one follower
at a time. Avoid restarting all nodes simultaneously.

If two of three nodes run and one of them leads, but writes stay blocked and the
leader logs `Not cleared to open`, the lost node may be the last to hold
acknowledged writes. In the answers of that line, `Gone(..)` is a node that no
longer has what it had confirmed: how far its WAL went, if a backup that ends
earlier was put in its directory's place, or `None` if it cannot say, as when its
data volume was replaced by an empty one, or when its log says `A disk lost WAL
that the pages of this standby need`.

1. Bring the lost node back, if its disk is intact. Once it answers, the cluster
   opens with every acknowledged write, and nothing below is needed.
2. Only if it is gone for good, remove it:
   `pgbattery cluster remove <lost-node> --leader <leader>`. After 10 s the leader
   refuses, and nothing has changed. It says where its own WAL ends, and what each
   other node had confirmed or that it cannot say.
3. Repeat that with `--accept-write-loss`. The leader opens with the WAL it has.
   Nothing is left to do on either machine. The answer says from which position on
   acknowledged writes are given up, and what each node had confirmed, or that
   nobody knows: keep it. If the answer is an error, ask again, and ask the new
   leader if there is one.

This gives up every acknowledged write past that position, whoever had confirmed
it: one that only the lost node holds, and one that another node confirmed and has
no more. Nobody can list them. A node that still answers the leader is not let go
of, and what the other nodes have is kept: if one has more than the leader, it
leads. With two of five nodes lost, name each of them, and then the first one
again.

If the lost node turns up after all, do not start it: it would follow the leader
and discard what that one lacks. Read what is missing from a PostgreSQL started
on a copy of its data directory.

A node that answers `NotYet(NoServer)` has a database that PostgreSQL does not
open, which may hold such writes too. Its own log says why. It keeps that database
until it has cloned a leader that opened, so this one waits for it. Repair it, or,
if that is hopeless, stop the node, move its data directory away, and start it: it
then answers `Gone(None)`.

A node that answers `NotYet(Replaying)` has yet to replay its WAL, and answers
once it has. Wait for it.

If a node goes on answering `NotYet(..)` and cannot be helped, as when its log
says `Cannot read whether the WAL here goes as far as the pages of this standby`,
give up what it holds: stop it, move its PostgreSQL data directory aside, and
start it again. Leave its Raft directory where it is. It answers `Gone(None)`
then, and the steps above apply. Keep the directory: it may hold acknowledged
writes that nobody else has.

If a node logs `No leader takes node <id> in`, it lost its Raft log and waits for
a leader. With three voters the two others elect one, and it needs nothing. Of two
voters the other cannot lead without it, and nobody writes until you act:

1. Make sure that these are the two voters: since the other one last heard from
   this node, was it removed, or was anybody added or promoted? No list shows
   that. While the other voter was cut off, this node may have led on with a third
   one, or have removed the other. If so, do not go on here: who voted last has
   the last acknowledged writes. Start those nodes first.
2. Make sure that the other voter has its data directory.
3. Stop this node, and start it once with
   `pgbattery join --peer <the other voter> --node-id <id> --one-of-two`. Do not
   leave that flag in the service's configuration.
4. If that is refused because a node lists other voters, that node may be the one
   that this one went on with: start this node as usual. Only if it was removed
   and still runs with an old list, stop it and repeat step 3.
5. If that is refused because the other voter lists a learner which does not
   answer, bring the learner back and repeat step 3. Only if it is gone for good,
   add `--accept-write-loss`: what only it holds is lost.

## 2. `status` Says DEGRADED

Writes work, and something is wrong. Each `FAULT` line names the node and the
part, whichever node you run the command on. `doctor` fails on the same faults.

| Fault                                         | Look at                                                                                                                               |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| PostgreSQL on node N is down                  | pgbattery's log on N says why it does not start. A full disk has a line of its own.                                                   |
| The disk on node N is full or almost full     | Free room on it. PostgreSQL starts again by itself. On a leader, look for a slot that keeps WAL (`pgbattery_replication_slot_stuck`). |
| pgbattery on node N does not answer           | The process is frozen: restart it.                                                                                                    |
| pgbattery on node N is not running            | Its machine, its service, or every link to it is down.                                                                                |
| pgbattery on node N is starting               | Its log says what it waits for: a recovery, a clone, or a disk. It passes by itself.                                                  |
| Nodes N and M do not reach each other         | The network between those two, and the Raft port (`nc -z <peer> 5433`).                                                               |
| The standby on node N does not stream or lags | See [Replica Lag](#6-replica-lag).                                                                                                    |

"One more failure can stop them" means that the sound nodes are only just a
majority. Repair the fault before you restart or upgrade any other node.

## 3. Add or Replace a Node

```bash
pgbattery join --peer <leader-mgmt> --write-config nodeX.toml --node-id X
pgbattery --config nodeX.toml run
```

A restarted node with intact data will rejoin automatically. If its raft state
is corrupt, wipe the `raft/` directory but keep PostgreSQL data.

## 4. Manual Failover

To move the leader while it is healthy, as before maintenance on its machine:

```bash
pgbattery status --discover <mgmt>    # HEALTHY, and the target is SYNC
pgbattery cluster transfer <node-id> --leader <mgmt-of-current-leader>
```

The command returns once the target leads. Writes stop for a few seconds. Idle
sessions move to the new leader, and one with a transaction open ends with
SQLSTATE 08006. If the target does not take over, the old leader goes on and the
command says why.

`cluster promote` does something else: it makes a learner a voter.

## 5. Backup & Restore

Create backup:

```bash
pgbattery backup create --node <leader>
```

A logical backup of a standby fails if a table it reads is altered or truncated
meanwhile, as does any query on a standby that is in the way of its replay.

Restore (stops the target node):

```bash
pgbattery backup restore --filename <name> --node <target>
```

The target's PostgreSQL has to run: the node records how far its WAL went before
the backup replaces it, and counts for no commit until it has caught up to there.

After restore, restart the node and allow it to catch up.

A backup has the password of its day. If that has changed since, pgbattery is
refused (`password authentication failed`) until the password file has the old
one again; then change it as before ([DEPLOYMENT.md](DEPLOYMENT.md#passwords)).

## 6. Replica Lag

Check metrics:

```bash
curl -s http://<leader>:9090/metrics | grep pgbattery_replica_lag_bytes
```

If lag keeps growing:

1. Ensure network bandwidth between leader/follower is healthy.
2. Check disk I/O on the follower.
3. If lag stays high, demote to learner and investigate before promoting again.

If a follower is up but follows nobody, and `pgbattery_pg_rewind_refused_data_loss_risk` keeps rising on it, it holds more than 16 MB of WAL the leader lacks from a time when commits were acknowledged without a standby. Some of them may exist nowhere else, so pgbattery does not discard them:

1. Read what the leader is missing from the follower's own PostgreSQL port. It is up, and read-only.
2. Copy what you need to the leader.
3. Stop the node, empty its data directory and start it again: it clones the leader.

If a follower is up but follows nobody, and its log says `NO ROOM to replace`
(`pgbattery_clone_refused_no_room`), it has to clone the leader and lacks the space
for that beside its own directory, or beside a tablespace: the log names the disk.
It keeps what it has, because it may be the last copy of an acknowledged write, and
commits that need this standby wait. Make room, and it goes on by itself. Empty its
data directory only while another standby is in sync with the leader
(`pg_stat_replication` there): with this node's copy gone, that one is the only
other.

## 7. Management API Hints

- `GET /api/v1/cluster/leader` – who’s leader right now?
- `GET /api/v1/cluster/members` – list of voters/learners.
- `POST /api/v1/cluster/remove/{id}` – drop node from membership.
- `POST /api/v1/cluster/report-lsn` – sent automatically by followers; if missing, check follower logs.

Mutating management endpoints require a token when `management_api_token` is
configured (recommended for any non-loopback binding).

For CLI mutating commands, export:

```bash
export PGBATTERY_MANAGEMENT_API_TOKEN=<your-token>
```

Token header accepted by API: `x-pgbattery-token` (or `Authorization: Bearer ...`).

## 8. Log Files Worth Checking

| Component   | Location / Command                                    |
| ----------- | ----------------------------------------------------- |
| pgbattery   | `journalctl -u pgbattery -f` or container logs        |
| PostgreSQL  | `pg_log/postgresql.log` inside `pg_data_dir`          |
| Metrics/API | same process; search for `Management API` or `backup` |

Always capture logs before restarting nodes in an incident; once the process
exits, the context is gone.

## 9. Debug Endpoints

For chaos testing and deep troubleshooting, two debug endpoints are available:

### `/debug/events` – State Transition History

Returns the last N state transitions (leader changes, fencing, membership changes):

```bash
# Get recent events
curl -s http://<node>:9091/debug/events | jq .

# Poll for new events (use since parameter)
curl -s "http://<node>:9091/debug/events?since=42&limit=50" | jq .
```

Response:

```json
{
  "current_seq": 57,
  "events": [
    {
      "seq": 56,
      "timestamp_ms": 1705250400000,
      "event_type": "leader_change",
      "node_id": 1,
      "data": { "old_leader": null, "new_leader": 1 }
    }
  ]
}
```

Event types: `leader_change`, `fence`, `membership`, `sync_state`, `connection_migrated`.

### `/debug/state` – Current Cluster Snapshot

Quick view of this node's perspective on cluster state:

```bash
curl -s http://<node>:9091/debug/state | jq .
```

Response:

```json
{
  "node_id": 1,
  "leader_id": 1,
  "is_leader": true,
  "voters": [1, 2, 3],
  "learners": [],
  "node_count": 3
}
```

## 10. Verbose Logging

By default, INFO-level logs show meaningful events (leader changes, failovers,
client migrations). For deeper debugging, enable DEBUG logs for specific modules:

```bash
# All debug logs (very verbose)
RUST_LOG=debug pgbattery run --config node.toml

# Raft internals only
RUST_LOG=pgbattery::governor::raft=debug pgbattery run --config node.toml

# Multiple modules
RUST_LOG=pgbattery::governor=debug,pgbattery::gateway=debug pgbattery run --config node.toml
```

Common modules for debugging:

- `pgbattery::governor::raft` – Raft log append/apply operations
- `pgbattery::governor` – Leader election, state machine updates
- `pgbattery::gateway` – Client connection routing
- `pgbattery::supervisor` – PostgreSQL process management

## 11. A Damaged Page

Symptoms: a node logs `A page of this node fails its checksum`,
`pgbattery_damaged_pages_found` is not 0, clients get `invalid page in block ..`,
or a node that has to be copied logs that `pg_basebackup` failed, again and again.

Usually nothing is to be done. A standby is rebuilt from the leader. A leader
hands over to a standby without a damaged page, and is rebuilt then.

It stays only if every running node that has all acknowledged writes has a
damaged page. Then:

1. Bring back any other node whose disk is intact. It may have good copies.
2. Find what is damaged on each: the log names the file, and
   `SELECT oid::regclass FROM pg_class WHERE pg_relation_filepath(oid) = '<file>';`
   the table or index. An index is mended by `REINDEX INDEX <name>;` on the
   leader. If a table is damaged on the leader and not on a standby, hand
   leadership to that one (§4), whatever else is damaged there.
3. What nobody has a good copy of is lost, but for a backup.
4. Once the leader has no damaged page, tell it so, in this order. The others are
   rebuilt from it then.
   - Clear PostgreSQL's count: `SELECT pg_stat_reset();` in the database the page
     was in. If the file was under `global/`, only a crash clears it: end the
     postmaster with SIGKILL, and pgbattery starts it again.
   - Remove `pgbattery.damaged` from its data directory.
   - `SELECT datname, checksum_failures FROM pg_stat_database;` has to show no
     failures. The row without a name is for `global/`.
