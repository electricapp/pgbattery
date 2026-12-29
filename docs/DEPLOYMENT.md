# Deployment Quickstart

## Prerequisites

- Three or more nodes (odd count keeps elections simple).
- pgbattery, either way:
  - The image `ghcr.io/electricapp/pgbattery:<version>-pg18`, PostgreSQL's own
    with pgbattery in it, also as `-pg17` and `-pg19`
    ([In a container](#in-a-container)).
  - The `pgbattery` binary from the
    [releases](https://github.com/electricapp/pgbattery/releases), and the
    programs of PostgreSQL 13 or newer.
    [UPGRADING.md](UPGRADING.md#postgresql-majors) says which majors are tested.
- On PostgreSQL 19, some sessions reconnect after a failover that would stay
  open on 18. The gateway's SQL parser (`pg_query` in `Cargo.toml`) knows the
  grammar of 18. A statement that may leave something behind in the session,
  and that the parser cannot read, marks the session: a failover then ends it
  with SQLSTATE 08006 instead of moving it. `CREATE TEMP TABLE … AS` over a
  query with `IGNORE NULLS` is one. `REPACK` is not: it leaves nothing behind.
  The startup log and `pgbattery doctor` report a server newer than the parser.
- Room on every node's data disk for the database twice, and on the disk of each
  tablespace for that one twice. A node whose WAL runs past the new leader's
  history after a failover rewinds a copy of its data, and one that lacks WAL the
  leader no longer has is cloned. What it holds may be the last copy of an
  acknowledged write, so the new one is written beside it and takes its place
  once it is whole. Without the room the node stays out, and says so
  ([RUNBOOK.md](RUNBOOK.md) §5).
- Best on a file system that shares blocks between copies of a file (XFS with
  `reflink=1`, Btrfs): elsewhere a rewind first copies the whole database on the
  node's own disk. A database with a tablespace is always cloned.
- Ports open between nodes: `5432` (clients), `5433` (Raft), `5434`
  (internal PG), `9090` (metrics), `9091` (management).
- Set a shared management API token on every node:
  `PGBATTERY_MANAGEMENT_API_TOKEN=<long-random-secret>`

## Passwords

With `pg_auth_mode = "scram"`, the default, everybody logs in with a password,
from the node itself too. pgbattery logs in as `pg_user`, and has the password
from PostgreSQL's own
[password file](https://www.postgresql.org/docs/current/libpq-pgpass.html): the
one that `PGPASSFILE` names, else `~/.pgpass` of the user it runs as. Before the
first start, on every node:

```bash
install -m 600 /dev/null ~/.pgpass
echo '*:*:*:postgres:<long-random-secret>' > ~/.pgpass
```

- The password is the same on every node. Keep the `*` for the host:
  `pg_upgrade` connects through a socket.
- A node does not start without a password, or with a file that others may read.
- A new cluster's database is created with that password.
- Applications log in as with any PostgreSQL. Create a role for each
  (`CREATE ROLE app LOGIN PASSWORD '…'`): the gateway passes logins through.
- **A failover ends idle connections**, with SQLSTATE 08006, and the application
  connects again. The gateway has nobody's password, so it cannot log in to the
  new leader for them. Under `trust` they move without noticing.
- Rules of your own go above pgbattery's block in `pg_hba.conf`, on every node.
  The first rule that fits is the one that holds.

With `pg_auth_mode = "trust"` whoever reaches the PostgreSQL port or the gateway
is a superuser. That is for a network nobody else is on.

**To change the password**, no restart is needed. Run
`ALTER ROLE postgres PASSWORD '…'` through the gateway, and right after that
write the new one to the file on every node. In between, connections that are
open go on, and new logins of pgbattery are refused. A backup from before the
change has the old password in it ([RUNBOOK.md](RUNBOOK.md) §5).

**To change from `trust`**:

1. Write the password file on every node. If it is not `~/.pgpass`, restart the
   nodes one at a time with `PGPASSFILE` set. Nothing asks for the password yet.
2. Run `ALTER ROLE postgres PASSWORD '…'` through the gateway, and give every
   other role that logs in one of its own.
3. Set `pg_auth_mode = "scram"` on every node, and restart them one at a time,
   the leader last.

## Start the Cluster

On every node:

```bash
pgbattery init --output pgbattery.toml --node-id <1, 2 or 3>
# Edit pgbattery.toml: the addresses others reach this node at, and all the
# other nodes under [[peers]].
pgbattery --config pgbattery.toml run
```

It is the same command on each of them, in any order, for the first start and
for every one after it. A node with nothing on its disks asks its peers. Once
every one of them has said that it is new too, the node with the lowest id
creates the cluster, and the others join it as voters. If the peers are in a
cluster already, the node joins that one.

A new cluster begins only when all of its nodes are up: one that is silent may be
what is left of a cluster whose other nodes lost their disks. A node that waits
logs who it has not heard from.

`pgbattery run --bootstrap` founds a cluster of one node without asking anybody.
Use it once, for a cluster that is to have no other node yet, and never in a
service's configuration.

### In a container

The image reads `/etc/pgbattery/pgbattery.toml` and keeps everything in
`/var/lib/postgresql`. Both the configuration and the password file have to be
readable for its user, `postgres` (uid 999), and the password file for nobody
else:

```bash
docker run --detach --name pgbattery --network host --restart unless-stopped \
  --volume /etc/pgbattery:/etc/pgbattery \
  --volume pgbattery:/var/lib/postgresql \
  --env PGPASSFILE=/etc/pgbattery/pgpass \
  ghcr.io/electricapp/pgbattery:<version>-pg18
```

It is the same command on every node, as above.

## Add More Nodes

```bash
# Generate config without touching the cluster
pgbattery join --peer <leader-mgmt> --write-config node4.toml --node-id 4
# Review node4.toml, set listen/raft/metrics addresses for the new host
pgbattery --config node4.toml run
```

With `run` the node joins as a voter once all the peers in its configuration
answer. `pgbattery join --peer <leader-mgmt>` needs only that one, and leaves the
node a learner; with `--voter` the leader promotes it once LSN lag drops below the
threshold. Either way it copies the leader's database first.

## Operational Commands

| Task            | Command / Endpoint                                     |
| --------------- | ------------------------------------------------------ |
| View status     | `pgbattery status --discover <mgmt>`                   |
| Find leader     | `pgbattery cluster leader --json`                      |
| Promote learner | `pgbattery cluster promote <node-id> --leader <id>`    |
| Move the leader | `pgbattery cluster transfer <node-id> --leader <mgmt>` |
| Remove node     | `pgbattery cluster remove <node-id> --leader <id>`     |
| Snapshot backup | `pgbattery backup create --node <id>`                  |
| Restore backup  | `pgbattery backup restore <file> --node <id>`          |

All commands accept `--config <path>` if the default `pgbattery.toml` is not
present.

For mutating commands (`cluster promote/remove`, `backup restore`, etc.), set:

```bash
export PGBATTERY_MANAGEMENT_API_TOKEN=<long-random-secret>
```

## Restart Policy

A node ends its own process when that is the safe thing to do: its PostgreSQL
died, its disk hangs, or it was stopped (`SIGSTOP`) for five seconds. Have your
service manager start it again: `Restart=always` under systemd, or
`restart: unless-stopped` in Compose. In a container, run it under an init
(`docker run --init`, `init: true`), since process 1 cannot be killed from
inside.

## Connecting Applications

Each node's gateway leads to the current leader, so an application may connect
to any of them. Name all of them, the nearest first, and give each a time limit:

```
host=node1,node2,node3 port=5432 dbname=app connect_timeout=2 tcp_user_timeout=5000
```

| Setting                 | What it is for                                                                                                                                    |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `host=a,b,c`            | A node that is down is skipped.                                                                                                                   |
| `connect_timeout=2`     | libpq applies it to each host in turn, so one that takes the connection and says nothing is skipped too.                                          |
| `tcp_user_timeout=5000` | Ends an open connection to a machine that no longer answers at all. Without it that can take many minutes.                                        |
| A time limit per query  | The only thing that helps while a machine or container is frozen and its kernel still answers. Set it in the driver, longer than any query takes. |

A driver may apply its connection timeout to all hosts together, as asyncpg does.
Then a first host that says nothing uses it up: after a timeout, connect to the
next host by itself.

## TLS (Optional)

Set the following keys in the config:

```toml
[tls]
enabled = true
cert_file = "/etc/pgbattery/server.crt"
key_file  = "/etc/pgbattery/server.key"
ca_file   = "/etc/pgbattery/ca.crt"
```

Use certificates that include every advertised hostname/IP and ensure the key
file is readable only by the pgbattery user.

## Verification Checklist

1. `pgbattery status` says `HEALTHY` and shows one leader and the expected
   followers. It says so only while nothing is wrong on any node.
2. `psql -h <gateway> -p 5432` can read/write.
3. `curl http://<mgmt>:9091/api/v1/cluster/members` lists each node.
4. Prometheus sees `pgbattery_raft_is_leader` / `pgbattery_connections_active`
   metrics.

Once those checks pass, start your workloads.

# Monitoring Essentials

Every node exposes Prometheus metrics at `http://<node>:9090/metrics`. Scrape
them and build alerts around the handful of signals that actually matter.

## Core Metrics

| Metric                                                                       | Meaning                                                     | Action                                                                                                                       |
| ---------------------------------------------------------------------------- | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `pgbattery_raft_is_leader`                                                   | 1 if this node is leader                                    | Sum across cluster; if nobody reports 1, the cluster is leaderless.                                                          |
| `pgbattery_raft_has_quorum`                                                  | 1 when the leader has quorum                                | Alert if the leader has quorum=0 for >30s.                                                                                   |
| `pgbattery_lease_valid`                                                      | 1 when writes are allowed                                   | If the leader’s lease expires, clients are already fenced. Investigate network partitions.                                   |
| `pgbattery_replica_lag_bytes{node}`                                          | Lag per replica                                             | Alert when lag exceeds your RPO threshold (e.g., 16MB).                                                                      |
| `pgbattery_pg_answers`                                                       | 1 when the node's PostgreSQL takes a connection and answers | Alert on 0 for >30s: the node can neither confirm writes nor take over.                                                      |
| `pgbattery_disk_available_bytes{holds}` / `pgbattery_disk_size_bytes{holds}` | Room on the disks with the data, the WAL and the Raft store | Alert below 10%. `status` and `doctor` report a fault below 5%.                                                              |
| `pgbattery_disk_takes_writes`                                                | 1 when the node's disks take a write within a second        | Alert on 0: a disk hangs.                                                                                                    |
| `pgbattery_peer_answers{node}`                                               | 1 when another member answers this node                     | 0 from one node only is a cut link; 0 from all is a node that is down or frozen.                                             |
| `pgbattery_connections_active`                                               | Active client connections                                   | Track trends; sudden drops often coincide with failovers.                                                                    |
| `pgbattery_connections_migrated` / `..._severed`                             | Counters for migration vs. forced disconnects               | Spikes of “severed” connections indicate transactions were cut mid-flight.                                                   |
| `pgbattery_gateway_unmodeled_statements_total{node_type}`                    | Statements the session classifier has no arm for            | These are treated as migratable without being examined. A node type appearing here in volume is a candidate for its own arm. |

## Minimal Prometheus Scrape

```yaml
scrape_configs:
  - job_name: pgbattery
    static_configs:
      - targets: ["node1:9090", "node2:9090", "node3:9090"]
```

## Suggested Alerts

```yaml
- alert: PgBatteryNoLeader
  expr: sum(pgbattery_raft_is_leader) == 0
  for: 30s
  labels: { severity: critical }
  annotations:
    description: "No node is leader; writes are blocked."

- alert: PgBatteryLeaderNoQuorum
  expr: pgbattery_raft_is_leader == 1 and pgbattery_raft_has_quorum == 0
  for: 30s
  labels: { severity: critical }
  annotations:
    description: "Leader lost quorum. Expect fencing/failover."

- alert: PgBatteryPostgresDown
  expr: pgbattery_pg_answers == 0
  for: 30s
  labels: { severity: critical }
  annotations:
    description: "PostgreSQL on this node does not answer. One more failure can stop writes."

- alert: PgBatteryDiskFilling
  expr: pgbattery_disk_available_bytes / pgbattery_disk_size_bytes < 0.1
  for: 5m
  labels: { severity: warning }
  annotations:
    description: "Less than 10% left on the disk with the node's {{ $labels.holds }}."

- alert: PgBatteryReplicaLag
  expr: max(pgbattery_replica_lag_bytes) > 16*1024*1024
  for: 2m
  labels: { severity: warning }
  annotations:
    description: "Replica lag exceeds 16MB."
```
