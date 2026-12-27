<div align="center">

![TLA+ Verified](https://img.shields.io/badge/Verified-TLA%2B-blue)
![License](https://img.shields.io/badge/License-AGPLv3-green)
![Status](https://img.shields.io/badge/Status-Alpha-orange)
![Rust](https://img.shields.io/badge/Rust-1.99%2B-orange)
![Platform](https://img.shields.io/badge/Platform-Linux%20%7C%20macOS-lightgrey)

</div>

```
██████╗  ██████╗     ██████╗  █████╗ ████████╗████████╗███████╗██████╗ ██╗   ██╗
██╔══██╗██╔════╝     ██╔══██╗██╔══██╗╚══██╔══╝╚══██╔══╝██╔════╝██╔══██╗╚██╗ ██╔╝
██████╔╝██║  ███╗    ██████╔╝███████║   ██║      ██║   █████╗  ██████╔╝ ╚████╔╝
██╔═══╝ ██║   ██║    ██╔══██╗██╔══██║   ██║      ██║   ██╔══╝  ██╔══██╗  ╚██╔╝
██║     ╚██████╔╝    ██████╔╝██║  ██║   ██║      ██║   ███████╗██║  ██║   ██║
╚═╝      ╚═════╝     ╚═════╝ ╚═╝  ╚═╝   ╚═╝      ╚═╝   ╚══════╝╚═╝  ╚═╝   ╚═╝
```

**Patroni + etcd + HAProxy = 847 config lines. pgbattery = 1 binary (~14 MB).**

MongoDB-style failover for PostgreSQL. Idle connections stay open across a failover and resume on the new leader, with no client reconnect. A request caught mid-failover, COMMIT included, gets SQLSTATE 08006 with its outcome unknown, exactly as PostgreSQL reports a lost connection.

![pgbattery failover demo: SIGKILL the leader, the session keeps writing on the new leader without reconnecting](docs/assets/failover-demo.gif)

[Kyle Kingsbury](https://www.youtube.com/watch?v=FdfZxN-IkpA), Jepsen author and distributed-systems correctness researcher:

> **Q:** What's your favorite relational database?
>
> **A:** Postgres. Fantastic. Love it. Wish it had a good replication story.

From [HN discussion](https://news.ycombinator.com/item?id=46336947) and [PostgreSQL mailing list](https://www.postgresql.org/message-id/0e01fb4d-f8ea-4ca9-8c9b-79264ce11993%40postgrespro.ru):

> "I still don't get how folks can hype Postgres with every second post on HN, yet there is no simple batteries-included way to run a HA Postgres cluster with automatic failover like you can do with MongoDB."
>
> — heipei

> "In the SQL world, people are used to accepting the absence of real HA (resilience to failure, where transactions continue without interruption) and instead rely on fast DR (stop the service, recover, check for data loss, start the service). Yet they still call it HA because there's nothing else."
>
> — Franck Pachot (Developer Advocate, Crunchy Data)

> "There is no way to guarantee correctness with just two replicas. And many stories of lost transactions with Patroni/Stolon already confirms this thesis... I really dream PostgreSQL will be as reliable as MongoDB without need of external services."
>
> — [Yura Sokolov](https://www.postgresql.org/message-id/0e01fb4d-f8ea-4ca9-8c9b-79264ce11993%40postgrespro.ru), Postgres Professional (pgsql-hackers mailing list)

From [Bruce Momjian](https://momjian.us/main/blogs/pgblog/2017.html) (PostgreSQL Core Team founding member):

> "On the server side, high availability means having the ability to quickly failover to standby hardware, hopefully with no data loss. Failover behavior on the client side is more nuanced... For clients using a connection pooler, things are even more complicated."

From [Crunchy Data](https://www.crunchydata.com/blog/patroni-etcd-in-high-availability-environments) (major PostgreSQL contributor):

> "When communication between [Patroni and etcd] breaks down, it creates instability in the environment resulting in failover, cluster restart, and even the loss of a primary database."

From [PgCon 2012 Cluster Summit](https://wiki.postgresql.org/wiki/PgCon2012CanadaClusterSummit) (official PostgreSQL conference):

> "Currently we have to detect faults -- system down -- by polling. This takes much longer than the actual failover takes."

Batteries-included HA for PostgreSQL. Single binary. No external coordination service.

## Quick Start

Boot the 3-node demo cluster, write to it, kill the leader, and watch the session stay alive — under five minutes:

```bash
git clone https://github.com/electricapp/pgbattery
cd pgbattery
cp .env.example .env                                  # supplies PGBATTERY_MANAGEMENT_API_TOKEN
docker compose up -d                                  # bring up 3-node cluster
psql postgres://postgres@localhost:5432/postgres      # gateway always routes to the leader

# In another shell, drop the current leader — the psql session keeps working:
docker kill -s SIGKILL pgbattery-node1-1
```

Then inspect the cluster:

```bash
cargo run --release -- status --discover localhost:9081   # live dashboard
cargo run --release -- doctor --discover localhost:9081   # pre-deploy health gate
```

- Gateway listens on `5432` and always routes to the current leader.
- Internal PG port per container is `5434` (reach via `docker compose exec`).
- Management API on host `9081/9082/9083` (container `9091`); Prometheus metrics on host `9091/9092/9093` (container `9090`).
- Use TCP (`-h localhost`); Unix sockets aren’t exposed in the demo.
- Set `PGBATTERY_MANAGEMENT_API_TOKEN` (any random string) **before** `docker compose up` — the Compose file fails fast if it is unset. `cp .env.example .env` is the easy path.
- Release binary (~14 MB) lives at `target/release/pgbattery`; copy to each node.

## What pgbattery Does

pgbattery is a single binary for PostgreSQL HA: leader election, fencing, backups, metrics, and TLS, without etcd or a separate load balancer.

Idle connections migrate transparently to the new leader with no client reconnect: in the local 3-node benchmark, an idle connection kept through a leader SIGKILL was served again 7.5 s after the kill. A request caught mid-failover, COMMIT included, gets SQLSTATE 08006 with its outcome unknown, and the client resolves it as it would any in-doubt transaction. It also includes a CLI, REST API, Prometheus metrics, `pg_basebackup`/`pg_dump` automation, and a built-in upgrade workflow. Safety work includes a TLA+ election spec, chaos tooling, LSN-aware promotions, and lease-based fencing for stale primaries.

## Architecture

```
Gateway (5432) → Governor (Raft) → Supervisor → PostgreSQL
```

- Gateway: parses PostgreSQL protocol, enforces lease, migrates idle connections.
- Governor: OpenRaft-based consensus; a leader opens only with all the WAL a majority holds.
- Supervisor: manages PostgreSQL (initdb, promote/demote, backup/restore).

In-flight requests: a backend lost mid-request, COMMIT included, is answered with SQLSTATE 08006. The gateway does not guess the outcome, because a transaction ID names one transaction only within a single primary's lifetime.

See [ARCHITECTURE.md](docs/ARCHITECTURE.md) for the deep dive.

## Comparison

| Feature                       | pgbattery               | Patroni             | CloudNativePG      | AWS RDS Multi-AZ     |
| ----------------------------- | ----------------------- | ------------------- | ------------------ | -------------------- |
| **Client errors on failover** | In-flight only (08006)  | Reconnect required  | Reconnect required | Reconnect required   |
| **Failover time**             | ~7.5 s (leader SIGKILL) | 15-30s              | 20-40s             | 60-120s (DNS)        |
| **Connection migration**      | Yes                     | No                  | No                 | No                   |
| **Dependencies**              | None                    | etcd/Consul/ZK      | Kubernetes         | AWS infrastructure   |
| **Deployment**                | Single binary           | Multiple components | K8s operator       | Managed service      |
| **LSN-aware promotion**       | Yes                     | Partial             | No                 | N/A (managed)        |
| **Cost**                      | Self-hosted             | Self-hosted         | Self-hosted        | $$$ + vendor lock-in |

## Benchmarks

Reproduce with `./demo/bench.py` — a uv script that drives `pgbench` and a
heartbeat probe against the 3-node `docker compose` cluster. Raw numbers
land in `demo/bench-results.json`.

**Environment.** macOS / Docker Desktop, 3 containers on one host (not
a tuned production deployment). Treat the numbers as a sanity floor, not a
ceiling.

### Throughput (steady state)

| Workload                                  | Result    |
| ----------------------------------------- | --------- |
| `pgbench` TPC-B-like, 4 clients × 30 s    | 1,467 TPS |
| Average write latency through the gateway | 2.7 ms    |

### Failover (SIGKILL of the leader)

An idle connection runs `SELECT 1` every 50 ms through a surviving node's
gateway while the leader is killed; the killed node stays down until another
node leads.

| Observation                                  | Value         |
| -------------------------------------------- | ------------- |
| New leader elected                           | 3.3 s         |
| Idle connection served again                 | 7.5 s         |
| Idle connection reconnects                   | 0             |
| Idle connection p99 gap outside the failover | 57 ms         |
| Leader before → after                        | node1 → node3 |

The connection stays open throughout and resumes on the new leader without the
client reconnecting. The time between election and service is the promotion
hold-down, which waits out the deposed leader's lease, then promotion and the
first synchronous standby.

### Footprint (per node, steady state)

| Container | CPU   | Memory |
| --------- | ----- | ------ |
| node1     | 5.8 % | 74 MiB |
| node2     | 3.5 % | 69 MiB |
| node3     | 4.3 % | 69 MiB |

## Monitoring

Prometheus metrics live inside each container on `:9090/metrics` (host ports `9091/9092/9093` in the demo). Every emitted metric carries a `# HELP` line — run `curl -s localhost:9091/metrics | grep '^# HELP pgbattery_'` for the full enumerated list.

```
# Raft / cluster
pgbattery_raft_state                 # 0 follower, 1 candidate, 2 leader
pgbattery_raft_term
pgbattery_raft_commit_index
pgbattery_leader_elections

# Replication (per-replica, labelled by node)
pgbattery_sync_replicas
pgbattery_sync_standbys_confirmed    # standbys PG reports sync (write-gate evidence)
pgbattery_sync_standbys_required     # sync standbys this voter set requires
pgbattery_sync_quorum                # 1 if leader has a sync quorum
pgbattery_replica_lag_bytes{node="2"}
pgbattery_replica_lag_seconds{node="2"}
pgbattery_replica_health{node="2"}   # 1.0 healthy, 0.5 lagging, 0.0 unhealthy
pgbattery_replica_is_sync{node="2"}  # 2.0 sync, 1.0 potential, 0.0 async

# Connections
pgbattery_connections_active
pgbattery_connections_migrated
pgbattery_connections_severed

# Safety / fencing (CONTRACTS L1–L3)
pgbattery_emergency_fence
pgbattery_queries_rejected_lease_expired
pgbattery_local_lsn_bytes
pgbattery_leadership_handed_to_more_wal
```

- Default flush interval is 250 ms to limit CPU overhead; crank it down for chaos runs if you need millisecond-level insight.
- Structured debug logs (enable with `RUST_LOG=pgbattery=debug`) include leader elections, fencing decisions, and LSN deltas.

## Testing

Test scripts run under [uv](https://docs.astral.sh/uv/), a Python project/runtime manager:

```bash
brew install uv                                       # or: pipx install uv
./testing/ci_runner.py --list                         # discover suites
./testing/ci_runner.py --suite ha-controlplane-pr     # ~3 min smoke
./testing/ci_runner.py --suite ha-sequential          # full sequential suite
```

- Matrix lives in `testing/ci_matrix.yaml`, driven by `testing/ci_runner.py`.
- `testing/linearizability_register.py` — transactional anomaly checking via [Elle](https://github.com/jepsen-io/elle) (list-append / rw-register) plus an in-tree per-key linearizability checker.
- `testing/correctness_lite.py` — durability and split-brain history invariants.
- `testing/dual_writability_prober.py` — continuous direct oracle for contract L1 (at most one node accepting writes).
- `tla/` — TLA+ specs (`make -C tla check`).
- CI workflows in `.github/workflows/`: `ha-ci.yml` (push/PR/nightly), `elle.yml` (PR smoke, nightly matrix), `correctness-lite.yml` and `fuzz.yml` (weekly), `tla.yml`.

## Reliability Status

**Alpha release.** Correctness work ongoing — see [CONTRACTS.md](docs/CONTRACTS.md) for the formal contracts.

### What Works

- Leader failure: idle connections keep their connection and resume on the new leader once it opens; a request in flight, COMMIT included, gets SQLSTATE 08006 with its outcome unknown
- Network partition: layered fencing (Raft pre-vote, lease expiry, gateway routing, PG read-only + backend termination) keeps writes on one node
- Connection migration: idle transactions survive failover; sessions carrying backend-local state are severed with SQLSTATE 08006 rather than silently migrated
- Data integrity: synchronous replication, LSN-aware promotion, and timeline verification

### Known Limits

Stated explicitly because they bound what the contracts above guarantee. Where one lets a contract be broken it is a defect, and an open task in [HARDENING.md](HARDENING.md):

- **An acknowledged write can be lost after a planned hand-over.** The old primary gives up its copy while it is rewound. If the new leader is lost for good before that is done, and the third node lags, no copy is left. Hand over only while every node has caught up.
- **Fencing asks PostgreSQL first.** A deposed primary is fenced by `default_transaction_read_only` plus termination of client backends. One that does not take that within five attempts is killed, and so is one that a shutdown leaves behind.
- **The internal PostgreSQL port trusts the cluster network.** Managed `pg_hba` uses `trust`, so the fencing perimeter assumes only the gateway and cluster peers reach port 5434. Firewall it in production.
- **A deposed leader that retains a quorum excluding the election winner** is the one split-brain window the promotion hold-down does not close; safety there rests on the quorum-loss self-fence and synchronous replication refusing un-acked commits. `tla/lease_fencing.tla` models it with explicit quorum sets, so it is a reachable state the checker explores; see also `docs/STATE_MACHINE.md` §2.
- **A crashed PostgreSQL backend restarts its node.** An OOM kill or a segfault ends PostgreSQL (`restart_after_crash = off`) rather than having it recover in place, so that the node has to win an election with the WAL it really has. Its clients are held as in any failover, and the node needs a restart policy to come back.
- **PostgreSQL 13 and newer; CI tests 17, 18 and 19.** Every push runs on 18, and upgrades to 19 with 18 and 17 as the start; the HA suites run on 19 every night. On 19 a failover ends sessions that used session state in 19-only syntax, since the gateway's SQL parser knows 18's grammar. See [UPGRADING.md](docs/UPGRADING.md#postgresql-majors).
- **Commits wait for a standby.** Of three nodes, with one down and the other being cloned, nobody can confirm a write, so none is acknowledged until that is done. `async_fallback_after_ms` has the leader go on alone after that long; what it acknowledges then is lost with it, up to 16 MB.
- **Two voters acknowledge alone.** The leader of two does not wait for the other, so losing its disk loses what the other had yet to receive.
- **Power-loss durability is tested on LazyFS, not on real disks.** The dirty-crash and torn-write suites (`durability_crash.py`, `torn_write.py`, `torn_raft.py`, `wal_enospc.py`, and Elle's `fsync_drop` and `bit_flip`) drop writes, tear pages and flip bits through a FUSE filesystem; they prove the software honours `fsync`, not that your storage does. See `HARDENING.md`.

### Manual Recovery Required

- Node crash recovery: operator must confirm disk integrity before rejoin (prevents data corruption)

This is intentional: fully automatic recovery in this scenario risks silent data loss.

## Documentation

- [ARCHITECTURE.md](docs/ARCHITECTURE.md) — system design and component details
- [STATE_MACHINE.md](docs/STATE_MACHINE.md) — canonical state-machine truth sources (Raft, lease, replication, gateway routing)
- [CONTRACTS.md](docs/CONTRACTS.md) — correctness contracts (W1–W3, L1–L3, V1–V2, S1–S2, R1–R2)
- [HARDENING.md](HARDENING.md) — what the verification layers cannot catch, and the roadmap to close it
- [DEPLOYMENT.md](docs/DEPLOYMENT.md) — bootstrap, join, TLS, Prometheus alerts
- [RUNBOOK.md](docs/RUNBOOK.md) — incident response checklists
- [UPGRADING.md](docs/UPGRADING.md) — rolling a new binary, and the experimental PostgreSQL major upgrades
- [MEMBERSHIP.md](docs/MEMBERSHIP.md) — voter/learner topology operations
