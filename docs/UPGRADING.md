# Upgrading

pgbattery has one supported upgrade path and two experimental ones:

| What changes                                   | Command                                                           | Status       |
| ---------------------------------------------- | ----------------------------------------------------------------- | ------------ |
| The pgbattery binary, rolled through a cluster | `pgbattery upgrade --cluster`                                     | supported    |
| The pgbattery binary on one machine            | `pgbattery upgrade`                                               | supported    |
| The PostgreSQL major, in place                 | `pgbattery upgrade postgres --to <N> --experimental`              | experimental |
| The PostgreSQL major, onto a second cluster    | `pgbattery upgrade postgres --to <N> --blue-green --experimental` | experimental |

Every command reaches the cluster through a management address, given with
`--node <host:port>` (`--leader` for `cluster finalize-upgrade`) or read from
the local config (`--config`, default `pgbattery.toml`). It authenticates with
the management API token from `--token-file`, `PGBATTERY_MANAGEMENT_API_TOKEN`,
or `management_api_token` in the config, in that order. `pgbattery upgrade`
asks before replacing a binary; `--yes` skips the question and `--no-input`
turns it into a refusal.

## What this alpha promises

0.1.0-alpha.1 is the first release.

- Rolling the binary with `pgbattery upgrade --cluster` is the supported
  upgrade path. The Raft frame version (1), the Raft store schema (4), and the
  byte encoding of every stored record are pinned by committed fixtures in
  `tests/fixtures/raft_compat/`, which CI checks on every change. A patch or
  minor release does not change them. A major release may raise each by one,
  with a forward migration, and still accepts the release before it.
- No earlier release exists, so no roll between two real releases has run. The
  live roll proof upgrades between two package versions built from the same
  source, whose frame format and store are identical by construction. The roll
  from this release to the next is the first real one.
- An older binary refuses a Raft store that a newer schema has written, so a
  binary rollback is possible only while the schema is unchanged and the new
  feature level is not finalized (see
  [Rolling back before finalizing](#rolling-back-before-finalizing)).
- Both PostgreSQL major upgrade paths require `--experimental`. Their flags,
  endpoints, and committed records may change between alpha releases.

CI runs these cases live on every push (`upgrade-proof` in
[`testing/ci_matrix.yaml`](../testing/ci_matrix.yaml)):

| Path                   | Cases                                                                                                                                                                                             |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rolling binary upgrade | `cluster-binary-upgrade-proof`                                                                                                                                                                    |
| In-place PostgreSQL    | `pg-major-upgrade-proof`, `pg-major-upgrade-rollback-drill`, `pg-major-upgrade-chaos-mid-upgrade`, `pg-major-upgrade-proof-17-18`, `pg-major-upgrade-proof-17-19`                                 |
| Blue/green cutover     | `bluegreen-cutover`, `bluegreen-cutover-cli`, `bluegreen-rollback-drill`, `bluegreen-chaos-arm-seal`, `bluegreen-chaos-seal-transfer`, `bluegreen-chaos-mid-drain`, `bluegreen-chaos-blue-quorum` |

Limits of that evidence: the rolling proof downloads over plain HTTP with
`--insecure-no-verify` and `--allow-no-backup`, and signature verification of a
real signed release is checked on a throwaway pre-release instead
([RELEASING.md](RELEASING.md)). The reverse cutover in
`bluegreen-rollback-drill` is driven step by step through the management API,
not by the command.

## PostgreSQL majors

pgbattery runs on PostgreSQL 15 and newer, and refuses to start on an older one:
its `pg_waldump` does not say where the WAL of a crashed server ends, and a node
could claim writes that its disk lost. What is tested differs by major:

| Major    | What CI runs on it                                                                     |
| -------- | -------------------------------------------------------------------------------------- |
| 18       | Every suite on every push. The bundled image ships it                                  |
| 19       | The supervisor's tests and the upgrades to it on every push, the HA suites every night |
| 17       | The supervisor's tests and the upgrades from it on every push                          |
| 15 to 16 | Nothing                                                                                |

These upgrades are tested, with a client writing throughout:

| From | To  | In place                                             | Blue/green                                               |
| ---- | --- | ---------------------------------------------------- | -------------------------------------------------------- |
| 18   | 19  | Forward, rolled back, and killed inside `pg_upgrade` | Forward, rolled back, and with nodes killed at each step |
| 17   | 18  | Forward                                              | Not tested                                               |
| 17   | 19  | Forward                                              | Not tested                                               |

On 19 the gateway knows the grammar of 18 only, which ends some sessions at a
failover: see [DEPLOYMENT.md](DEPLOYMENT.md#prerequisites).

## Rolling the pgbattery binary

Supported. `pgbattery upgrade --cluster` upgrades followers one at a time,
moves leadership once, then upgrades the former leader.

### Before you start

- Every node runs under a supervisor that restarts pgbattery when it exits
  non-zero (`Restart=on-failure` under systemd, or a container restart policy).
  After installing the new binary a node exits non-zero and relies on that
  restart.
- pgbattery can write the directory that holds its own binary. It writes the
  new binary beside it, renames the running one to `<binary>.old`, and renames
  the new one into place. In a container this happens in the container's
  writable layer: a restart keeps the new binary, and recreating the container
  from its image does not.
- Every node can reach the release URL and Sigstore's public trust root over
  HTTPS. Each node downloads and verifies the binary for its own platform.
- The machine running the command reaches every node's management address. Run
  it from outside the nodes: a `docker exec` session inside a node dies when
  that node restarts.
- Run one roll at a time. Nothing serializes two rolls; before each restart the
  command only re-checks that the node still reports the version it expected.

### Where releases come from

`--url` sets the release base URL (default `https://pgbattery.io/releases`). A
release `vX.Y.Z` is laid out as:

```
<base>/latest
<base>/vX.Y.Z/pgbattery-<os>-<arch>
<base>/vX.Y.Z/pgbattery-<os>-<arch>.sha256
<base>/vX.Y.Z/pgbattery-<os>-<arch>.bundle
<base>/vX.Y.Z/pgbattery-<os>-<arch>.sig
<base>/vX.Y.Z/pgbattery-<os>-<arch>.pem
```

Without `--version` the command reads the target from `<base>/latest`. Releases
are published as GitHub release assets in this layout, except that each
release carries its own `latest` rather than one at `<base>/latest`, so name the
version when you point at them:

```bash
pgbattery upgrade --cluster --node node1:9091 \
  --url https://github.com/electricapp/pgbattery/releases/download \
  --version <version>
```

### Preflight

```bash
pgbattery upgrade --cluster --check --node node1:9091 --version <version>
```

The same checks run before every roll. The command refuses unless:

- Every member's `GET /api/v1/version` reports one starting version, or the
  starting version and the target (an interrupted roll).
- The target is in the running major or the next one. A jump of two majors, or
  to an older major, is refused.
- `pgbattery doctor --strict` passes within 30 seconds. It fails unless the
  leader's synchronous standbys meet the required count, every PostgreSQL
  answers, every disk has room, and every node reaches every other.
- The entry node's backup inventory holds a backup less than 24 hours old, or
  `--allow-no-backup` is given.

With `--cluster`, `--check` exits 0 when the preflight passes and non-zero
when it refuses.

### The roll

```bash
pgbattery upgrade --cluster --node node1:9091 --version <version> --yes
```

1. Followers go first, one at a time, the most lagged first and the most
   caught-up last. Before each, the command waits up to 5 minutes until a
   restart is safe: the leader is known, every follower's lag probe answers, at
   least one follower is synchronous, and this follower is not the only one. A
   failed probe counts as unsafe.
2. It asks the follower to upgrade itself (`POST /api/v1/admin/self-upgrade`).
   The node downloads and verifies the release, replaces its binary, and exits;
   its supervisor restarts it. The command waits up to 10 minutes for the node
   to report the target version, then up to 5 minutes for its standby to stream
   again.
3. It transfers leadership to an upgraded follower, trying each in turn. If
   every one refuses, it stops before touching the leader.
4. Once a new leader is elected (up to 5 minutes), it upgrades the former leader
   the same way.
5. Postflight: it waits up to 5 minutes for `doctor --strict` to pass, then
   requires every node to report the target version. If every node now decodes
   a newer feature level than the cluster has committed, it says so (see
   [Finalizing](#finalizing)).

A node refuses to upgrade itself while it leads a cluster with more than one
voter, while another self-upgrade runs on it, and while a backup or restore runs
on it.

### Resuming an interrupted roll

Every timeout and refusal during a roll ends the command with an error. Re-run
the same command: the preflight accepts the mix of starting and target
versions, nodes already on the target are skipped, and the roll continues from
the state the cluster is in. A resumed roll can transfer leadership one more
time than a roll that never stopped.

### Release verification

Each node verifies the binary before it replaces anything:

1. The binary's SHA-256 matches `<binary>.sha256`.
2. When `<binary>.bundle` is published: its Rekor transparency-log inclusion
   proof verifies against Rekor's public key; the signature verifies over the
   binary; the signing certificate chains to a Fulcio CA at the time Rekor
   recorded the signature; the certificate's OIDC issuer is
   `https://token.actions.githubusercontent.com`; and its identity matches
   `^https://github\.com/electricapp/pgbattery/\.github/workflows/release\.yml@refs/tags/v<version>$`
   for exactly the version being installed.
3. When no bundle is published (HTTP 404), the detached `.sig` and `.pem` get
   the same checks except Rekor inclusion, and a warning says so.
4. A version older than the running one is refused as a possible rollback
   attack, and so is the same release with different build metadata, unless
   `--allow-downgrade` is given.

The trust anchor is Sigstore's public trust root (Fulcio CAs and Rekor keys),
fetched over TUF at verification time, plus the issuer and identity above,
which are built into the binary. There is no signing key to distribute.

| Override                           | Effect                                                                 |
| ---------------------------------- | ---------------------------------------------------------------------- |
| `--identity <REGEX>`               | Replaces the expected identity, including its pin to the exact version |
| `PGBATTERY_RELEASE_IDENTITY_REGEX` | The same, from the environment; `--identity` takes precedence          |
| `PGBATTERY_RELEASE_OIDC_ISSUER`    | Replaces the expected OIDC issuer                                      |
| `--insecure-no-verify`             | Skips signature verification; the SHA-256 is still checked             |
| `--allow-insecure-http`            | Allows an `http://` release URL                                        |

With `--cluster`, verification runs on each node, so the environment variables
are read from each node's environment. `--identity` and `--insecure-no-verify`
are sent to every node, which refuses them unless its own config allows it:

```toml
accept_unverified_self_upgrade = true
```

Holding the API token is not enough to choose what a node runs. A fork that
rolls its own releases sets `PGBATTERY_RELEASE_IDENTITY_REGEX` (and
`PGBATTERY_RELEASE_OIDC_ISSUER` if needed) in its nodes' environment instead.

### Finalizing

Each binary decodes a feature level: the set of replicated commands it
understands. The cluster commits the level it uses and refuses any command above
it, so no member is sent a log entry it cannot decode. A roll does not raise the
committed level. `GET /api/v1/version` on each node reports both
`feature_level` (what that binary decodes) and `committed_feature_level`.

Once every node runs the new binary and you no longer need a way back:

```bash
pgbattery cluster finalize-upgrade --leader <leader-mgmt-addr>
```

The leader asks every member, learners included, for its feature level (3
seconds each) and commits the highest level all of them decode. A member that
does not answer blocks the raise. Until you finalize, commands that need the new
level are refused with a message naming this step.

Finalizing is the point of no return for a binary rollback: after it, log
entries at the new level can be written, and the previous binary cannot decode
them. A node that joins later must run a binary at or above the committed level.

### Rolling back before finalizing

The previous binary can take the cluster back while all of these hold:

- `pgbattery cluster finalize-upgrade` has not run since the roll
  (`committed_feature_level` is unchanged).
- The new release reports the same `store_schema_version` as the previous one.
  A newer binary migrates the Raft store when it opens it, and an older binary
  refuses to open a store with a newer schema. Patch and minor releases keep the
  schema; a major release may raise it.
- The previous release is in the same major. `--cluster` refuses a downgrade
  across majors.

Roll back with the same command, naming the previous version:

```bash
pgbattery upgrade --cluster --node node1:9091 \
  --version <previous-version> --allow-downgrade --yes
```

Outside these conditions a binary rollback is not supported.

### One machine

`pgbattery upgrade` without `--cluster` replaces the binary it runs from, with
the same download and verification, and restarts nothing:

```bash
pgbattery upgrade --check               # exit 0: up to date, exit 10: newer version available
pgbattery upgrade --version <version>
```

It keeps the previous binary at `<binary>.old` and tells you to restart the
service. It does not coordinate with a cluster; for a node in a cluster, use
`--cluster`.

## PostgreSQL major upgrade in place

Experimental. `pgbattery upgrade postgres --to <N>` runs `pg_upgrade` on the
leader, rebuilds each standby from it with `pg_basebackup`, and keeps the old
data directory as a rollback anchor until you confirm. Clients are held at the
gateway while the primary is upgraded.

### Prerequisites

- Both majors are installed on every node and mapped in `pg_bin_dirs`;
  `pg_bin_dir` stays on the running major:

  ```toml
  pg_bin_dir = "/usr/lib/postgresql/17/bin"
  pg_bin_dirs = { "17" = "/usr/lib/postgresql/17/bin", "18" = "/usr/lib/postgresql/18/bin" }
  ```

- The target is newer than the running data directory. Majors may be skipped.
- Backups are configured (`[backup]`). The preflight takes a fresh backup and
  proves it restores; `--allow-no-backup` skips that proof.
- WAL archiving is on (`wal_archive_dir` under `[backup]`), or
  `--accept-write-loss` accepts that an abort restores only to the last full
  backup.
- The filesystem holding PGDATA's parent directory has room for a full copy of
  PGDATA plus a tenth: the preflight writes a scratch restore of the fresh
  backup there, then a `pg_basebackup` of the primary, one at a time, and
  removes each. The apply then needs the transfer mode's headroom (below). The
  preflight refuses before writing anything when the larger of the two is not
  free, since the primary writes to the same filesystem.
- Every standby has room for a second copy of the database. Its rejoin clones the
  upgraded primary beside what it holds, and replaces that once the clone is
  whole. Without the room the rejoin is refused, and the standby stays as it was.
  So it does if the source is not the primary that the cluster has on record since
  the upgrade, or stops leading meanwhile: run `--resume` then.
- Each node's config file is writable. When a node moves between majors,
  pgbattery rewrites `pg_bin_dir` and `pg_data_dir` in it. Configuration
  management that rewrites those files must follow, or the next restart boots
  the previous major's paths.

### Transfer modes

`--transfer-mode` picks how `pg_upgrade` moves relation files. The new data
directory is created beside PGDATA as `<name>_<major>`, for example
`/var/lib/postgresql/data_18` for `/var/lib/postgresql/data`.

| Mode              | Free space required          | Old cluster afterwards                                |
| ----------------- | ---------------------------- | ----------------------------------------------------- |
| `clone` (default) | 5% of PGDATA, at least 1 GiB | Intact; rollback available                            |
| `copy`            | PGDATA's size plus 10%       | Intact; rollback available                            |
| `link`            | 5% of PGDATA, at least 1 GiB | Unusable once the new server has started; no rollback |

`clone` needs reflink support; the preflight attempts a real clone and falls
back to `copy` when it fails. `clone` and `link` need PGDATA and its parent
directory on one filesystem, so when PGDATA is itself a mount point only `copy`
is accepted. `link` requires `--accept-no-rollback`, and `--accept-no-rollback`
without `--transfer-mode` selects `link`. `swap` is refused.

### Preflight

```bash
pgbattery upgrade postgres --to 18 --check --node node1:9091
```

The preflight freezes and stops nothing. It refuses unless:

- `pgbattery doctor --strict` passes within 30 seconds.
- Every node's `pg_bin_dirs` has an entry for the target major with an
  executable `postgres` that reports that major.
- On the primary:
  - The target is newer than `PG_VERSION`, and the active `pg_bin_dir` runs the
    current major.
  - WAL archiving is on, or `--accept-write-loss` is given.
  - The transfer mode resolves, and the filesystem has room for the
    preflight's own copy of PGDATA and for the transfer.
  - Every installed extension other than `plpgsql` has a control file in the
    target major's share directory (`pg_config --sharedir`). Missing ones are
    named.
  - No database or collation records a collation version that differs from what
    the libraries report now. `pg_upgrade` does not rebuild indexes, so a
    changed collation would corrupt them silently.
  - The encoding, locale, locale provider, data checksum setting, and WAL
    segment size can be read from the old cluster, for `initdb` to reuse.
  - A fresh backup restores into a scratch cluster that starts (and, for a
    `dump` backup, accepts a write). For a `full` backup that is not a plain
    directory, only its existence is checked, and a warning says so.
  - `pg_upgrade --check` passes against a `pg_basebackup` copy of the primary,
    with the chosen transfer mode.

### The apply

```bash
pgbattery upgrade postgres --to 18 --experimental --node node1:9091
```

The apply runs the whole preflight again, then:

1. Commits a freeze to the Raft log, naming the standbys. Every gateway starts
   holding clients, and the standbys' PostgreSQL stops.
2. On the leader: stops the primary, runs `initdb` and `pg_upgrade` into the new
   directory, starts the new server, proves it accepts a write, runs the
   post-upgrade scripts `pg_upgrade` wrote, runs
   `vacuumdb --all --analyze-in-stages` (a failure stops the apply for targets
   below 18 and only warns from 18), and records the write-loss watermark.
3. Waits up to 3 minutes for the leader's PostgreSQL to answer as a primary,
   then commits the release. Clients resume.
4. Rebuilds each standby from the new primary, one at a time, waiting up to 3
   minutes for each to be synchronous before starting the next.
5. Verification gate: `doctor --strict` passes within 5 minutes, every standby
   is synchronous, and every node reports the target major.

The old data directory stays on the leader until `--confirm`.

If the leader's part fails, it restarts the old cluster (except in
[link mode](#link-mode)), and the command commits an abort once a primary
serves: clients and standbys resume on the old major. If no primary serves
within 3 minutes, the cluster stays frozen and the command tells you to run
`--abort`, or `--resume` if the primary had already moved to the new major.

### What clients see

From the freeze until the release in step 3, gateways hold sessions instead of
refusing them. An idle session waits up to `upgrade_hold_timeout_ms` (default
60 seconds), then gets SQLSTATE 08006 and must reconnect. A session with a
transaction open gets 08006 at its next message, because a data directory swap
cannot preserve it. A session holding backend-local state is severed with 08006,
as in a failover. With passwords every held
session is, once the upgraded leader opens, and its client logs in again. The
hold covers `pg_upgrade` and the statistics rebuild, so raise the timeout first if
they will take longer:

```toml
upgrade_hold_timeout_ms = 300_000
```

Clients resume before the standbys are back. Until the first rebuilt standby is
synchronous, the cluster has no synchronous standby.

### Confirming

```bash
pgbattery upgrade postgres --to 18 --confirm --node node1:9091
```

Runs the verification gate again, then deletes the old data directory and the
watermark on every node. This is the one irreversible step, and nothing runs it
on a timer. After it, the way back is a restore from backup.

### Rolling back before confirming

```bash
pgbattery upgrade postgres --to 18 --rollback --node node1:9091
```

`--to` names the major you upgraded to. The rollback freezes the cluster again
and stops the standbys. On the leader it stops the new server, starts the old
data directory under the old binaries, and proves the old cluster accepts a
write and reads its catalogs. The new data directory is moved aside as
`<name>_<major>.discarded.<unix-seconds>` and kept until you delete it. Clients
are released, each standby is rebuilt from the old-major primary, and
`doctor --strict` must pass within 5 minutes.

Writes accepted on the new major are discarded. The leader compares the new
server's WAL flush position with the watermark recorded at the release; if WAL
moved past it, or either position cannot be read, the rollback refuses without
`--accept-write-loss`. Autovacuum and checkpoints also move WAL, so the refusal
means writes may have landed, not that they did.

```bash
pgbattery upgrade postgres --to 18 --rollback --accept-write-loss --node node1:9091
```

### Link mode

```bash
pgbattery upgrade postgres --to 18 --experimental \
  --transfer-mode link --accept-no-rollback --node node1:9091
```

`pg_upgrade --link` hard-links relation files and renames the old cluster's
`global/pg_control`, so once the new server has started, the old directory
cannot be started again. There is no in-place rollback: `--rollback` with
`--accept-no-rollback` is refused, and a rollback on a link-mode leader refuses
because the control file is gone. If the apply fails after `pg_upgrade` has
started linking, the primary stays down. In every one of these cases the way
back is the backup the preflight took, which is why `--accept-no-rollback`
refuses `--allow-no-backup`.

### Interrupted upgrades

Progress lives in a record in the Raft log
(`GET /api/v1/admin/postgres-upgrade/record` on the leader) and in the data
directories on disk. `GET /api/v1/postgres/status` on a node reports its active
major and whether a rollback anchor is present.

| Where it stopped                                | What to run                                                                                                                                                                                                                        |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Frozen, the primary still on the old data       | `--abort`: waits up to 3 minutes for a primary, then releases clients and lets the stopped standbys restart on the major they hold. Refused once the primary serves the upgraded data                                              |
| The primary on the upgraded data, frozen or not | `--resume`: releases clients if they are still held, rebuilds each standby the record lists, then runs the verification gate                                                                                                       |
| The apply failed inside `pg_upgrade`            | The apply again: a leftover new data directory is discarded and the upgrade starts over from the old one, provided the old control file is intact and no watermark exists. Otherwise it refuses and asks for a rollback or confirm |

```bash
pgbattery upgrade postgres --to 18 --abort --node node1:9091
pgbattery upgrade postgres --to 18 --resume --node node1:9091
```

`--confirm`, `--rollback`, `--abort`, and `--resume` are mutually exclusive.

## PostgreSQL major upgrade by blue/green cutover

Experimental. You build a second pgbattery cluster on the new major (the
recipient) and seed it from the running cluster (the donor) over logical
replication. `pgbattery upgrade postgres --blue-green` then hands client write
authority from donor to recipient through steps committed in the donor's Raft
log, so that exactly one `(epoch, cluster_id)` accepts client writes at any
moment (contracts U1 to U5 in [CONTRACTS.md](CONTRACTS.md)). The donor keeps
running afterwards, and the same handoff run the other way is the rollback.

The command runs the handoff only. Building and seeding the recipient, and
wiring the reverse stream, are operator steps described below.

### Prerequisites

- The application's data is in the `postgres` database. Every cutover statement
  runs there, and the preflight refuses when another database holds user
  relations.
- `wal_level = "logical"` in every node's config on both clusters: the donor
  serves the publication and its slot, and the recipient creates the reverse
  slot. PostgreSQL applies `wal_level` only when it starts.
- Each cluster reaches the other's internal PostgreSQL port and management
  port. The recipient subscribes to the donor, the donor's gateways relay to
  the recipient after the cutover, and the donor later subscribes to the
  recipient. The managed `pg_hba.conf` lets in every address, under `trust`
  without a password, so the firewall is the boundary.
- On the donor, every node's `pg_bin_dirs` maps the target major: `--check`
  audits extensions against that major's control files.
- Logical slots on the donor that nothing consumes are dropped. The handoff's
  drain waits on every logical slot on the donor.

### Configuration

The donor keeps the `cluster_id` it already runs with (default `"default"`). A
cluster commits its name the first time its leader runs, and afterwards a node
configured with a different name holds no write authority, so do not rename a
running cluster.

Configure the recipient on every node before it serves anything:

```toml
cluster_id = "green"
awaits_write_authority_from = "default" # the donor's cluster_id
client_fence_roles = ["app"]            # the roles you will pass as --app-role
wal_level = "logical"
pg_bin_dir = "/usr/lib/postgresql/18/bin"
```

`cluster_id` is letters, digits, `_`, and `-`, and the two clusters' ids must
differ. Until the recipient's own log records that it received authority, its
gateways hold every client and its primary revokes writes from
`client_fence_roles`, so it cannot elect itself into write authority. A config
whose `awaits_write_authority_from` names its own cluster, or that leaves
`client_fence_roles` empty, is refused. Once the recipient's log has committed
this fence, removing the config line does not lift it; only receiving authority
does. Without these settings the recipient holds write authority like any new
cluster, and the handoff refuses it.

### Preflight

```bash
pgbattery upgrade postgres --to 18 --blue-green --check \
  --node blue1:9091 --app-role app
```

Run it against the donor. It runs `doctor --strict`, checks the target major's
binaries on every donor node, and runs catalog checks on the donor's primary
that refuse by name, listed under
[What logical replication cannot carry](#what-logical-replication-cannot-carry).
`--check` takes `--accept-empty-unlogged` and `--accept-security-definer`, and
refuses `--experimental`, `--confirm`, and `--rollback`.

The handoff does not repeat these checks: it re-checks only fence coverage (at
SEAL) and the schema comparison. Run `--check` right before the handoff.

### Building and seeding the recipient

1. Bootstrap the recipient cluster with the configuration above and wait until
   it has a leader.
2. Create the application roles on the recipient. A schema dump carries grants
   but not roles.
3. Seed it, on the recipient's leader:

   ```bash
   curl -fsS -X POST http://green1:9091/api/v1/admin/cutover/seed \
     -H "x-pgbattery-token: $GREEN_TOKEN" \
     -H "content-type: application/json" \
     -d '{
       "donor_conninfo": "host=<donor-primary> port=5434 user=postgres dbname=postgres",
       "publication": "pgb_seed_pub",
       "subscription": "pgb_seed_sub",
       "required_roles": ["app"]
     }'
   ```

   `donor_conninfo` points at the donor primary's internal PostgreSQL port. The
   seed refuses a recipient that already has user tables, or that lacks a role
   in `required_roles`. It creates the publication on the donor if it is
   missing, covering every user schema except `pgbattery`; dumps the donor's
   schema with `pg_dump --schema-only --no-owner`; restores it in one
   transaction, with the recipient's client fence applied in the same
   transaction; and subscribes with `copy_data = true`. A failed restore rolls
   back, so the seed can be retried.

4. Wait for the initial copy: `GET /api/v1/cutover/subscription-progress` on the
   recipient reports `tables_ready` equal to `tables_total`, and `tables_total`
   above zero.

From here until the handoff the recipient follows the donor and nothing is
frozen. Apply any DDL to both clusters yourself; the handoff compares schemas
and refuses on a mismatch.

The subscription connects to the donor node named in `donor_conninfo`, and its
replication slot lives on that node. pgbattery does not repoint the
subscription or move the slot after a donor failover.

### The handoff

```bash
export PGBATTERY_MANAGEMENT_API_TOKEN=...        # the donor's token
export PGBATTERY_GREEN_MANAGEMENT_API_TOKEN=...  # the recipient's token
pgbattery upgrade postgres --to 18 --blue-green --experimental \
  --node blue1:9091 \
  --recipient-node green1:9091 \
  --recipient-cluster-id green \
  --app-role app
```

| Flag                                                | Meaning                                                                                                  |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `--node`                                            | A donor management address                                                                               |
| `--recipient-node`, also `--green-node`             | A recipient management address                                                                           |
| `--recipient-cluster-id`, also `--green-cluster-id` | The recipient's `cluster_id`; the command refuses a recipient that reports another                       |
| `--recipient-token`, also `--green-token`           | The recipient's API token. Defaults to `PGBATTERY_GREEN_MANAGEMENT_API_TOKEN`, then to the donor's token |
| `--app-role <ROLE>`                                 | A role to fence on the donor at SEAL. Required; repeat for each role                                     |
| `--accept-security-definer <SCHEMA.FUNC>`           | Accepts one SECURITY DEFINER function by name; repeatable                                                |
| `--experimental`                                    | Required                                                                                                 |

The command:

1. Resolves both leaders and the recipient's PostgreSQL address, and refuses a
   recipient whose `cluster_id` differs from `--recipient-cluster-id` or that
   already holds write authority.
2. Compares schema digests, covering each table's columns, types, and
   nullability, and refuses on a mismatch or when no user tables exist.
3. ARM: commits the target on the donor. Only a cluster that holds write
   authority can arm.
4. SEAL, in two commits. It re-checks fence coverage, then SEALING withdraws the
   donor's write authority: its gateways hold, its primary revokes the
   application roles' write privileges, and DDL freezes. The donor waits up to
   20 seconds for the fence to be in place with no prepared transaction open,
   terminates every session of a fenced role or a member of one, reads its own
   WAL insert position, and commits SEAL with it.
5. Drain, up to 30 minutes: the minimum `confirmed_flush_lsn` across all the
   donor's logical slots must reach the sealed position, and the recipient must
   have an enabled subscription with every subscribed table copied. The wait
   aborts when the donor's logical slots hold 8 GiB of WAL or more, or when the
   donor's WAL retention cannot be read three times in a row; the donor stays
   sealed and can be aborted. The donor then checks its own slots and commits
   the drain.
6. Advances every recipient sequence past the donor's last value, plus a margin
   of 10,000.
7. TRANSFER: the donor commits the recipient and its primary's address, and the
   epoch advances.
8. The recipient takes authority. It reads the donor's cutover status from a
   strict majority of the donor's nodes, where a node that does not answer
   counts against; creates the reverse publication and logical slot
   `pgbattery_reverse`; checks that each of its sequences is past the donor's
   value; and commits receipt. Its fence lifts.
9. Postflight: within 30 seconds every recipient node must report holding
   authority at the new epoch, and every donor node must report not holding it.

### What clients see

| Phase                     | Donor gateways                   | Recipient gateways                                         |
| ------------------------- | -------------------------------- | ---------------------------------------------------------- |
| Before ARM, and ARMED     | Route to the donor's primary     | Hold                                                       |
| SEALING, SEALED, DRAINING | Hold                             | Hold                                                       |
| TRANSFERRED               | Relay to the recipient's primary | Hold until the recipient commits receipt, then route to it |

A hold works as in the in-place upgrade: an idle session waits up to
`upgrade_hold_timeout_ms`, then gets SQLSTATE 08006, and a session with a
transaction open gets 08006 at its next message. The hold lasts from SEALING to
TRANSFER, including the drain, so start the handoff when the recipient has
caught up.

- On the donor, SEAL terminates every session of a fenced role, and the revoked
  privileges refuse those roles' writes on the internal port too.
- DDL on the donor is refused from SEALING through DRAINING, superusers
  included, and allowed again after TRANSFER or abort.
- A session held across TRANSFER ends with 08006; on reconnect, the donor's
  gateway relays it to the recipient.
- Between TRANSFER and the recipient's receipt, the next step of the command,
  the recipient still fences the application roles, so relayed writes in that
  window are refused.

Connection strings can stay on the donor's gateways, which relay after the
cutover. The relay goes to the recipient primary recorded at TRANSFER; after a
failover on the recipient that address is stale, and relayed connections fail
rather than reach the donor. Move clients to the recipient's gateways once the
cutover is done.

`GET /api/v1/cutover/status` on any node, with no token, reports its phase,
epoch, and whether it holds write authority.

### Aborting before TRANSFER

The command does not resume a partial handoff. If it stops after ARM and before
TRANSFER, the donor stays armed or sealed and its gateways keep holding. Abort
on the donor's leader:

```bash
curl -fsS -X POST http://<donor-leader>:9091/api/v1/admin/cutover/abort \
  -H "x-pgbattery-token: $PGBATTERY_MANAGEMENT_API_TOKEN"
```

Abort applies from ARMED, SEALING, SEALED, and DRAINING. It commits an unseal
into a new epoch: the donor's primary restores the grants the fence revoked and
drops the DDL freeze, and its gateways route locally again. The recipient never
held authority, so it needs nothing. Fix the cause and run the handoff again.

If the command stops after TRANSFER, abort no longer applies. Finish the
recipient's side with `POST /api/v1/admin/cutover/receive-authority` on the
recipient's leader, passing `epoch` from the donor's status, `from_cluster_id`,
`donor_mgmt_addrs` (every donor node), and `donor_sequences` (the list from the
donor's `GET /api/v1/cutover/sequence-values`).

Two break-glass endpoints exist on the management API only. On the donor,
`POST /api/v1/admin/cutover/force-transfer` with `"accept_write_loss": true`
commits TRANSFER from SEALED or DRAINING without a proven drain, and the log
records it as forced; it still needs the donor to have quorum, so a donor
without quorum stays unavailable for writes until quorum returns. On the
recipient, `accept_unverified_provenance` in `receive-authority` takes authority
from a donor that cannot be reached at all, and cannot be combined with
`donor_mgmt_addrs`. The first can lose writes acknowledged before SEAL; the
second lifts the recipient's fence on trust alone.

### Rolling back after TRANSFER

After TRANSFER the rollback is the reverse cutover: the same handoff with the
roles swapped, so the new cluster is the donor and the old one the recipient.
It needs a reverse stream. Before its fence lifted, the new cluster created the
publication and logical slot `pgbattery_reverse`, so the slot holds every write
it has accepted (U5), and it dropped the seed's subscription, whose slot on the
old cluster went with it: once the reverse stream is wired, a forward stream
still running would carry the new cluster's own writes back to it, and stall on
them. Subscribing the old cluster to the reverse slot is an operator step.

1. On the old cluster's primary, subscribe to the reverse slot without copying,
   and mark the subscription as the stream that carries a donor to this
   cluster, so a reverse cutover retires it the same way:

   ```sql
   CREATE SUBSCRIPTION pgbattery_reverse_sub
     CONNECTION 'host=<new-primary> port=5434 user=postgres dbname=postgres'
     PUBLICATION pgbattery_reverse
     WITH (copy_data = false, create_slot = false, slot_name = 'pgbattery_reverse');
   COMMENT ON SUBSCRIPTION pgbattery_reverse_sub
     IS 'pgbattery: forward stream from the cutover donor';
   ```

   Until this subscription exists, `pgbattery_reverse` retains WAL on the new
   cluster. If you give up the rollback path, drop the slot on the new
   cluster's primary instead:
   `SELECT pg_drop_replication_slot('pgbattery_reverse');`.

2. To roll back, run the handoff with the clusters swapped:

   ```bash
   export PGBATTERY_MANAGEMENT_API_TOKEN=...        # the new cluster's token
   export PGBATTERY_GREEN_MANAGEMENT_API_TOKEN=...  # the old cluster's token
   pgbattery upgrade postgres --to 17 --blue-green --experimental \
     --node green1:9091 \
     --recipient-node blue1:9091 \
     --recipient-cluster-id default \
     --app-role app
   ```

Logical replication carries no DDL in either direction. DDL on either cluster
after TRANSFER makes the schema digests differ, and the reverse handoff refuses
before arming. pgbattery does not track whether the reverse path is still
usable; keep both schemas identical for as long as you want it.

After a reverse cutover the old cluster holds authority again, has dropped
`pgbattery_reverse_sub`, and has its own `pgbattery_reverse` publication and
slot. To keep a path forward, repeat step 1 the other way: subscribe the new
cluster to the old cluster's `pgbattery_reverse`, with the same comment.
Otherwise drop that slot.

### What logical replication cannot carry

| Gap                                      | How pgbattery handles it                                                                                                                                                                                                                                                                                                                                          |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sequences                                | Not replicated. The handoff reads the sealed donor's sequence values and advances every recipient sequence past them by 10,000, and the recipient refuses authority while any of its sequences is not past the donor's value or has none. The fence also revokes `USAGE` and `UPDATE` on sequences, so `nextval` is fenced. `--check` reports how many there are. |
| DDL                                      | Not replicated. The seed copies the schema once. The handoff refuses when the schema digests differ; the digest covers each table's columns, types, and nullability, not indexes, constraints, views, functions, or triggers. The donor refuses DDL from SEALING through DRAINING. DDL between seeding and the handoff must be applied to both clusters by hand.  |
| Large objects                            | Not replicated. `--check` refuses when `pg_largeobject_metadata` has any row. Use the in-place upgrade.                                                                                                                                                                                                                                                           |
| Unlogged tables                          | Write no WAL, so they arrive empty. `--check` refuses unless `--accept-empty-unlogged` is given.                                                                                                                                                                                                                                                                  |
| Tables without a usable replica identity | Their `UPDATE` and `DELETE` statements cannot be applied. `--check` refuses a table with no primary key under the default identity, identity `NOTHING`, a missing or invalid identity index, or `FULL` identity with a column type that has no btree or hash operator class.                                                                                      |
| Extensions                               | The schema dump creates them, so the target major must ship them. `--check` refuses an installed extension other than `plpgsql` with no control file in the target major's share directory on the donor. Install the same packages on the recipient.                                                                                                              |
| Roles                                    | Not in a schema dump. Create them on the recipient before seeding; the seed refuses a missing `required_roles` entry.                                                                                                                                                                                                                                             |
| Grants and ownership                     | Grants come with the dump. Ownership does not: the recipient's superuser owns everything the seed restores.                                                                                                                                                                                                                                                       |
| SECURITY DEFINER functions               | Run as their owner, so they write past a role-based fence. `--check` and SEAL refuse any such function an application role can execute unless it is accepted by name with `--accept-security-definer`, and refuse an application role that owns one.                                                                                                              |
| Other paths past the fence               | `--check` and SEAL refuse an application role that is missing, is a superuser, or owns tables; a write grant to `PUBLIC` on a user table or sequence; and write privilege an application role reaches through membership in a role that is not fenced, by grant, ownership, or superuser.                                                                         |
| Other databases                          | Only the `postgres` database is cut over. `--check` refuses when another connectable database holds user relations.                                                                                                                                                                                                                                               |
| Prepared transactions                    | Commit past any fence. SEAL waits for none to be open and fails after 20 seconds if one remains; commit or roll it back, abort, and run the handoff again.                                                                                                                                                                                                        |
| Materialized views                       | Not checked. Their contents are not replicated; refresh them on the recipient.                                                                                                                                                                                                                                                                                    |
