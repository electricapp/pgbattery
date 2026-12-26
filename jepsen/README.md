# Jepsen tests

A [Jepsen](https://github.com/jepsen-io/jepsen) test of pgbattery: transactions
through the gateway of a five-node cluster, under Jepsen's own nemeses, held to
strict serializability by Elle.

It is independent of `testing/`. Jepsen installs the binary and PostgreSQL over
SSH on five Debian hosts, forms the cluster, breaks it and checks it, with no
Python, no Docker and none of our fault primitives in the path. It borrows only
what an operator would need: config keys and ports from `src/config/`, the
`run` and `join` commands, and the JSON of `GET /debug/state`.

## Running

On a Linux machine with `incus`, `gnuplot`, `graphviz`, a JDK 21 and Leiningen:

```bash
bin/nodes up                 # n1..n5, as LXC containers; prints the SSH key
lein run test --ssh-private-key ~/.ssh/jepsen --binary /path/to/pgbattery \
  --concurrency 4n --time-limit 300 -w append --nemesis partition,kill,pause
lein run serve               # browse store/ at http://localhost:8080
bin/nodes down
```

The binary runs on Debian trixie, so link it against glibc 2.41 or older.
`lein run test --help` lists every option. CI runs every test in `tests.json`
weekly and after every change to this directory, and on demand all of them or one
by name: `gh workflow run jepsen.yml -f only=append`.

The exit status is Jepsen's: 0 when the history is valid, 1 when it is not, 2
when the run proved nothing. A run proves nothing when a requested fault was
never seen to bite, when none hit a primary, when one server answered
throughout, or when replication fell back to asynchronous (see W1 below).

## Workloads

| Workload         | Transactions                                              | Checked by                   | Held to                 |
| ---------------- | --------------------------------------------------------- | ---------------------------- | ----------------------- |
| `append`         | 1 to 4 reads and appends over several keys in 3 tables    | Elle, and every acked append | strict serializability  |
| `wr`             | 1 to 4 reads and writes over several registers            | Elle                         | strict serializability  |
| `bank`           | transfers between accounts, and reads of all of them      | Jepsen's bank checker        | a constant total        |
| `long-fork`      | single writes, and reads of the group each belongs to     | Jepsen's long-fork checker   | one order of writes     |
| `causal-reverse` | single inserts, and reads of all of them, across 3 tables | Jepsen's checker             | real-time order         |
| `monotonic`      | increments and reads of counters                          | ours                         | no later value is lower |
| `register`       | single-statement read, write and compare-and-set          | Knossos                      | linearizability         |

Each client is bound to one node and speaks only to that node's gateway, so four
in five reach the leader through a follower's gateway. A session stays open
across failovers and is reopened only when it dies, so idle ones are migrated;
`:clients :migrations` counts them. A COMMIT that gets no answer is `:info`, and
`:in-doubt-committed` counts those which later turned out to have committed.

An operation is `:fail` only when it certainly had no effect. The rules, and why,
are at the top of `src/jepsen/pgbattery/client.clj`.

## What may be demanded

PostgreSQL documents SERIALIZABLE as equivalent to _some_ serial order
([13.2.3](https://www.postgresql.org/docs/18/transaction-iso.html)) and says
nothing of real time. Jepsen's
[analysis of 12.3](https://jepsen.io/analyses/postgresql-12.3) found its
histories "consistent with strong snapshot isolation and strict
serializability" and was "unsure if this is intentional". So the claim rests on
a control: the same workloads, clients and checkers against one plain PostgreSQL,
with no pgbattery and no faults.

```bash
lein run test-all --db postgres --ssh-private-key ~/.ssh/jepsen --concurrency 4n
```

An anomaly the control shows too is PostgreSQL's. One it does not show is ours.
Every workload above is valid against the control at SERIALIZABLE, and the
control also shows that the checkers can tell the levels apart:

| Isolation       | Held to                   | `append` on one PostgreSQL 18                                                                                   |
| --------------- | ------------------------- | --------------------------------------------------------------------------------------------------------------- |
| SERIALIZABLE    | strict serializability    | valid                                                                                                           |
| REPEATABLE READ | strong snapshot isolation | valid; held to strict serializability, G2-item                                                                  |
| READ COMMITTED  | strong read committed     | unknown, Elle's search times out; held to strict serializability, G-single-item, G2-item, lost update, internal |

`--isolation` picks the level and the model it is held to;
`--consistency-model` overrides the model.

Reads of a hot standby are held to nothing here. PostgreSQL refuses SERIALIZABLE
on one, and pgbattery's gateway never sends a client there.

## Faults

Jepsen's combined nemesis package: partitions (`--partition-targets` narrows
their shapes), kills and pauses of every process of a node, and clock bumps and
strobes. Each disruption completes with the nodes on which it was _seen_ to take
effect, asked of the nodes: no process left, every process stopped, no answer
from a banned peer and packets counted by the rule that dropped them, a clock
moved by what was asked.

`--schedule lapses` replaces Jepsen's random order by one it seldom draws: cut
the primary off for about as long as its lease lasts without a quorum, heal, and
kill it within half a second. Its lease comes back with no election, over
commits its fence released to readers before any standby had them.

Containers share their host's clock, so `--nemesis clock` needs
`bin/nodes up --vm`, and says so.

Once the faults are healed the cluster must become whole again: every node a
voter, one leader, every standby streaming. Then every key is read once more.

**W1.** Replication is synchronous, with pgbattery's defaults, and a lost
acknowledged write is a violation. The one mode in which it is not is pgbattery's
fallback to asynchronous replication, entered when no standby has streamed for
30 s. The run reads each node's log for that fallback and, if it was entered,
answers unknown.

## Mistakes it must catch

`--refutes MODEL` turns the verdict around: the run passes only if Elle names
that model broken.

- `--synchronous-commit local`: a role that does not wait for standbys. Under
  partitions and kills, acknowledged appends are lost and Elle reports
  incompatible orders.
- `--route standby`: each client sent to its own node's PostgreSQL. Under
  partitions, a standby cut off from its primary answers with the past, and Elle
  reports G-single-item-realtime.

`test/histories/` holds histories of two real violations: a follower's gateway
that went on reading from a deposed leader, and a value read from a leader whose
lease had come back, then lost with it. The unit tests hold the checkers to
them: `lein test`.
