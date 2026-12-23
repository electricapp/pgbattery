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
`lein run test --help` lists every option. CI runs the whole matrix weekly, and
on demand: `.github/workflows/jepsen.yml`.

The exit status is Jepsen's: 0 when the history is valid, 1 when it is not, 2
when the run proved nothing. A run proves nothing when a requested fault was
never seen to bite, when none hit a primary, when one server answered
throughout, or when replication fell back to asynchronous (see W1 below).

## Workloads

| Workload         | Transactions                                              | Checked by                  | Held to                 |
| ---------------- | --------------------------------------------------------- | --------------------------- | ----------------------- |
| `append`         | 1 to 4 reads and appends over several keys in 3 tables    | Elle, and every acked append | strict serializability  |
| `wr`             | 1 to 4 reads and writes over several registers            | Elle                        | strict serializability  |
| `bank`           | transfers between accounts, and reads of all of them      | Jepsen's bank checker       | a constant total        |
| `long-fork`      | single writes, and reads of the group each belongs to     | Jepsen's long-fork checker  | one order of writes     |
| `causal-reverse` | single inserts, and reads of all of them, across 3 tables | Jepsen's checker            | real-time order         |
| `monotonic`      | increments and reads of counters                          | ours                        | no later value is lower |
| `register`       | single-statement read, write and compare-and-set          | Knossos                     | linearizability         |

Each client is bound to one node and speaks only to that node's gateway, so four
in five reach the leader through a follower's gateway. A session stays open
across failovers and is reopened only when it dies, so idle ones are migrated;
`:clients :migrations` counts them. A COMMIT that gets no answer is `:info`, and
`:in-doubt-committed` counts those which later turned out to have committed.

An operation is `:fail` only when it certainly had no effect. The rules, and why,
are at the top of `src/jepsen/pgbattery/client.clj`.
