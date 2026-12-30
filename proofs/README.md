# Proofs

The decisions that carry the contracts, checked by [Kani](https://model-checking.github.io/kani/)
for every input within stated bounds. A proof that holds is a theorem over those
inputs, not a sample of them.

- `ledger.tsv` lists every function in scope: what is known of it, over which
  inputs, under which assumptions, and which TLA+ definition it implements.
- `suite.tsv` lists every proof, the verdict it must reach, and when it runs.
- `green.tsv` records the last green run of each proof. Only `run.sh` writes it.
- `c/` holds PostgreSQL's own functions, for the proofs that ours equal them.
- `run.sh` runs the suite and holds it to both tables.

The proofs sit beside the code they prove, in `<module>/proofs.rs` under
`cfg(kani)`, so they reach private functions and no function is copied.

The specs in `tla/` cover the protocol: which steps can follow which, for a few
nodes and terms. The proofs cover the functions that take those steps, for every
term, time and position. Neither replaces the other, and neither covers the code
that connects them, which is what the simulation and the cluster suites are for.

## Rules

1. **Prove shipped code.** Never a copy. A decision tangled with IO is separated
   into a pure function that the shipping code calls.
2. **Where PostgreSQL has the function, prove ours equal to its C.** The body is
   vendored byte for byte between `VERBATIM` marks, with its origin and release;
   what stands in for the rest of PostgreSQL is written above it and explained.
3. **The ledger is honest.** `proved` names its bounds, and takes a green run of
   every proof it cites: `run.sh` puts each on record in `green.tsv` with a digest
   of its proof file, and a change to that file voids the record. `open` has a
   proof that has yet to run green as it is. `tested` is not `proved`. `blocked`
   says by what, with the limit it was measured under. `out` says why.
4. **Some proofs must fail**, at least one in each family, and for the reason
   `suite.tsv` gives. They show that the rig can find what it looks for.
5. **A counterexample is a finding.** Reproduce it in a normal test, then fix it
   or show why it cannot happen.
6. **A proof that runs on every push solves in about ten seconds.** Slower ones
   run nightly.
7. **Prefer integers to byte strings.** Terms, times, positions and counts are
   proved over their whole range with no loop. A proof over text has a length
   bound; the ledger gives it.

## Running

```
cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup
proofs/run.sh            # what every push runs
proofs/run.sh slow       # what is too slow for that
proofs/run.sh nightly    # everything
proofs/run.sh build      # compiles them and proves nothing; scripts/preflight.sh runs it
proofs/run.sh lint       # the two tables alone; needs no Kani
```

One solver runs at a time, under a time limit and a memory limit on its process
tree: 4 GiB for the proofs of a push, 10 for those of a night. The run counts:
proofs expected, proofs run, proofs that failed on purpose. Any difference is an
error, as is a value either table does not define, a proof in the code that
`suite.tsv` lacks, or a `cover!` no input reaches.

The run prints the commit and the folder of the code it proves. Cargo gives the
crates of two worktrees the same names, so a build folder another tree has used
could hold that tree's code: the run empties it first.

To see a counterexample, run that proof alone: the command in `run.sh` with one
`--harness`, and with `-Z concrete-playback --concrete-playback=print` added.

## What is assumed

Each row of the ledger names the ones it needs.

- **A1, equal clock rates.** Monotonic clocks on different nodes run at the same
  rate. Their readings are unrelated.
- **A4, a vote is kept.** A node leads once a majority has voted for it, and a
  voter then acknowledges no leader before that one, also after a restart. That
  is openraft's to keep, and the Raft store's (R3 in `docs/CONTRACTS.md`): a voter
  that comes back without its store votes again only once a majority without it
  has made it a learner, or is one of two, and the other is in every quorum.
  `tla/lease_fencing.tla` derives from it that no earlier
  leader is acknowledged after the win. Nor do two nodes lead one term, for the
  kind of leader id that `TypeConfig` names: openraft's default lets them. The
  simulation holds every election to that.
- **A5, a voter names no less than it confirmed**, be it where its WAL ends or what
  it gave up, or says that it cannot tell. That it confirms nothing afterwards is
  for `process/settle.rs` to ensure, and `tests/settled_wal.rs` holds it to a real
  PostgreSQL. A disk that lost flushed WAL breaks this.
- **A6, a later timeline holds what an earlier one acknowledged.** The timeline
  claims are for this (`docs/STATE_MACHINE.md`, section 5).
- **A7, a true or stale attestation.** The management API takes a donor's word
  that it gave authority away only from a quorum of the donor's nodes.
- **A8, sync returns late enough.** It is committed only by a primary on the newest
  claimed timeline, once the standbys have all that it acknowledged alone
  (`hold_to_list` in `src/governor/reconciler/mod.rs`).
- **A9, a timeline is begun once and written by one primary.** Two nodes that have
  it came to it the same way, and a byte both have on it is the same byte.

## Licence

The files in `c/` contain code from PostgreSQL, under the PostgreSQL Licence in
`c/COPYRIGHT`.
