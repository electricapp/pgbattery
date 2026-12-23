# Raft frame + store compatibility fixtures

CI gate for the Raft frame and store compatibility a rolling `upgrade --cluster`
relies on: a node on release N must talk to and open the state of release N-1.

## Layout

| Path                                   | Role                                                                              |
| -------------------------------------- | --------------------------------------------------------------------------------- |
| `manifest`                             | Pins `frame_version` and `store_schema_version` to the binary constants           |
| `supported/frames_v1.bin`              | One frame of every request type; HEAD must emit these bytes                       |
| `supported/store_schema{0,1,2}.*`      | Populated older stores, frozen; HEAD must open them and decode every record       |
| `supported/store_schema3.raft.db`      | Populated current-schema store; HEAD must open it and decode every record         |
| `supported/snapshot_state_schema1.bin` | Schema-1 `ClusterState` bytes, frozen; HEAD must decode them                      |
| `supported/log_entries_schema1.bin`    | Every schema-1 `ClusterCommand` variant, frozen; HEAD must decode them            |
| `supported/snapshot_state_schema3.bin` | Postcard bytes of a populated `ClusterState`; HEAD must re-encode identically     |
| `supported/log_entries_schema3.bin`    | Postcard bytes of every `ClusterCommand` variant; HEAD must re-encode identically |
| `unsupported_newer/`                   | Inversion artifacts HEAD **must** refuse                                          |

## Policy

- Patch/minor releases must not change frame format or store schema. The
  schema is the **record encodings**, not just the constant: postcard is
  positional, so any field change in a stored type (`ClusterState`,
  `ClusterCommand`, `LogEntry`, …) changes the bytes and trips the `.bin`
  pins. If `RAFT_RPC_FRAME_VERSION` or `STORE_SCHEMA_VERSION` drifts from
  `manifest`, or an encoding drifts from its pin, without regenerating
  fixtures, `governor::compat_fixtures` fails in CI. An intentional encoding
  change is a schema bump and keeps every older layout readable
  (`ClusterState::decode_snapshot`).
- A major may bump either version by one and must still decode the release
  before it. Frame version 0 predates the first release and is refused.
- When a real prior release exists, add its frame/store under `supported/`
  and keep HEAD able to open them (N−1). Do not delete older supported
  fixtures until they fall outside the window.

## Regenerate

After an intentional frame or schema bump:

```bash
cargo test -p pgbattery --lib governor::compat_fixtures::regenerate_raft_compat_fixtures -- --ignored --nocapture
```

Then commit the updated `manifest`, `supported/`, and `unsupported_newer/`.
