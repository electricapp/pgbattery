//! Raft wire/store compatibility fixtures.
//!
//! Committed golden bytes under `tests/fixtures/raft_compat/` are the CI gate
//! that patch/minor releases do not change frame format or store schema:
//! [`RAFT_RPC_FRAME_VERSION`] / [`STORE_SCHEMA_VERSION`] must match the
//! fixture manifest, HEAD must decode/open every `supported/` artifact, and
//! HEAD must refuse every `unsupported_newer/` artifact. The `.bin` pins commit
//! the actual postcard record encodings — the schema is the bytes, not the
//! constant.
//!
//! Regenerate after an intentional version bump:
//! `cargo test -p pgbattery --lib governor::compat_fixtures::regenerate -- --ignored --nocapture`

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "test-only module: asserts and fixture I/O"
)]

use std::fs;
use std::path::{Path, PathBuf};

use bytes::BytesMut;
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, StoredMembershipOf, VoteOf};
use openraft::raft::{AppendEntriesRequest, TransferLeaderRequest, VoteRequest};
use openraft::{BasicNode, EntryPayload, Membership};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::network::{
    RAFT_RPC_FRAME_VERSION, RpcType, SnapshotFrame, decode_rpc_frame_for_fuzz,
    encode_rpc_frame_for_fuzz,
};
use super::raft::{ClusterRequest, TypeConfig};
use super::settlement::AskSettled;
use super::state_machine::{
    ClusterCommand, ClusterState, CutoverAuthorityState, CutoverPhase, NodeId, NodeInfo, NodeRole,
    PgUpgradeState, TimelineClaim,
};
use super::storage::{
    LastAppliedState, LocalStoredMembership, LogEntry, LogEntryPayload, RedbLogStorage,
    STORE_SCHEMA_VERSION, SnapshotMeta, Vote,
};

const META_TABLE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("raft_meta");
const SCHEMA_VERSION_KEY: &str = "schema_version";

/// One node, one voter, single-entry maps throughout: postcard encodes maps in
/// iteration order, so every sample keeps collections at one element to make
/// the golden bytes deterministic.
fn sample_node(id: NodeId) -> NodeInfo {
    let addr = "127.0.0.1:5434".parse().unwrap();
    NodeInfo {
        id,
        pg_addr: addr,
        raft_addr: addr,
        mgmt_addr: addr,
        metrics_addr: addr,
        role: NodeRole::Follower,
        last_seen: 1_700_000_000,
    }
}

fn sample_state() -> ClusterState {
    ClusterState {
        nodes: std::collections::HashMap::from([(1, sample_node(1))]),
        voter_ids: std::collections::HashSet::from([1]),
        learner_ids: std::collections::HashSet::new(),
        node_lsns: std::collections::HashMap::from([(1, (4_096, 1_700_000_000))]),
        max_cluster_lsn: 4_096,
        sync_replication_active: Some(true),
        cutover: CutoverAuthorityState {
            epoch: 2,
            authority_cluster_id: Some("green".to_string()),
            phase: CutoverPhase::Transferred,
            sealed_final_lsn: Some(8_192),
            target_cluster_id: Some("green".to_string()),
            target_pg_addr: Some("172.28.1.11:5434".to_string()),
            transfer_forced: false,
            fenced_app_roles: vec!["app".to_string()],
            cluster_id: Some("green".to_string()),
        },
        pg_upgrade: PgUpgradeState {
            frozen: false,
            awaiting_rejoin: vec![2],
        },
        applied_index: Some(42),
        feature_level: 2,
        voter_intent: vec![2],
        lineage: None,
        primary_term: Some(3),
        timeline_claim: Some(TimelineClaim {
            term: 3,
            timeline: 4,
        }),
        async_through: 2,
    }
}

/// One entry per `ClusterCommand` variant, plus `Blank` and `Membership`
/// payloads — the full postcard surface a `raft.db` log can contain.
fn sample_log_entries() -> Vec<LogEntry> {
    let payloads = sample_payloads().into_iter();
    (1..)
        .zip(payloads)
        .map(|(index, payload)| LogEntry {
            index,
            term: 1,
            payload,
        })
        .collect()
}

fn sample_payloads() -> Vec<LogEntryPayload> {
    vec![
        LogEntryPayload::Blank,
        LogEntryPayload::Membership(sample_membership()),
        LogEntryPayload::Normal(ClusterCommand::AddNode(sample_node(2))),
        LogEntryPayload::Normal(ClusterCommand::RemoveNode(2)),
        LogEntryPayload::Normal(ClusterCommand::UpdateNode {
            id: 1,
            role: NodeRole::Follower,
        }),
        LogEntryPayload::Normal(ClusterCommand::UpdateLsn {
            node_id: 1,
            lsn_bytes: 4_096,
            timestamp: 1_700_000_000,
        }),
        LogEntryPayload::Normal(ClusterCommand::SetSyncMode { active: true }),
        LogEntryPayload::Normal(ClusterCommand::CutoverArmed {
            target_cluster_id: "green".to_string(),
            local_cluster_id: "blue".to_string(),
        }),
        LogEntryPayload::Normal(ClusterCommand::CutoverSeal { final_lsn: 8_192 }),
        LogEntryPayload::Normal(ClusterCommand::PgUpgradeFreeze { standbys: vec![2] }),
        LogEntryPayload::Normal(ClusterCommand::CutoverDrainObserved),
        LogEntryPayload::Normal(ClusterCommand::CutoverTransfer {
            target_cluster_id: "green".to_string(),
            target_pg_addr: "172.28.1.11:5434".to_string(),
            forced: false,
        }),
        LogEntryPayload::Normal(ClusterCommand::CutoverAbortUnseal {
            local_cluster_id: "blue".to_string(),
        }),
        LogEntryPayload::Normal(ClusterCommand::CutoverAuthorityReceived {
            epoch: 2,
            from_cluster_id: "blue".to_string(),
            local_cluster_id: "green".to_string(),
        }),
        LogEntryPayload::Normal(ClusterCommand::SetFeatureLevel { level: 1 }),
        LogEntryPayload::Normal(ClusterCommand::CutoverSealing {
            app_roles: vec!["app".to_string()],
        }),
        LogEntryPayload::Normal(ClusterCommand::PgUpgradeServe {
            lineage: Some(9_000),
        }),
        LogEntryPayload::Normal(ClusterCommand::SetLineage {
            system_identifier: 7_000,
        }),
        LogEntryPayload::Normal(ClusterCommand::PgUpgradeRejoined { node_id: 2 }),
        LogEntryPayload::Normal(ClusterCommand::PgUpgradeAbort),
        LogEntryPayload::Normal(ClusterCommand::IntendVoter { node_id: 2 }),
        LogEntryPayload::Normal(ClusterCommand::NameCluster {
            cluster_id: "green".to_string(),
            awaits_authority_from: Some("blue".to_string()),
        }),
        LogEntryPayload::Normal(ClusterCommand::PrimaryOpened { term: 3 }),
        LogEntryPayload::Normal(ClusterCommand::ClaimTimeline {
            term: 3,
            timeline: 4,
        }),
    ]
}

fn sample_membership() -> LocalStoredMembership {
    LocalStoredMembership {
        log_id_index: Some(1),
        log_id_term: Some(1),
        configs: vec![vec![1]],
        nodes: vec![(1, "127.0.0.1:7000".to_string())],
    }
}

fn sample_snapshot_meta() -> SnapshotMeta {
    SnapshotMeta {
        last_applied: LastAppliedState {
            last_applied_term: Some(1),
            last_applied_index: Some(1),
        },
        membership: sample_membership(),
    }
}

/// A frame one version past this binary's, and a store stamped one schema
/// past it: HEAD must refuse both.
fn write_unsupported_newer(root: &Path) {
    let mut newer_frame = BytesMut::new();
    encode_rpc_frame_for_fuzz(
        &mut newer_frame,
        RpcType::Vote as u8,
        0xc0ff_ee00,
        b"too-new",
    )
    .expect("encode base");
    newer_frame[4] = RAFT_RPC_FRAME_VERSION.saturating_add(1);
    fs::write(
        root.join("unsupported_newer/frame_v_next.bin"),
        &newer_frame,
    )
    .unwrap();

    let newer_store = root.join("unsupported_newer/store_schema_next.raft.db");
    drop(fs::remove_file(&newer_store));
    let storage = RedbLogStorage::new(&newer_store).expect("create store for schema bump");
    let write = storage.database().begin_write().expect("begin write");
    {
        let mut meta = write.open_table(META_TABLE).expect("meta");
        let bytes = (STORE_SCHEMA_VERSION + 1).to_le_bytes();
        meta.insert(SCHEMA_VERSION_KEY, bytes.as_slice())
            .expect("insert newer schema");
    }
    write.commit().expect("commit");
}

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/raft_compat")
}

fn read_u32_text(path: &Path) -> u32 {
    let text = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    text.trim()
        .parse::<u32>()
        .unwrap_or_else(|e| panic!("{}: not a u32 ({e}): {text:?}", path.display()))
}

fn parse_manifest(text: &str) -> (u8, u32, &str) {
    let mut frame = None;
    let mut schema = None;
    let mut pkg = None;
    for raw in text.lines() {
        let line = raw.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            panic!("manifest: bad line {raw:?}");
        };
        match k.trim() {
            "frame_version" => frame = Some(v.trim().parse::<u8>().expect("frame_version")),
            "store_schema_version" => {
                schema = Some(v.trim().parse::<u32>().expect("store_schema_version"));
            }
            "package_version" => pkg = Some(v.trim()),
            other => panic!("manifest: unknown key {other:?}"),
        }
    }
    (
        frame.expect("manifest missing frame_version"),
        schema.expect("manifest missing store_schema_version"),
        pkg.expect("manifest missing package_version"),
    )
}

/// Write golden fixtures used by the always-on compat tests.
///
/// Not run in CI — operators (and agents) run it when bumping frame/schema.
#[test]
#[ignore = "run explicitly to regenerate tests/fixtures/raft_compat"]
fn regenerate_raft_compat_fixtures() {
    let root = fixture_root();
    fs::create_dir_all(root.join("supported")).unwrap();
    fs::create_dir_all(root.join("unsupported_newer")).unwrap();

    fs::write(root.join("supported/frames_v1.bin"), sample_frames()).unwrap();

    // Supported: a populated current-schema store written through the real
    // storage API. HEAD must open it and decode every record.
    let current_path = root.join(format!(
        "supported/store_schema{STORE_SCHEMA_VERSION}.raft.db"
    ));
    drop(fs::remove_file(&current_path));
    {
        let storage = RedbLogStorage::new(&current_path).expect("create current-schema store");
        storage
            .save_vote(&Vote {
                term: 3,
                voted_for: Some(1),
                committed: true,
            })
            .expect("vote");
        storage
            .append_entries(&sample_log_entries())
            .expect("entries");
        let data = postcard::to_allocvec(&sample_state()).expect("encode state");
        storage
            .save_snapshot(&sample_snapshot_meta(), &data)
            .expect("snapshot");
        drop(storage);
    }

    // Golden postcard pins: the actual record encodings, not just header
    // bytes. Any field addition/removal/reorder in `ClusterState`,
    // `ClusterCommand`, or `LogEntry` turns these red — which is a store
    // schema change and needs a bump.
    let state = postcard::to_allocvec(&sample_state()).unwrap();
    let log = postcard::to_allocvec(&sample_log_entries()).unwrap();
    for (name, bytes) in [("snapshot_state", state), ("log_entries", log)] {
        let name = format!("supported/{name}_schema{STORE_SCHEMA_VERSION}.bin");
        fs::write(root.join(name), bytes).unwrap();
    }

    write_unsupported_newer(&root);

    let manifest = format!(
        "# Raft frame + redb store compatibility pin.\n\
         # Patch/minor releases must not change these values. Bumping either\n\
         # requires updating supported/.\n\
         frame_version={RAFT_RPC_FRAME_VERSION}\n\
         store_schema_version={STORE_SCHEMA_VERSION}\n\
         package_version={}\n",
        env!("CARGO_PKG_VERSION")
    );
    fs::write(root.join("manifest"), manifest).unwrap();

    // Pin files recording the unsupported versions (for human inspection).
    fs::write(
        root.join("unsupported_newer/frame_version"),
        format!("{}\n", u32::from(RAFT_RPC_FRAME_VERSION.saturating_add(1))),
    )
    .unwrap();
    fs::write(
        root.join("unsupported_newer/store_schema_version"),
        format!("{}\n", STORE_SCHEMA_VERSION + 1),
    )
    .unwrap();

    eprintln!("wrote raft compat fixtures under {}", root.display());
}

#[test]
fn manifest_pins_match_binary_constants() {
    let text = fs::read_to_string(fixture_root().join("manifest")).expect(
        "tests/fixtures/raft_compat/manifest missing — run \
         regenerate_raft_compat_fixtures --ignored",
    );
    let (frame, schema, _pkg) = parse_manifest(&text);
    assert_eq!(
        frame, RAFT_RPC_FRAME_VERSION,
        "frame_version in manifest drifted from RAFT_RPC_FRAME_VERSION — \
         patch/minor must not change the wire format; if this is an intentional \
         major bump, regenerate fixtures and keep the previous release decodable"
    );
    assert_eq!(
        schema, STORE_SCHEMA_VERSION,
        "store_schema_version in manifest drifted from STORE_SCHEMA_VERSION — \
         patch/minor must not change the store schema; if this is an intentional \
         major bump, regenerate fixtures"
    );
}

/// One frame of every request a peer sends, as this binary encodes it.
fn sample_frames() -> BytesMut {
    let log_id = |index| LogIdOf::<TypeConfig>::new(3.into(), index);
    let leader = VoteOf::<TypeConfig>::new_committed(3, 1);
    let vote = postcard::to_allocvec(&VoteRequest::<TypeConfig> {
        vote: VoteOf::<TypeConfig>::new(4, 2),
        last_log_id: Some(log_id(9)),
        leadership_transfer_from: Some(leader),
    })
    .unwrap();
    let membership = Membership::new(
        vec![[1, 2].into()],
        std::collections::BTreeMap::from([
            (1, BasicNode::new("10.0.0.1:7001")),
            (2, BasicNode::new("10.0.0.2:7001")),
        ]),
    )
    .unwrap();
    let append = postcard::to_allocvec(&AppendEntriesRequest::<TypeConfig> {
        vote: leader,
        prev_log_id: Some(log_id(9)),
        entries: vec![
            EntryOf::<TypeConfig> {
                log_id: log_id(10),
                payload: EntryPayload::Normal(ClusterRequest {
                    command: ClusterCommand::SetSyncMode { active: true },
                }),
            },
            EntryOf::<TypeConfig> {
                log_id: log_id(11),
                payload: EntryPayload::Membership(membership.clone()),
            },
        ],
        leader_commit: Some(log_id(9)),
    })
    .unwrap();
    let snapshot = postcard::to_allocvec(&SnapshotFrame {
        vote: leader,
        meta: SnapshotMetaOf::<TypeConfig> {
            last_log_id: Some(log_id(9)),
            last_membership: StoredMembershipOf::<TypeConfig>::new(Some(log_id(1)), membership),
        },
        data: vec![1, 2, 3],
    })
    .unwrap();
    let transfer = postcard::to_allocvec(&TransferLeaderRequest::<TypeConfig>::new(
        leader,
        2,
        Some(log_id(11)),
    ))
    .unwrap();
    let ask_settled = postcard::to_allocvec(&AskSettled {
        term: 3,
        cleared: true,
    })
    .unwrap();

    let mut frames = BytesMut::new();
    for (rpc, body) in [
        (RpcType::Vote, &vote),
        (RpcType::PreVote, &vote),
        (RpcType::AppendEntries, &append),
        (RpcType::InstallSnapshot, &snapshot),
        (RpcType::TransferLeader, &transfer),
        (RpcType::AskSettled, &ask_settled),
    ] {
        encode_rpc_frame_for_fuzz(&mut frames, rpc as u8, 0xdead_beef, body).unwrap();
    }
    frames
}

/// A body whose bytes move is a frame version bump: postcard is positional, so
/// a peer would read a different vote, not an error.
#[test]
fn every_request_frame_keeps_its_committed_bytes() {
    let committed = fs::read(fixture_root().join("supported/frames_v1.bin"))
        .expect("frame fixture missing — run regenerate_raft_compat_fixtures --ignored");
    assert_eq!(committed.get(4), Some(&RAFT_RPC_FRAME_VERSION));
    assert_eq!(sample_frames(), committed);

    let mut buf = BytesMut::from(committed.as_slice());
    let mut decoded = 0;
    while decode_rpc_frame_for_fuzz(&mut buf).unwrap().is_some() {
        decoded += 1;
    }
    assert_eq!((decoded, buf.len()), (6, 0));
}

/// Open a golden store on a scratch copy (opening writes) and return the live
/// handle.
fn open_golden_copy(name: &str) -> (tempfile::TempDir, RedbLogStorage) {
    let src = fixture_root().join(name);
    assert!(
        src.is_file(),
        "{name} missing — run regenerate_raft_compat_fixtures --ignored"
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft.db");
    fs::copy(&src, &path).unwrap();
    let storage = RedbLogStorage::new(&path).expect("supported store must open");
    (dir, storage)
}

fn assert_stamped_current(storage: &RedbLogStorage) {
    let read = storage.database().begin_read().unwrap();
    let meta = read.open_table(META_TABLE).unwrap();
    let value = meta
        .get(SCHEMA_VERSION_KEY)
        .unwrap()
        .expect("schema_version key after open");
    let raw: [u8; 4] = value.value().try_into().expect("schema version is u32 le");
    assert_eq!(u32::from_le_bytes(raw), STORE_SCHEMA_VERSION);
}

/// The current-schema golden must open and every record — vote, all command
/// variants, snapshot — must decode.
#[test]
fn supported_current_store_opens_and_decodes() {
    let (_dir, storage) = open_golden_copy(&format!(
        "supported/store_schema{STORE_SCHEMA_VERSION}.raft.db"
    ));
    assert_stamped_current(&storage);

    let vote = storage.load_vote().expect("vote must decode");
    assert_eq!(vote.term, 3);

    let expected = sample_log_entries();
    let entries = storage
        .get_entries(1, expected.len() as u64 + 1)
        .expect("log entries must decode");
    assert_eq!(entries.len(), expected.len());

    let data = storage
        .load_snapshot_verified()
        .expect("snapshot digest must verify")
        .expect("snapshot present");
    let state: ClusterState =
        postcard::from_bytes(&data).expect("snapshot must decode as current ClusterState");
    assert_eq!(state.cutover.epoch, 2);
    assert_eq!(state.cutover.phase, CutoverPhase::Transferred);
    assert_eq!(state.pg_upgrade.awaiting_rejoin, vec![2]);
    assert_eq!(state.timeline_claim.map(|c| c.timeline), Some(4));
}

/// The committed snapshot bytes ARE the store schema: any field change in
/// `ClusterState` (or anything it contains) changes this encoding and must
/// come with a `STORE_SCHEMA_VERSION` bump.
#[test]
fn snapshot_state_golden_pins_current_encoding() {
    let bytes = fs::read(fixture_root().join(format!(
        "supported/snapshot_state_schema{STORE_SCHEMA_VERSION}.bin"
    )))
    .expect("snapshot golden missing — run regenerate_raft_compat_fixtures --ignored");
    let decoded: ClusterState =
        postcard::from_bytes(&bytes).expect("golden must decode as current ClusterState");
    assert_eq!(decoded.cutover.epoch, 2);
    assert_eq!(
        postcard::to_allocvec(&sample_state()).unwrap(),
        bytes,
        "ClusterState postcard encoding drifted from the committed golden — \
         this is a store schema change: bump STORE_SCHEMA_VERSION, then \
         regenerate fixtures"
    );
}

/// Same pin for the log surface: every `ClusterCommand` variant and every
/// `LogEntryPayload` shape.
#[test]
fn log_entries_golden_pins_current_encoding() {
    let bytes = fs::read(fixture_root().join(format!(
        "supported/log_entries_schema{STORE_SCHEMA_VERSION}.bin"
    )))
    .expect("log entries golden missing — run regenerate_raft_compat_fixtures --ignored");
    let decoded: Vec<LogEntry> =
        postcard::from_bytes(&bytes).expect("golden must decode as current LogEntry list");
    assert_eq!(decoded.len(), sample_log_entries().len());
    assert_eq!(
        postcard::to_allocvec(&sample_log_entries()).unwrap(),
        bytes,
        "LogEntry/ClusterCommand postcard encoding drifted from the committed \
         golden — this is a store schema change: bump STORE_SCHEMA_VERSION, \
         then regenerate fixtures"
    );
}

#[test]
fn unsupported_newer_frame_fixture_is_refused() {
    let bytes = fs::read(fixture_root().join("unsupported_newer/frame_v_next.bin"))
        .expect("newer frame fixture missing — run regenerate_raft_compat_fixtures --ignored");
    let expected = read_u32_text(&fixture_root().join("unsupported_newer/frame_version")) as u8;
    assert_eq!(bytes.get(4).copied(), Some(expected));
    assert!(
        !super::network::raft_rpc_frame_version_accepted(expected),
        "fixture version {expected} must fall outside this binary's accept window"
    );

    let mut buf = BytesMut::from(bytes.as_slice());
    let err = decode_rpc_frame_for_fuzz(&mut buf).expect_err("newer frame must be refused");
    assert!(
        err.to_string().contains("not accepted"),
        "unexpected error: {err}"
    );
    assert_eq!(&buf[..], bytes.as_slice(), "refusal must not consume bytes");
}

#[test]
fn unsupported_newer_store_fixture_is_refused() {
    let src = fixture_root().join("unsupported_newer/store_schema_next.raft.db");
    assert!(
        src.is_file(),
        "newer store fixture missing — run regenerate_raft_compat_fixtures --ignored"
    );
    let expected = read_u32_text(&fixture_root().join("unsupported_newer/store_schema_version"));
    assert!(expected > STORE_SCHEMA_VERSION);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft.db");
    fs::copy(&src, &path).unwrap();

    let err = RedbLogStorage::new(&path).expect_err("newer schema must refuse to open");
    let msg = err.to_string();
    assert!(
        msg.contains("not the one this binary reads"),
        "unexpected error: {msg}"
    );
}

/// Version 0's bodies would decode as something else, so it is refused with
/// every version not yet spoken.
#[test]
fn only_versions_this_binary_can_decode_are_accepted() {
    for version in 0..=u8::MAX {
        let mut buf = BytesMut::new();
        encode_rpc_frame_for_fuzz(&mut buf, RpcType::Vote as u8, 1, b"").unwrap();
        buf[4] = version;
        assert_eq!(
            decode_rpc_frame_for_fuzz(&mut buf).is_ok(),
            version == 1,
            "version {version}"
        );
    }
}
