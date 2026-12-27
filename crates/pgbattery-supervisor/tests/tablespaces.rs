//! Cloning a database that has files outside of its data directory, with a real
//! `PostgreSQL`.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test tablespaces -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pgbattery_core::{PgAuthMode, WalLevel};
use pgbattery_supervisor::{
    Deposal, FollowTerms, InMemory, LineageTerm, Supervisor, SupervisorConfig,
};

const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
    in_place: false,
};

fn config(dir: &Path, node_id: u64) -> SupervisorConfig {
    let port = TcpListener::bind(("127.0.0.1", 0))
        .and_then(|free| free.local_addr())
        .unwrap()
        .port();
    let pg_data_dir = dir.join(format!("node{node_id}"));
    std::fs::create_dir(&pg_data_dir).unwrap();
    SupervisorConfig {
        pg_bin_dir: std::env::var("PGBATTERY_PG_BIN_DIR")
            .expect("PGBATTERY_PG_BIN_DIR is not set")
            .into(),
        pg_data_dir,
        pg_port: port,
        pg_user: "postgres".to_string(),
        wal_level: WalLevel::Replica,
        node_id,
        pg_auth_mode: PgAuthMode::Trust,
        wal_archive_dir: None,
    }
}

async fn insert(server: &Supervisor, ids: std::ops::Range<u32>) {
    for id in ids {
        let insert = format!("INSERT INTO t VALUES ({id})");
        server.execute_sql(&insert).await.unwrap();
    }
}

/// Have `node` follow the server of `leader`, pass after pass as the reconciler
/// does, until it has all that this one has.
async fn follow(node: &mut Supervisor, leader: &Supervisor, at: SocketAddr) {
    let started = Instant::now();
    let level = "SELECT count(*) FROM pg_stat_replication \
                 WHERE state = 'streaming' AND replay_lsn >= pg_current_wal_lsn()";
    while leader.execute_sql(level).await.unwrap().trim() != "1" {
        assert!(started.elapsed() < Duration::from_secs(60), "never follows");
        let follows = node.demote(at, TERMS, Deposal::never());
        follows.await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The rows of `t`, and the file they are in, which has to be there.
async fn table(server: &Supervisor, data: &Path) -> (String, PathBuf) {
    let rows = server.execute_sql("SELECT count(*) FROM t").await.unwrap();
    let file = "SELECT pg_relation_filepath('t')";
    let file = data.join(server.execute_sql(file).await.unwrap().trim());
    (
        rows.trim().to_string(),
        std::fs::canonicalize(file).unwrap(),
    )
}

/// Both nodes are on one host, where the leader names a place for the tablespace
/// that its own files are in: the clone may not touch those. Then the leader is
/// itself cloned, from a node that has the tablespace somewhere else.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_node_is_cloned_with_its_tablespaces() {
    let dir = tempfile::tempdir().unwrap();
    let space = dir.path().join("space");
    std::fs::create_dir(&space).unwrap();
    let [first, second] = [config(dir.path(), 1), config(dir.path(), 2)];
    let new =
        |config: &SupervisorConfig| Supervisor::new(config.clone(), Arc::new(InMemory::default()));
    let at = |config: &SupervisorConfig| SocketAddr::from(([127, 0, 0, 1], config.pg_port));

    let mut leader = new(&first);
    leader.initialize().await.unwrap();
    leader.start().await.unwrap();
    leader.set_readonly(false).await.unwrap();
    for sql in [
        &format!("CREATE TABLESPACE s LOCATION '{}'", space.display()),
        "CREATE TABLE t (id int) TABLESPACE s",
        "CHECKPOINT",
    ] {
        leader.execute_sql(sql).await.unwrap();
    }
    leader.create_replication_slot(2).await.unwrap();
    insert(&leader, 0..3).await;
    let mut successor = new(&second);
    follow(&mut successor, &leader, at(&first)).await;
    let (rows, theirs) = table(&successor, &second.pg_data_dir).await;
    let (_, file) = table(&leader, &first.pg_data_dir).await;
    assert_eq!(rows, "3");
    assert_ne!(file, theirs);

    successor.promote("").await.unwrap();
    insert(&leader, 100..103).await;
    let crashed = Command::new(first.pg_bin_dir.join("pg_ctl"))
        .args(["stop", "-m", "immediate", "-D"])
        .arg(&first.pg_data_dir)
        .status()
        .unwrap();
    assert!(crashed.success());
    drop(leader);
    successor.set_readonly(false).await.unwrap();
    successor.create_replication_slot(1).await.unwrap();
    insert(&successor, 3..6).await;

    let mut node = new(&first);
    node.start().await.unwrap();
    follow(&mut node, &successor, at(&second)).await;
    let (rows, ours) = table(&node, &first.pg_data_dir).await;
    assert_eq!(rows, "6");
    let place = std::fs::canonicalize(&space).unwrap();
    assert_eq!(
        ours.strip_prefix(&place).unwrap().components().count(),
        3,
        "{} is not in the place of the old one",
        ours.display()
    );
    // Of what is in that place, the successor has its own files still, and no
    // directory of a clone is left.
    let (rows, still) = table(&successor, &second.pg_data_dir).await;
    assert_eq!((rows.as_str(), still), ("6", theirs));
    assert_eq!(std::fs::read_dir(&place).unwrap().count(), 2);
    node.stop().await.unwrap();
    successor.stop().await.unwrap();
}
