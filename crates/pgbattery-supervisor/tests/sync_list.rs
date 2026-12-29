//! When commits wait for the sync list, against a real `PostgreSQL`: once its
//! checkpointer has read that there is one, and not when it is installed.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test sync_list -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod ports;

use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use pgbattery_core::{PgAuthMode, WalLevel};
use pgbattery_supervisor::{
    CommitsWait, Deposal, FollowTerms, InMemory, LineageTerm, NO_STANDBY, SettledWal, Supervisor,
    SupervisorConfig,
};

const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
};

/// No standby exists, so a commit that heeds either never returns.
const LIST: &str = "FIRST 1 (pgbattery_node_2, pgbattery_node_3)";
const NEXT_LIST: &str = "FIRST 1 (pgbattery_node_2)";

/// A node without a database, and where its server will listen.
fn node(dir: &tempfile::TempDir, node_id: u64) -> (Supervisor, SocketAddr) {
    let bin = std::env::var("PGBATTERY_PG_BIN_DIR").expect("PGBATTERY_PG_BIN_DIR is not set");
    let address = SocketAddr::from(([127, 0, 0, 1], ports::for_a_server()));
    let config = SupervisorConfig {
        pg_bin_dir: bin.into(),
        pg_data_dir: dir.path().join(format!("node{node_id}")),
        pg_port: address.port(),
        pg_user: "postgres".to_string(),
        wal_level: WalLevel::Replica,
        node_id,
        pg_auth_mode: PgAuthMode::Trust,
        wal_archive_dir: None,
    };
    std::fs::create_dir(&config.pg_data_dir).unwrap();
    let node = Supervisor::new(config, Arc::new(InMemory::default()));
    (node, address)
}

/// A primary as it starts: writes are fenced and it has no list.
async fn fenced_primary(dir: &tempfile::TempDir) -> Supervisor {
    let (mut primary, _) = node(dir, 1);
    primary.initialize().await.unwrap();
    primary.start().await.unwrap();
    primary
}

/// Stop the checkpointer or let it go on. One that is stopped is one in the
/// middle of a long checkpoint: neither reads the configuration.
async fn checkpointer(primary: &Supervisor, signal: &str) {
    let pid = "SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'";
    let pid = primary.execute_sql(pid).await.unwrap();
    let sent = Command::new("sh")
        .args(["-c", &format!("kill -{signal} {}", pid.trim())])
        .status();
    assert!(sent.unwrap().success());
}

/// Whether a client that creates `table` is told so, though no standby has it.
/// The name is new each time: a commit still waiting holds a lock on its own.
async fn acknowledges_alone(primary: &Supervisor, table: &str) -> bool {
    let create = format!("CREATE TABLE {table} ()");
    let write = ["SET TRANSACTION READ WRITE", &create];
    let told = async { drop(primary.execute_transaction(&write).await.unwrap()) };
    let told = tokio::time::timeout(Duration::from_secs(1), told).await;
    told.is_ok()
}

async fn until_shown(primary: &Supervisor, list: &str) -> CommitsWait {
    for _ in 0..200 {
        if let Some(shown) = primary.commits_wait_for(list, None).await.unwrap() {
            return shown;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    unreachable!("the checkpointer has read {list}, and commits do not wait");
}

/// A connection by the name of a standby shows no position before it has reported
/// one. A base backup never does.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_that_has_reported_nothing_is_not_level() {
    let dir = tempfile::tempdir().unwrap();
    let (mut primary, address) = node(&dir, 1);
    primary.initialize().await.unwrap();
    primary.start().await.unwrap();
    let mut connected = Command::new(
        std::path::PathBuf::from(std::env::var("PGBATTERY_PG_BIN_DIR").unwrap())
            .join("pg_basebackup"),
    )
    .env("PGAPPNAME", "pgbattery_node_2_on_1")
    .args(["-h", "127.0.0.1", "-U", "postgres", "--max-rate=32", "-p"])
    .arg(address.port().to_string())
    .arg("-D")
    .arg(dir.path().join("copy"))
    .spawn()
    .unwrap();
    let silent = "SELECT count(*) FROM pg_stat_replication \
                  WHERE application_name = 'pgbattery_node_2_on_1' AND flush_lsn IS NULL";
    while primary.execute_sql(silent).await.unwrap().trim() == "0" {
        assert!(connected.try_wait().unwrap().is_none(), "it did not stay");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let trails = primary.fence_session().standby_trails(2).await.unwrap();
    assert_eq!(trails, None);
    connected.kill().unwrap();
    connected.wait().unwrap();
    primary.stop().await.unwrap();
}

async fn sessions_left_waiting(primary: &Supervisor) -> String {
    let waiting = "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'";
    primary.execute_sql(waiting).await.unwrap()
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn commits_wait_for_a_list_once_the_checkpointer_has_read_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut primary = fenced_primary(&dir).await;

    checkpointer(&primary, "STOP").await;
    let shown = primary.commits_wait_for(LIST, None).await.unwrap();
    let live = primary.get_sync_standby_names().await.unwrap();
    assert_eq!(
        live,
        "FIRST 1 (pgbattery_node_2_on_1, pgbattery_node_3_on_1)"
    );
    let alone = acknowledges_alone(&primary, "early").await;
    assert!(alone, "the fault did not bite");
    assert_eq!(shown, None, "took the list for its effect");

    checkpointer(&primary, "CONT").await;
    until_shown(&primary, LIST).await;
    assert_eq!(sessions_left_waiting(&primary).await, "0");
    assert!(!acknowledges_alone(&primary, "late").await);
    primary.stop().await.unwrap();
}

/// It led without a list, and a new leader asks where its WAL ends. The list
/// that names nobody is in place, and a commit is acknowledged past that end.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_former_primary_confirms_nothing_past_its_answer_once_commits_wait() {
    let dir = tempfile::tempdir().unwrap();
    let mut primary = fenced_primary(&dir).await;
    let new_leader = SocketAddr::from(([127, 0, 0, 1], 1));

    checkpointer(&primary, "STOP").await;
    let shown = primary.commits_wait_for(NO_STANDBY, None).await.unwrap();
    assert_eq!(shown, None, "took the list for its effect");
    let SettledWal::Ends(answered) = primary.settled_wal(new_leader).await.unwrap() else {
        unreachable!("no standby counts, and the list says so");
    };
    assert!(acknowledges_alone(&primary, "lost").await, "no fault");
    assert!(primary.wal_end().await.unwrap().unwrap() > answered);

    checkpointer(&primary, "CONT").await;
    until_shown(&primary, NO_STANDBY).await;
    assert!(!acknowledges_alone(&primary, "kept").await);
    primary.stop().await.unwrap();
}

/// The other way it is as slow, and a list that follows too soon would be
/// undone by the empty one.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn no_list_follows_an_empty_one_the_checkpointer_has_yet_to_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut primary = fenced_primary(&dir).await;
    let shown = until_shown(&primary, LIST).await;

    checkpointer(&primary, "STOP").await;
    primary.set_sync_standby_names("").await.unwrap();
    for _ in 0..3 {
        let again = primary.commits_wait_for(LIST, Some(shown.clone())).await;
        assert_eq!(again.unwrap(), None);
        assert_eq!(primary.get_sync_standby_names().await.unwrap(), "");
        assert_eq!(sessions_left_waiting(&primary).await, "0");
    }

    checkpointer(&primary, "CONT").await;
    let again = until_shown(&primary, LIST).await;
    assert!(again.alone_until > shown.alone_until);
    primary.stop().await.unwrap();
}

/// With no checkpointer to help, commits go on waiting from one list to the
/// next, and one that names nobody is a list.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn commits_wait_through_a_change_of_lists() {
    let dir = tempfile::tempdir().unwrap();
    let mut primary = fenced_primary(&dir).await;
    until_shown(&primary, NO_STANDBY).await;

    checkpointer(&primary, "STOP").await;
    let mut shown = None;
    let lists = [
        (LIST, "a"),
        (NEXT_LIST, "b"),
        (NO_STANDBY, "c"),
        (LIST, "d"),
    ];
    for (list, table) in lists {
        shown = primary.commits_wait_for(list, shown).await.unwrap();
        assert!(shown.is_some(), "{list}");
        assert!(!acknowledges_alone(&primary, table).await, "{list}");
    }
    checkpointer(&primary, "CONT").await;
    primary.stop().await.unwrap();
}

/// A failover would otherwise last as long as the checkpoint in which it finds
/// the new primary.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_promotion_waits_for_no_checkpointer() {
    let dir = tempfile::tempdir().unwrap();
    let (mut primary, address) = node(&dir, 1);
    primary.initialize().await.unwrap();
    primary.start().await.unwrap();
    primary.set_readonly(false).await.unwrap();
    primary.create_replication_slot(2).await.unwrap();
    let (mut standby, _) = node(&dir, 2);
    let stays = Deposal::never();
    standby.demote(address, TERMS, stays).await.unwrap();

    checkpointer(&standby, "STOP").await;
    standby.take_wal_only_from(None).await.unwrap();
    standby.promote(LIST).await.unwrap();
    let shown = standby.commits_wait_for(LIST, None).await.unwrap();
    checkpointer(&standby, "CONT").await;
    assert!(shown.is_some());
    standby.stop().await.unwrap();
    primary.stop().await.unwrap();
}

/// What was shown of one server is not taken for the next.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn every_server_is_asked_about_its_own_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut primary = fenced_primary(&dir).await;
    let first = until_shown(&primary, LIST).await;
    let kept = primary.commits_wait_for(LIST, Some(first.clone())).await;
    assert_eq!(kept.unwrap(), Some(first.clone()));

    primary.stop().await.unwrap();
    primary.start().await.unwrap();
    let next = primary.commits_wait_for(LIST, Some(first.clone())).await;
    let next = next.unwrap().expect("commits wait from the first one on");
    assert_ne!(next.server, first.server);
    assert!(next.alone_until > first.alone_until);
    primary.stop().await.unwrap();
}
