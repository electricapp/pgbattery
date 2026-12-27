//! A dump of a real `PostgreSQL` brings back what was in it.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test dump -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;

use pgbattery_core::{BackupConfig, BackupType, PgAuthMode, WalLevel};
use pgbattery_supervisor::{BackupManager, InMemory, Supervisor, SupervisorConfig};

/// An empty server that takes writes, and the backups in `dir` as it sees them.
async fn server(dir: &Path, node_id: u64, compress: bool) -> (Supervisor, BackupManager) {
    let bin = std::env::var("PGBATTERY_PG_BIN_DIR").expect("PGBATTERY_PG_BIN_DIR is not set");
    let free = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let config = SupervisorConfig {
        pg_bin_dir: bin.into(),
        pg_data_dir: dir.join(format!("node{node_id}")),
        pg_port: free.local_addr().unwrap().port(),
        pg_user: "postgres".to_string(),
        wal_level: WalLevel::Replica,
        node_id,
        pg_auth_mode: PgAuthMode::Trust,
        wal_archive_dir: None,
    };
    drop(free);
    let backups = BackupManager::new(
        BackupConfig {
            enabled: true,
            backup_dir: dir.join("backups"),
            compress,
            ..BackupConfig::default()
        },
        config.pg_bin_dir.clone(),
        config.pg_data_dir.clone(),
        config.pg_port,
        config.pg_user.clone(),
    );
    std::fs::create_dir(&config.pg_data_dir).unwrap();
    let mut server = Supervisor::new(config, Arc::new(InMemory::default()));
    server.initialize().await.unwrap();
    server.start().await.unwrap();
    server.set_readonly(false).await.unwrap();
    (server, backups)
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_dump_brings_back_what_was_there() {
    for compress in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (dumped, backups) = server(dir.path(), 1, compress).await;
        for sql in [
            "CREATE ROLE app LOGIN",
            "CREATE DATABASE app OWNER app",
            "CREATE TABLE kept (what text)",
            // A line that the dump leaves out where it creates the roles.
            "INSERT INTO kept VALUES ('a row'), ('CREATE ROLE postgres;')",
        ] {
            dumped.execute_sql(sql).await.unwrap();
        }
        let made = backups.create_backup_with_type(BackupType::Dump).await;
        let made = made.unwrap().path;
        let made = made.file_name().unwrap().to_str().unwrap();
        let databases = backups.databases().await.unwrap();

        let (empty, backups) = server(dir.path(), 2, compress).await;
        backups.restore_backup(made, None).await.unwrap();
        assert_eq!(backups.databases().await.unwrap(), databases);
        for (sql, answer) in [
            (
                "SELECT string_agg(what, ' ') FROM kept",
                "a row CREATE ROLE postgres;",
            ),
            (
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = 'app'",
                "app",
            ),
        ] {
            assert_eq!(empty.execute_sql(sql).await.unwrap().trim(), answer);
        }
    }
}
