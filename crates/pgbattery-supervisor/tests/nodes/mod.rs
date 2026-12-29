//! Nodes with a real `PostgreSQL` each, without the cluster around them. They
//! log in with passwords, from the file that `PGPASSFILE` names.

use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use pgbattery_core::{PgAuthMode, WalLevel};
use pgbattery_supervisor::{
    Deposal, FollowTerms, InMemory, LineageTerm, Supervisor, SupervisorConfig,
};

use super::ports;

/// Ends a hang. Nothing here is judged by how long it takes.
const PATIENCE: Duration = Duration::from_secs(60);

pub(super) const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
};

/// The superuser's, on every node. The colon and the backslash are escaped in a
/// password file.
pub(super) const PASSWORD: &str = r"a:pass\word";

/// Have pgbattery and every program it starts find `password`.
pub(super) fn know(password: &str) {
    let path = std::env::var("PGPASSFILE").expect("PGPASSFILE is not set");
    let mut file = std::fs::OpenOptions::new();
    let file = file.write(true).create(true).truncate(true).mode(0o600);
    let password = password.replace('\\', r"\\").replace(':', r"\:");
    writeln!(file.open(path).unwrap(), "*:*:*:postgres:{password}").unwrap();
}

/// Asked of a primary: `node`, by a name that says where it was placed, has all
/// it wrote.
pub(super) fn has_all(node: u64) -> String {
    format!(
        "SELECT count(*) = 1 FROM pg_stat_replication WHERE state = 'streaming' \
         AND application_name LIKE 'pgbattery_node_{node}_on_%' \
         AND replay_lsn >= pg_current_wal_lsn()"
    )
}

/// A supervisor of its own, with a session of its own if a server runs there.
pub(super) fn supervisor(config: &SupervisorConfig) -> Supervisor {
    Supervisor::new(config.clone(), Arc::new(InMemory::default()))
}

pub(super) struct Node {
    pub(super) server: Supervisor,
    pub(super) config: SupervisorConfig,
}

impl Node {
    pub(super) fn under(pg_auth_mode: PgAuthMode, dir: &Path, node_id: u64) -> Self {
        know(PASSWORD);
        let pg_data_dir = dir.join(format!("node{node_id}"));
        std::fs::create_dir(&pg_data_dir).unwrap();
        let bin = std::env::var("PGBATTERY_PG_BIN_DIR").expect("PGBATTERY_PG_BIN_DIR is not set");
        let config = SupervisorConfig {
            pg_bin_dir: bin.into(),
            pg_data_dir,
            pg_port: ports::for_a_server(),
            pg_user: "postgres".to_string(),
            wal_level: WalLevel::Replica,
            node_id,
            pg_auth_mode,
            wal_archive_dir: None,
        };
        let server = supervisor(&config);
        Self { server, config }
    }

    pub(super) fn address(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.config.pg_port))
    }

    pub(super) async fn run(&self, sql: &str) -> String {
        let answer = self.server.execute_sql(sql).await.unwrap();
        answer.trim().to_owned()
    }

    /// Polls `probe` until it answers true.
    pub(super) async fn until(&self, probe: &str) {
        let holds = async {
            while self.run(probe).await != "t" {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let held = tokio::time::timeout(PATIENCE, holds).await;
        assert!(held.is_ok(), "never {probe}");
    }

    /// Told to follow `leader` pass after pass, until it has all of that.
    pub(super) async fn follows(&mut self, leader: &Self) {
        let streams = has_all(self.config.node_id);
        let follows = async {
            while leader.run(&streams).await != "t" {
                let pass = self
                    .server
                    .demote(leader.address(), TERMS, Deposal::never());
                pass.await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let followed = tokio::time::timeout(PATIENCE, follows).await;
        followed.expect("never follows");
    }

    /// The server dies as with its host.
    pub(super) fn dies(&mut self) {
        let stopped = Command::new(self.config.pg_bin_dir.join("pg_ctl"))
            .args(["stop", "-m", "immediate", "-D"])
            .arg(&self.config.pg_data_dir)
            .status()
            .unwrap();
        assert!(stopped.success());
        self.server = supervisor(&self.config);
    }

    /// Starts it, though nobody sends what it may lack.
    pub(super) async fn starts(&mut self) {
        let started = tokio::time::timeout(PATIENCE, self.server.start()).await;
        started.expect("the start never ended").unwrap();
    }
}

/// Node 1 leads the others, with a table that has yet to be written to.
pub(super) async fn cluster(dir: &Path, size: u64) -> Vec<Node> {
    let node = |id| Node::under(PgAuthMode::Scram, dir, id);
    let mut nodes: Vec<Node> = (1..=size).map(node).collect();
    let (primary, standbys) = nodes.split_first_mut().unwrap();
    primary.server.initialize().await.unwrap();
    primary.server.start().await.unwrap();
    primary.server.set_readonly(false).await.unwrap();
    for sql in [
        "CREATE EXTENSION pg_buffercache",
        "CREATE TABLE t (id int)",
        "CHECKPOINT",
    ] {
        primary.run(sql).await;
    }
    for standby in standbys {
        let slot = primary
            .server
            .create_replication_slot(standby.config.node_id);
        slot.await.unwrap();
        standby.follows(primary).await;
    }
    nodes
}
