//! A standby whose disk lost WAL that its pages need, against a real
//! `PostgreSQL`: it takes no session before it has that again.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test lost_wal -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod ports;

use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use pgbattery_core::{PgAuthMode, WalLevel};
use pgbattery_supervisor::{
    Deposal, FollowTerms, InMemory, LineageTerm, SettledWal, Supervisor, SupervisorConfig,
};

/// Ends a hang. Nothing here is judged by how long it takes.
const PATIENCE: Duration = Duration::from_secs(60);

const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
};

/// Asked of a primary: `node` has all it wrote.
fn has_all(node: u64) -> String {
    format!(
        "SELECT count(*) = 1 FROM pg_stat_replication WHERE state = 'streaming' \
         AND application_name = 'pgbattery_node_{node}' AND replay_lsn >= pg_current_wal_lsn()"
    )
}

struct Node {
    server: Supervisor,
    config: SupervisorConfig,
}

impl Node {
    fn new(dir: &Path, node_id: u64) -> Self {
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
            pg_auth_mode: PgAuthMode::Trust,
            wal_archive_dir: None,
        };
        let server = Supervisor::new(config.clone(), Arc::new(InMemory::default()));
        Self { server, config }
    }

    fn address(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.config.pg_port))
    }

    async fn run(&self, sql: &str) -> String {
        let answer = self.server.execute_sql(sql).await.unwrap();
        answer.trim().to_owned()
    }

    /// Polls `probe` until it answers true.
    async fn until(&self, probe: &str) {
        let holds = async {
            while self.run(probe).await != "t" {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let held = tokio::time::timeout(PATIENCE, holds).await;
        assert!(held.is_ok(), "never {probe}");
    }

    /// Told to follow `leader` pass after pass, until it has all of that.
    async fn follows(&mut self, leader: &Self) {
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
    fn dies(&mut self) {
        let stopped = Command::new(self.config.pg_bin_dir.join("pg_ctl"))
            .args(["stop", "-m", "immediate", "-D"])
            .arg(&self.config.pg_data_dir)
            .status()
            .unwrap();
        assert!(stopped.success());
        self.server = Supervisor::new(self.config.clone(), Arc::new(InMemory::default()));
    }

    /// Its disk has nothing any more of `segment` from the byte `at` on.
    fn loses(&self, segment: &str, at: usize) {
        let path = self.config.pg_data_dir.join("pg_wal").join(segment);
        let mut wal = std::fs::read(&path).unwrap();
        assert!(wal[at..].iter().any(|byte| *byte != 0), "nothing to lose");
        wal[at..].fill(0);
        std::fs::write(&path, wal).unwrap();
    }

    /// Starts it, though nobody sends what it lacks.
    async fn starts(&mut self) {
        let started = tokio::time::timeout(PATIENCE, self.server.start()).await;
        started.expect("the start never ended").unwrap();
    }
}

/// Node 1 leads the others, with a table that has yet to be written to.
async fn cluster(dir: &Path, size: u64) -> Vec<Node> {
    let mut nodes: Vec<Node> = (1..=size).map(|id| Node::new(dir, id)).collect();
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

/// Where the WAL of `node` ends now: its segment, and the byte in it.
async fn end_of_wal(node: &Node) -> (String, usize) {
    let end = "SELECT pg_walfile_name(lsn) || ' ' || (lsn - '0/0') % (16 * 1024 * 1024) \
               FROM pg_current_wal_insert_lsn() AS lsn";
    let end = node.run(end).await;
    let (segment, at) = end.split_once(' ').unwrap();
    (segment.to_owned(), at.parse().unwrap())
}

/// Has `standby` write its pages of `t` to disk, which notes how far they go.
async fn writes_its_pages(standby: &Node) {
    let evict = "SELECT count(pg_buffercache_evict(bufferid)) > 0 FROM pg_buffercache \
                 WHERE relfilenode = pg_relation_filenode('t')";
    assert_eq!(standby.run(evict).await, "t");
}

/// Its leader is gone, and so is what it lacks. The node has to go on without a
/// server that takes sessions: it votes, and says that it may lack what it had
/// confirmed. Any leader that has that WAL brings it back.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_that_lacks_wal_waits_for_it_without_holding_up_its_node() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = cluster(dir.path(), 2).await;
    let [mut primary, mut standby] = <[Node; 2]>::try_from(nodes).ok().unwrap();
    let (segment, at) = end_of_wal(&primary).await;
    primary.run("INSERT INTO t VALUES (1)").await;
    primary.until(&has_all(2)).await;
    writes_its_pages(&standby).await;
    primary.server.stop().await.unwrap();
    standby.dies();
    standby.loses(&segment, at);

    standby.starts().await;
    assert!(standby.server.has_yet_to_be_consistent().await);
    let nobody = SocketAddr::from(([127, 0, 0, 1], 1));
    let settled = standby.server.settled_wal(nobody).await.unwrap();
    assert_eq!(settled, SettledWal::Gone(None));

    let kept = standby.config.pg_data_dir.join("kept");
    std::fs::write(&kept, "").unwrap();
    primary.server.start().await.unwrap();
    primary.server.set_readonly(false).await.unwrap();
    standby.follows(&primary).await;
    assert_eq!(standby.run("SELECT count(*) FROM t").await, "1");
    assert!(kept.exists(), "it was cloned");
}

/// Node 2 leads from before the write that the pages of node 3 have. It has WAL
/// from there on, of another history, which `PostgreSQL` would replay over them.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_with_pages_past_the_fork_takes_no_wal_for_them() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = cluster(dir.path(), 3).await;
    let [mut primary, mut successor, mut standby] = <[Node; 3]>::try_from(nodes).ok().unwrap();
    primary.until(&has_all(2)).await;
    successor.server.take_wal_only_from(None).await.unwrap();
    let (segment, at) = end_of_wal(&primary).await;
    primary.run("INSERT INTO t VALUES (1)").await;
    primary.until(&has_all(3)).await;
    writes_its_pages(&standby).await;
    primary.dies();
    standby.dies();
    standby.loses(&segment, at);

    successor.server.promote("").await.unwrap();
    successor.server.set_readonly(false).await.unwrap();
    successor.server.create_replication_slot(3).await.unwrap();
    for id in 2..5 {
        successor.run(&format!("INSERT INTO t VALUES ({id})")).await;
    }
    standby.starts().await;
    standby.follows(&successor).await;
    let rows = "SELECT string_agg(id::text, ',' ORDER BY id) FROM t";
    assert_eq!(standby.run(rows).await, "2,3,4");
}
