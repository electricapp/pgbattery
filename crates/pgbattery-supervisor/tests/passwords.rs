//! Who gets into a cluster with passwords, against real `PostgreSQL`s. That its
//! nodes clone, follow and rewind with them, `lost_wal` and `replaced_leader`
//! show: every cluster of `nodes` has them.
//!
//! `PGPASSFILE=<a file to write> PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test passwords -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod nodes;
mod ports;

use std::process::Command;
use std::time::Duration;

use nodes::{Node, PASSWORD, cluster, has_all, know, supervisor};
use pgbattery_core::{Error, PgAuthMode};

/// Logs in with `password`, or with none. What `psql` says if it is refused.
fn refusal(node: &Node, to: &str, password: Option<&str>) -> Option<String> {
    let mut psql = Command::new(node.config.pg_bin_dir.join("psql"));
    psql.args(["-w", "-tAXq", "-c", "IDENTIFY_SYSTEM"])
        .arg(format!(
            "{to} port={} connect_timeout=10",
            node.config.pg_port
        ))
        .env("PGPASSFILE", "/dev/null");
    if let Some(password) = password {
        psql.env("PGPASSWORD", password);
    }
    let said = psql.output().unwrap();
    let refused = !said.status.success();
    refused.then(|| String::from_utf8(said.stderr).unwrap())
}

/// Every way in: over TCP and through the socket, to a database and to
/// replicate. A walsender answers both, and only it knows `IDENTIFY_SYSTEM`.
async fn ways(node: &Node) -> Vec<String> {
    let sockets = node.run("SHOW unix_socket_directories").await;
    let socket = sockets.split(',').next().unwrap().to_owned();
    let hosts = ["127.0.0.1".to_owned(), socket].into_iter();
    hosts
        .flat_map(|host| {
            ["dbname=postgres replication=database", "replication=true"]
                .map(|what| format!("host={host} user=postgres {what}"))
        })
        .collect()
}

async fn refuses_whoever_has_no_password(node: &Node) {
    for way in ways(node).await {
        let refused = refusal(node, &way, None).unwrap();
        assert!(refused.contains("no password supplied"), "{way}: {refused}");
        let refused = refusal(node, &way, Some("a guess")).unwrap();
        assert!(
            refused.contains("authentication failed"),
            "{way}: {refused}"
        );
        assert_eq!(refusal(node, &way, Some(PASSWORD)), None, "{way}");
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn nobody_gets_in_without_the_password() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = cluster(dir.path(), 2).await;
    for node in &nodes {
        refuses_whoever_has_no_password(node).await;
    }
    for node in &mut nodes {
        node.server.stop().await.unwrap();
    }
}

/// The rules `initdb` and `trust` left in `pg_hba.conf` are still in it.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_cluster_that_trusted_everybody_changes_to_passwords() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = Node::under(PgAuthMode::Trust, dir.path(), 1);
    node.server.initialize().await.unwrap();
    node.starts().await;
    for way in ways(&node).await {
        assert_eq!(refusal(&node, &way, None), None, "{way}");
    }
    let password = format!("ALTER ROLE postgres PASSWORD '{PASSWORD}'");
    let change = ["SET TRANSACTION READ WRITE", &password];
    node.server.execute_transaction(&change).await.unwrap();
    node.server.stop().await.unwrap();

    node.config.pg_auth_mode = PgAuthMode::Scram;
    node.server = supervisor(&node.config);
    node.starts().await;
    refuses_whoever_has_no_password(&node).await;
    node.server.wal_end().await.unwrap().unwrap();
    node.server.stop().await.unwrap();
}

/// Nothing is restarted for a password that changes, and none is kept from
/// before.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_changed_password_holds_from_the_next_login() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = cluster(dir.path(), 1).await;
    let node = nodes.first_mut().unwrap();
    node.run("ALTER ROLE postgres PASSWORD 'another'").await;

    let budget = Duration::from_secs(60);
    let newcomer = supervisor(&node.config);
    let refused = newcomer.execute_sql("SELECT 1").await.unwrap_err();
    assert!(matches!(refused, Error::Postgres(_)), "{refused:?}");
    assert!(newcomer.liveness_probe().answers(budget).await, "it lives");

    know("another");
    assert_eq!(newcomer.execute_sql("SELECT 1").await.unwrap().trim(), "1");
    assert!(newcomer.liveness_probe().answers(budget).await);
    node.server.stop().await.unwrap();
}

/// The server's own process logs in for that, and nobody restarts the server.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_goes_on_streaming_with_a_changed_password() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = cluster(dir.path(), 2).await;
    let (primary, standbys) = nodes.split_first_mut().unwrap();
    let standby = standbys.first_mut().unwrap();
    primary.run("ALTER ROLE postgres PASSWORD 'another'").await;
    know("another");

    let sender = primary.run("SELECT pid FROM pg_stat_replication").await;
    let ended = format!("SELECT pg_terminate_backend({sender})");
    assert_eq!(primary.run(&ended).await, "t");
    primary.run("INSERT INTO t VALUES (1)").await;
    let by_another = format!("{} AND pid <> {sender}", has_all(2));
    primary.until(&by_another).await;

    standby.dies();
    standby.starts().await;
    primary.run("INSERT INTO t VALUES (2)").await;
    standby.follows(primary).await;
    for node in &mut nodes {
        node.server.stop().await.unwrap();
    }
}
