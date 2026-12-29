//! A node that has a damaged page, against a real `PostgreSQL`.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test damaged_page -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod nodes;
mod ports;

use std::os::unix::fs::{FileExt as _, PermissionsExt as _};
use std::path::Path;
use std::time::Duration;

use nodes::{Node, TERMS, cluster, has_all};
use pgbattery_supervisor::Deposal;

/// Damages the second page of `t` in the files of `node`, whose server is down.
fn damage(node: &Node, file: &str) {
    let path = node.config.pg_data_dir.join(file);
    let table = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    table.write_all_at(b"x", 8_192 + 8_000).unwrap();
}

/// The programs in `bin`, linked into `dir`, but for a `pg_basebackup` that
/// leaves `copied` there once it is done, and ends only once there is `go`.
fn programs_that_hold_a_clone(bin: &Path, dir: &Path) {
    std::fs::create_dir(dir).unwrap();
    for program in std::fs::read_dir(bin).unwrap() {
        let program = program.unwrap();
        if program.file_name() != "pg_basebackup" {
            let link = dir.join(program.file_name());
            std::os::unix::fs::symlink(program.path(), link).unwrap();
        }
    }
    let script = format!(
        "#!/bin/sh\n{bin}/pg_basebackup \"$@\" || exit 1\ntouch {dir}/copied\n\
         while [ ! -e {dir}/go ]; do sleep 0.02; done\n",
        bin = bin.display(),
        dir = dir.display()
    );
    let clones = dir.join("pg_basebackup");
    std::fs::write(&clones, script).unwrap();
    std::fs::set_permissions(&clones, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Two nodes with 1000 rows in `t`, of which the standby has a damaged page that
/// it has met. A start does not replay that page as it was.
async fn with_a_damaged_standby(dir: &Path) -> [Node; 2] {
    let nodes = cluster(dir, 2).await;
    let [primary, mut standby] = <[Node; 2]>::try_from(nodes).ok().unwrap();
    primary
        .run("INSERT INTO t SELECT generate_series(1, 1000)")
        .await;
    let file = primary.run("SELECT pg_relation_filepath('t')").await;
    primary.run("CHECKPOINT").await;
    primary.until(&has_all(2)).await;
    standby.run("CHECKPOINT").await;
    standby.server.stop().await.unwrap();
    damage(&standby, &file);
    standby.starts().await;
    standby.follows(&primary).await;
    assert!(!standby.server.is_damaged().await.unwrap());
    let read = standby.server.execute_sql("SELECT count(*) FROM t").await;
    assert!(read.is_err(), "the page is not damaged");
    [primary, standby]
}

/// `PostgreSQL` forgets in a crash what it counted, and a former primary is
/// stopped as in one. A clean node says that it has none.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_damaged_page_is_remembered_over_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let [primary, mut standby] = with_a_damaged_standby(dir.path()).await;
    let counted = "SELECT sum(checksum_failures) > 0 FROM pg_stat_database";
    standby.until(counted).await;
    assert!(standby.server.is_damaged().await.unwrap());
    standby.dies();
    standby.starts().await;
    assert_eq!(standby.run(counted).await, "f", "nothing was forgotten");
    assert!(standby.server.is_damaged().await.unwrap());

    let at = |node: &Node| node.address();
    let asked = primary.server.is_peer_damaged(at(&standby)).await;
    assert_eq!(asked, Some(true));
    let asked = standby.server.is_peer_damaged(at(&primary)).await;
    assert_eq!(asked, Some(false));
}

/// A standby with a damaged page is rebuilt, and nobody else is there to confirm
/// a commit. So it confirms them until its clone is whole, however long that
/// takes, and the clone has what it confirmed meanwhile.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_is_rebuilt_for_a_damaged_page_and_confirms_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let [primary, mut standby] = with_a_damaged_standby(dir.path()).await;
    let list = "FIRST 1 (pgbattery_node_2)";
    primary.server.set_sync_standby_names(list).await.unwrap();

    let programs = dir.path().join("programs");
    programs_that_hold_a_clone(&standby.config.pg_bin_dir, &programs);
    let data = standby.config.pg_data_dir.clone();
    standby.server.retarget_paths(programs.clone(), data);
    let (copied, go) = (programs.join("copied"), programs.join("go"));
    let meanwhile = async {
        while !copied.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        primary.run("INSERT INTO t VALUES (1001)").await;
        std::fs::write(&go, "").unwrap();
    };
    let whole = async {
        let rows = "SELECT count(*) FROM t";
        while standby.server.execute_sql(rows).await.is_err() {
            let stays = Deposal::never();
            let pass = standby.server.demote(primary.address(), TERMS, stays);
            pass.await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let both = async { tokio::join!(whole, meanwhile) };
    let done = tokio::time::timeout(Duration::from_secs(60), both).await;
    done.expect("the commit waits for the copy, or the node is not rebuilt");
    standby.follows(&primary).await;
    assert_eq!(standby.run("SELECT count(*) FROM t").await, "1001");
}
