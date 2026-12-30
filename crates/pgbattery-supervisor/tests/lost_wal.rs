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

mod nodes;
mod ports;

use std::net::SocketAddr;
use std::process::Command;

use nodes::{Node, cluster, has_all};
use pgbattery_supervisor::SettledWal;

/// The disk of `node` has nothing any more of `segment` from the byte `at` on.
fn loses(node: &Node, segment: &str, at: usize) {
    let path = node.config.pg_data_dir.join("pg_wal").join(segment);
    let mut wal = std::fs::read(&path).unwrap();
    assert!(wal[at..].iter().any(|byte| *byte != 0), "nothing to lose");
    wal[at..].fill(0);
    std::fs::write(&path, wal).unwrap();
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

/// Has this process of `node`'s server do nothing any more.
async fn stops(node: &Node, process: &str) {
    let pid = format!("SELECT pid FROM pg_stat_activity WHERE backend_type = '{process}'");
    let pid = node.run(&pid).await;
    let stopped = Command::new("kill").args(["-STOP", &pid]).status();
    assert!(stopped.unwrap().success());
}

/// Node 2 led for a while. With archiving on, its promotion gave the last file of
/// the timeline before another name, and its checkpoint is still from then. As a
/// standby of node 3 it wrote pages that node 1, which leads now, never had, and
/// its disk lost the WAL for them. It can tell that from what it has, and is
/// cloned; nobody has to be asked.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_that_led_before_can_tell_that_it_lacks_wal() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = cluster(dir.path(), 3).await;
    let [mut first, mut second, mut third] = <[Node; 3]>::try_from(nodes).ok().unwrap();
    let archive = dir.path().join("archive");
    std::fs::create_dir(&archive).unwrap();
    second.config.wal_archive_dir = Some(archive);
    second.dies();
    second.starts().await;
    second.follows(&first).await;
    second.server.set_sync_standby_names("").await.unwrap();
    second.run("CHECKPOINT").await;
    // So that the fork is within a segment.
    first.run("INSERT INTO t VALUES (0)").await;
    first.until(&has_all(2)).await;
    first.dies();
    // Neither writes a checkpoint, or anything else unasked.
    for process in ["checkpointer", "background writer"] {
        stops(&second, process).await;
    }
    second.server.promote("").await.unwrap();
    second.server.set_readonly(false).await.unwrap();
    for standby in [1, 3] {
        let slot = second.server.create_replication_slot(standby);
        slot.await.unwrap();
    }
    second.run("INSERT INTO t VALUES (1)").await;
    first.starts().await;
    first.follows(&second).await;
    first.server.take_wal_only_from(None).await.unwrap();
    third.follows(&second).await;
    second.run("INSERT INTO t VALUES (2)").await;
    second.until(&has_all(3)).await;
    second.dies();

    third.server.promote("").await.unwrap();
    third.server.set_readonly(false).await.unwrap();
    third.server.create_replication_slot(2).await.unwrap();
    second.starts().await;
    second.follows(&third).await;
    let (segment, at) = end_of_wal(&third).await;
    third.run("INSERT INTO t VALUES (3)").await;
    third.until(&has_all(2)).await;
    writes_its_pages(&second).await;
    third.dies();
    second.dies();
    let pg_wal = second.config.pg_data_dir.join("pg_wal");
    let mut files = std::fs::read_dir(&pg_wal).unwrap();
    let renamed = files.any(|it| it.unwrap().path().extension() == Some("partial".as_ref()));
    assert!(renamed, "no file has another name");
    loses(&second, &segment, at);

    // The cluster claims each timeline once: node 1 knows of node 3's.
    let histories = [&third, &first].map(|node| node.config.pg_data_dir.join("pg_wal"));
    let [theirs, ours] = histories.map(|pg_wal| pg_wal.join("00000003.history"));
    std::fs::copy(theirs, ours).unwrap();
    first.server.promote("").await.unwrap();
    first.server.set_readonly(false).await.unwrap();
    first.server.create_replication_slot(2).await.unwrap();
    first.run("INSERT INTO t VALUES (4)").await;
    second.starts().await;
    second.follows(&first).await;
    let rows = "SELECT string_agg(id::text, ',' ORDER BY id) FROM t";
    assert_eq!(second.run(rows).await, "0,1,4");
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
    loses(&standby, &segment, at);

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
    loses(&standby, &segment, at);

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
