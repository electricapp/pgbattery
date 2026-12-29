//! How a standby comes to follow another leader, against a real `PostgreSQL`: one
//! that is far away, one that led before, one that it has yet to replay up to.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test replaced_leader -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod nodes;
mod ports;

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use nodes::{Node, TERMS, cluster, has_all, supervisor};
use pgbattery_supervisor::Deposal;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// Over a link this slow each way a leader keeps its lease.
const LATENCY: Duration = Duration::from_millis(300);

async fn late(mut from: impl AsyncRead + Unpin, mut to: impl AsyncWrite + Unpin) {
    let mut bytes = vec![0; 65_536];
    while let Ok(read @ 1..) = from.read(&mut bytes).await {
        tokio::time::sleep(LATENCY).await;
        let Some(came) = bytes.get(..read) else {
            return;
        };
        if to.write_all(came).await.is_err() {
            return;
        }
    }
}

/// Where `server` answers as if it were that far away.
async fn far_away(server: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let there = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (from_client, to_client) = client.into_split();
                let server = TcpStream::connect(server).await.unwrap();
                let (from_server, to_server) = server.into_split();
                tokio::join!(late(from_client, to_server), late(from_server, to_client));
            });
        }
    });
    there
}

/// It asks the leader for its history first, and that takes several round trips.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_follows_a_leader_that_is_far_away() {
    let dir = tempfile::tempdir().unwrap();
    let all = cluster(dir.path(), 2).await;
    let [leader, mut standby] = <[Node; 2]>::try_from(all).ok().unwrap();
    standby.server.take_wal_only_from(None).await.unwrap();
    leader.run("INSERT INTO t VALUES (1)").await;

    let there = far_away(leader.address()).await;
    let follows = async {
        while leader.run(&has_all(2)).await != "t" {
            let pass = standby.server.demote(there, TERMS, Deposal::never());
            pass.await.unwrap();
        }
    };
    let followed = tokio::time::timeout(Duration::from_secs(60), Box::pin(follows)).await;
    followed.expect("never follows");
    assert_eq!(standby.run("SELECT count(*) FROM t").await, "1");
}

/// The list that a promotion installs is for the timeline it creates, and who is
/// placed on that counts: for commits, in the statistics, and for a hand-over.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_placed_on_the_new_timeline_counts() {
    let dir = tempfile::tempdir().unwrap();
    let all = cluster(dir.path(), 2).await;
    let [mut first, mut second] = <[Node; 2]>::try_from(all).ok().unwrap();
    first.dies();
    let list = "FIRST 1 (pgbattery_node_1)";
    second.server.promote(list).await.unwrap();
    let installed = second.server.get_sync_standby_names().await.unwrap();
    assert_eq!(installed, "FIRST 1 (pgbattery_node_1_on_2)");
    second.server.set_sync_standby_names(list).await.unwrap();
    let kept = second.server.get_sync_standby_names().await.unwrap();
    assert_eq!(
        kept, installed,
        "a pass wants another list than the promotion"
    );

    second.server.set_readonly(false).await.unwrap();
    second.server.create_replication_slot(1).await.unwrap();
    first.starts().await;
    first.follows(&second).await;
    second.run("INSERT INTO t VALUES (1)").await;
    second.until(&has_all(1)).await;
    let stats = second.server.get_replication_stats().await.unwrap();
    let counted: Vec<_> = stats
        .iter()
        .map(|it| (it.application_name.as_str(), it.sync_state.is_sync()))
        .collect();
    assert_eq!(counted, [("pgbattery_node_1", true)]);
    let trails = second.server.fence_session().standby_trails(1).await;
    assert!(trails.unwrap().is_some(), "no hand-over could go to it");
}

/// Node 2 leads, and node 1, which led before, has written on past the fork. Node
/// 3 has all of that but for the last write. What each says that it holds tells
/// that node 3 could go on with node 1, and neither with node 2; also once the
/// server of node 1 is stopped, as for a rewind.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn what_nodes_hold_says_who_could_follow_whom() {
    let dir = tempfile::tempdir().unwrap();
    let all = cluster(dir.path(), 3).await;
    let [mut first, mut second, third] = <[Node; 3]>::try_from(all).ok().unwrap();
    let says = [&first, &second, &third].map(|node| node.server.holdings());
    let hold = async || {
        let [one, two, three] = &says;
        (one.now().await, two.now().await, three.now().await)
    };
    let (Some(leader), Some(one), Some(other)) = hold().await else {
        panic!("a node cannot say what it holds");
    };
    assert!(one.follows(&leader) && other.follows(&leader));

    second.server.take_wal_only_from(None).await.unwrap();
    first.run("INSERT INTO t VALUES (1)").await;
    first.until(&has_all(3)).await;
    third.server.take_wal_only_from(None).await.unwrap();
    first.run("INSERT INTO t VALUES (2)").await;
    second.server.promote("").await.unwrap();
    second.server.set_readonly(false).await.unwrap();
    second.run("INSERT INTO t VALUES (3)").await;

    for stopped in [false, true] {
        if stopped {
            first.server.stop().await.unwrap();
        }
        let (Some(one), Some(two), Some(three)) = hold().await else {
            panic!("a node cannot say what it holds");
        };
        assert!(three.follows(&one), "{three:?} and {one:?}");
        assert!(!one.follows(&three), "it lacks the last write");
        for node in [&one, &three] {
            assert!(!node.follows(&two) && !two.follows(node), "{two:?}");
        }
        assert!(!one.damaged && !one.crashed);
    }
}

/// Each standby has a transaction open that has read `t`, and has received that it
/// was emptied. One of them is to lead, and the other to follow it: neither can
/// before it has replayed that. An operator has let queries hold it for ever.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_query_on_a_standby_holds_up_no_new_leader() {
    let dir = tempfile::tempdir().unwrap();
    let all = cluster(dir.path(), 3).await;
    let [mut first, mut second, mut third] = <[Node; 3]>::try_from(all).ok().unwrap();
    first.run("INSERT INTO t VALUES (1)").await;
    let mut readers = Vec::new();
    for standby in [&second, &third] {
        let conf = standby.config.pg_data_dir.join("postgresql.conf");
        let managed = std::fs::read_to_string(&conf).unwrap();
        let by_hand = "max_standby_streaming_delay = -1\nmax_standby_archive_delay = -1\n";
        std::fs::write(&conf, format!("{by_hand}{managed}")).unwrap();
        standby.run("SELECT pg_reload_conf()").await;

        first.until(&has_all(standby.config.node_id)).await;
        let reader = supervisor(&standby.config);
        reader.execute_sql("BEGIN").await.unwrap();
        let read = reader.execute_sql("SELECT count(*) FROM t").await;
        assert_eq!(read.unwrap().trim(), "1");
        readers.push(reader);
    }
    first.run("TRUNCATE t").await;
    let received = "SELECT count(*) = 2 FROM pg_stat_replication \
                    WHERE flush_lsn >= pg_current_wal_lsn()";
    first.until(received).await;
    first.dies();

    second.server.promote("").await.unwrap();
    second.server.set_readonly(false).await.unwrap();
    second.server.create_replication_slot(3).await.unwrap();
    third.follows(&second).await;
    for node in [&second, &third] {
        assert_eq!(node.run("SELECT count(*) FROM t").await, "0");
        let ended = "SELECT confl_lock = 1 FROM pg_stat_database_conflicts \
                     WHERE datname = 'postgres'";
        node.until(ended).await;
    }
    drop(readers);
}

/// Node 1 is deposed, and its directory replaced by node 2's, which forked before
/// the last write that node 3 has of it. Then node 1 leads again. Node 3 heard of
/// none of that: its walreceiver asks at the old address, under the name that
/// counts, and begins by naming its own end, past what node 1 writes now.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_of_an_earlier_leader_at_the_address_confirms_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let all = cluster(dir.path(), 3).await;
    let [mut first, mut second, third] = <[Node; 3]>::try_from(all).ok().unwrap();
    // So that the fork is within a segment, of which node 3 asks for the start.
    first.run("INSERT INTO t VALUES (-1)").await;
    first.until(&has_all(2)).await;
    second.server.take_wal_only_from(None).await.unwrap();
    first
        .run("INSERT INTO t SELECT generate_series(1, 10000)")
        .await;
    first.until(&has_all(3)).await;
    first.dies();

    second.server.promote("").await.unwrap();
    second.server.set_readonly(false).await.unwrap();
    second.server.create_replication_slot(1).await.unwrap();
    first.starts().await;
    first.follows(&second).await;
    assert_eq!(first.run("SELECT count(*) FROM t").await, "1");

    // As a leader does before it opens: its list first, and slots for all.
    let list = "FIRST 1 (pgbattery_node_2, pgbattery_node_3)";
    first.server.take_wal_only_from(None).await.unwrap();
    first.server.promote(list).await.unwrap();
    first.server.set_readonly(false).await.unwrap();
    for standby in [2, 3] {
        first.server.create_replication_slot(standby).await.unwrap();
    }
    let writer = supervisor(&first.config);
    let commit = pin!(writer.execute_sql("INSERT INTO t VALUES (0)"));
    // It has named its end by then, and that counts for nothing.
    let named = "SELECT count(*) = 1 FROM pg_stat_replication \
                 WHERE application_name LIKE 'pgbattery_node_3%' \
                 AND flush_lsn > pg_current_wal_lsn() AND sync_state = 'async'";
    tokio::select! {
        biased;
        answer = commit => {
            answer.unwrap();
            let has_it = third.run("SELECT count(*) FROM t WHERE id = 0").await;
            panic!("a commit was acknowledged, and of the others {has_it} has it");
        }
        () = first.until(named) => {}
    }
}
