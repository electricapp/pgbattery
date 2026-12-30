//! What a primary that crashed says it holds, and how it follows the next one,
//! against a real `PostgreSQL`.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test crashed_primary -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod ports;

use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::{FileExt as _, PermissionsExt as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pgbattery_core::{PgAuthMode, WalEnd, WalLevel};
use pgbattery_supervisor::{
    Deposal, FollowTerms, InMemory, LineageTerm, NO_STANDBY, SettledWal, Supervisor,
    SupervisorConfig,
};

const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
};

fn config(dir: &Path, node_id: u64) -> SupervisorConfig {
    let port = ports::for_a_server();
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

fn address(config: &SupervisorConfig) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], config.pg_port))
}

async fn count(server: &Supervisor, sql: &str) -> u32 {
    let answer = server.execute_sql(sql).await.unwrap();
    answer.trim().parse().unwrap()
}

async fn insert(server: &Supervisor, ids: std::ops::Range<u32>) {
    for id in ids {
        let insert = format!("INSERT INTO t VALUES ({id})");
        server.execute_sql(&insert).await.unwrap();
    }
}

/// Polls `probe`, a count, until it is one.
async fn until_one(server: &Supervisor, probe: &str) {
    let started = Instant::now();
    while count(server, probe).await != 1 {
        assert!(started.elapsed() < Duration::from_secs(30), "never {probe}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Where the WAL of a running server ends.
async fn wal_end(server: &Supervisor) -> WalEnd {
    server.wal_end().await.unwrap().unwrap()
}

fn supervisor(config: SupervisorConfig) -> Supervisor {
    Supervisor::new(config, Arc::new(InMemory::default()))
}

/// A writable primary on a new cluster, with an empty table `t`.
async fn primary(config: &SupervisorConfig) -> Supervisor {
    let mut server = supervisor(config.clone());
    server.initialize().await.unwrap();
    server.start().await.unwrap();
    assert!(
        !server.is_in_recovery().await.unwrap(),
        "a new cluster has no crash to recover from"
    );
    server.set_readonly(false).await.unwrap();
    server.execute_sql("CREATE TABLE t (id int)").await.unwrap();
    server.execute_sql("CHECKPOINT").await.unwrap();
    server
}

fn crash(server: Supervisor, config: &SupervisorConfig) {
    let stopped = Command::new(config.pg_bin_dir.join("pg_ctl"))
        .args(["stop", "-m", "immediate", "-D"])
        .arg(&config.pg_data_dir)
        .status()
        .unwrap();
    assert!(stopped.success());
    drop(server);
}

/// Where the commits are that can be read in a segment.
fn commits(config: &SupervisorConfig, segment: &str) -> Vec<String> {
    let dump = Command::new(config.pg_bin_dir.join("pg_waldump"))
        .args(["-r", "Transaction"])
        .arg(config.pg_data_dir.join("pg_wal").join(segment))
        .output()
        .unwrap();
    let commits = String::from_utf8(dump.stdout).unwrap();
    let at = |line: &str| Some(line.split("lsn: ").nth(1)?.split(',').next()?.to_owned());
    commits.lines().filter_map(at).collect()
}

/// Changes a byte of the commit record that `later` others follow, and checks
/// that nothing from there on can be read.
fn damage_commit(config: &SupervisorConfig, segment: &str, later: usize) {
    let path = config.pg_data_dir.join("pg_wal").join(segment);
    let before = commits(config, segment);
    let kept = before.len() - 1 - later;
    let low = before[kept].split_once('/').unwrap().1;
    let low = u64::from_str_radix(low, 16).unwrap();
    // Past the record's own header, in what its checksum covers.
    let at = low % (16 * 1024 * 1024) + 26;
    let mut file = std::fs::OpenOptions::new();
    let file = file.read(true).write(true).open(&path).unwrap();
    // A part of the commit's time: any fixed value is there already, now and then.
    let mut byte = [0];
    file.read_exact_at(&mut byte, at).unwrap();
    file.write_all_at(&[!byte[0]], at).unwrap();
    file.sync_all().unwrap();
    assert_eq!(commits(config, segment).len(), kept);
}

async fn segment(server: &Supervisor) -> String {
    let sql = "SELECT pg_walfile_name(pg_current_wal_lsn())";
    server.execute_sql(sql).await.unwrap().trim().to_owned()
}

/// Every write below is confirmed before the crash, as if to a standby that
/// still holds it. The node may not claim as much.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_that_lost_its_last_commit_does_not_claim_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), 1);
    let server = primary(&config).await;
    insert(&server, 0..3).await;
    let confirmed = wal_end(&server).await;
    let segment = segment(&server).await;
    crash(server, &config);
    damage_commit(&config, &segment, 0);

    let mut server = supervisor(config);
    server.start().await.unwrap();
    assert_eq!(count(&server, "SELECT count(*) FROM t").await, 2);
    let held = wal_end(&server).await;
    assert!(
        held < confirmed,
        "lost a commit, and says it ends at {held:?} where {confirmed:?} was confirmed"
    );
    assert!(server.is_in_recovery().await.unwrap());

    // It leads again by a promotion, onto a timeline of its own.
    server.promote("").await.unwrap();
    assert_eq!(wal_end(&server).await.timeline, 2);
    server.stop().await.unwrap();
}

/// Ordinary restarts cost no promotion.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_that_shut_down_is_a_primary_again() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), 1);
    let mut server = primary(&config).await;
    server.stop().await.unwrap();
    server.start().await.unwrap();
    assert!(!server.is_in_recovery().await.unwrap());
    server.stop().await.unwrap();
}

/// Leaves a transaction open with more than 64 subtransactions. A standby
/// started on what a crash leaves of it would take no session before a primary
/// had streamed to it.
async fn opens_many_subtransactions(server: &Supervisor, config: &SupervisorConfig) {
    let nest = "CREATE FUNCTION nest(n int) RETURNS void LANGUAGE plpgsql AS $$ BEGIN \
                FOR i IN 1..n LOOP BEGIN INSERT INTO t VALUES (i); \
                EXCEPTION WHEN division_by_zero THEN NULL; END; END LOOP; \
                PERFORM pg_sleep(3600); END $$";
    server.execute_sql(nest).await.unwrap();
    let writer = supervisor(config.clone());
    tokio::spawn(async move { drop(writer.execute_sql("SELECT nest(100)").await) });
    let asleep = "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'";
    until_one(server, asleep).await;
    server.execute_sql("CHECKPOINT").await.unwrap();
}

/// What a voter answers a leader that nobody follows yet.
async fn settles(server: &Supervisor) -> WalEnd {
    let started = Instant::now();
    loop {
        let settled = server.settled_wal(([127, 0, 0, 1], 1).into()).await;
        if let SettledWal::Ends(end) = settled.unwrap() {
            return end;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "never settled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// It recovers in place, and writes records of its own past everything it had,
/// or past what a disk fault left of that. Others may hold what was there.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_that_recovers_in_place_claims_what_it_held() {
    for damaged in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path(), 1);
        let server = primary(&config).await;
        opens_many_subtransactions(&server, &config).await;
        insert(&server, 1_000..1_100).await;
        let confirmed = wal_end(&server).await;
        let segment = segment(&server).await;
        crash(server, &config);
        if damaged {
            damage_commit(&config, &segment, 0);
        }

        let mut server = supervisor(config);
        let started = tokio::time::timeout(Duration::from_secs(60), server.start()).await;
        started.expect("never took a session").unwrap();
        let count = count(&server, "SELECT count(*) FROM t").await;
        assert_eq!(count, 100 - u32::from(damaged));
        server.set_sync_standby_names(NO_STANDBY).await.unwrap();
        let claimed = [settles(&server).await, wal_end(&server).await];
        if damaged {
            assert!(
                claimed.iter().all(|claimed| *claimed < confirmed),
                "lost a commit, and says it ends at {claimed:?} where {confirmed:?} was confirmed"
            );
        } else {
            assert_eq!(claimed, [confirmed; 2]);
        }

        // It leads by that too, until a promotion makes the rest its own.
        assert!(server.is_in_recovery().await.unwrap());
        server.promote("").await.unwrap();
        let promoted = wal_end(&server).await;
        assert!(promoted.timeline == 2 && promoted.lsn > confirmed.lsn);
        server.stop().await.unwrap();
    }
}

/// Whether the log that this server collects says `what`.
fn logged(config: &SupervisorConfig, what: &str) -> bool {
    let files = std::fs::read_dir(config.pg_data_dir.join("log")).unwrap();
    let mut texts = files.map(|file| std::fs::read(file.unwrap().path()).unwrap());
    texts.any(|text| String::from_utf8_lossy(&text).contains(what))
}

/// The rows of `t` that a stopped standby has once it has replayed its WAL, on a
/// server that takes no connection: one that stands by waits for a primary.
fn rows_replayed(config: &SupervisorConfig) -> u32 {
    std::fs::remove_file(config.pg_data_dir.join("standby.signal")).unwrap();
    let mut server = Command::new(config.pg_bin_dir.join("postgres"))
        .args(["--single", "-D"])
        .arg(&config.pg_data_dir)
        .args(["-c", "logging_collector=off", "postgres"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut asks = server.stdin.take().unwrap();
    asks.write_all(b"SELECT count(*) FROM t\n").unwrap();
    drop(asks);
    let said = server.wait_with_output().unwrap();
    let said = String::from_utf8(said.stdout).unwrap();
    let rows = said.split("count = \"").nth(1).expect(&said);
    rows.split('"').next().unwrap().parse().unwrap()
}

/// A standby asks again by itself, from the start of the segment it is in. What
/// recovery wrote there is in the place of commits that this node lost and the
/// standby has, whether it ends past the standby or behind it.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_keeps_what_a_primary_that_recovers_in_place_lost() {
    for lost in [1, 20] {
        let (holds, held) = reconnects_to_one_that_lost(lost).await;
        assert_eq!(holds, held, "it lost {lost}");
    }
}

/// What a standby holds.
#[derive(Debug, PartialEq, Eq)]
struct Holds {
    end: WalEnd,
    /// Where the commits are that can be read in its last segment.
    commits: Vec<String>,
    /// How many rows it has after a crash.
    rows: u32,
}

/// What a standby holds after its primary `lost` as many commits, recovered in
/// place, and was asked for more by the standby; and what it held before.
async fn reconnects_to_one_that_lost(lost: usize) -> (Holds, Holds) {
    let dir = tempfile::tempdir().unwrap();
    let [first, second] = [config(dir.path(), 1), config(dir.path(), 2)];
    let server = primary(&first).await;
    server.create_replication_slot(2).await.unwrap();
    let mut standby = supervisor(second.clone());
    let clone = standby.demote(address(&first), TERMS, Deposal::never());
    clone.await.unwrap();
    let collect = "ALTER SYSTEM SET logging_collector = on";
    standby.execute_sql(collect).await.unwrap();
    standby.stop().await.unwrap();
    standby.start().await.unwrap();
    opens_many_subtransactions(&server, &first).await;
    insert(&server, 0..25).await;
    while count(&server, STREAMS).await != 1 {
        let follows = standby.demote(address(&first), TERMS, Deposal::never());
        follows.await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let segment = segment(&server).await;
    let held = Holds {
        end: wal_end(&standby).await,
        commits: commits(&second, &segment),
        rows: 25,
    };
    crash(server, &first);
    damage_commit(&first, &segment, lost - 1);

    let mut server = supervisor(first);
    server.start().await.unwrap();
    let (high, low) = (held.end.lsn >> 32, held.end.lsn & 0xFFFF_FFFF);
    let past = format!(
        "SELECT count(*) FROM pg_last_wal_replay_lsn() AS end_of_wal \
         WHERE end_of_wal > '{high:X}/{low:X}'"
    );
    assert_eq!(count(&server, &past).await, u32::from(lost == 1));
    let started = Instant::now();
    let turned_away = "replication slot \"replica_2\" does not exist";
    while commits(&second, &segment) == held.commits && !logged(&second, turned_away) {
        assert!(started.elapsed() < Duration::from_secs(60), "never asks");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let end = wal_end(&standby).await;
    crash(standby, &second);
    let commits = commits(&second, &segment);
    let rows = rows_replayed(&second);
    server.stop().await.unwrap();
    (Holds { end, commits, rows }, held)
}

/// How a primary goes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Crash {
    /// It runs on, and its successor has all it wrote.
    Not,
    /// Its successor has all it wrote.
    Level,
    /// It wrote on after its successor took over, and the pages are on disk.
    Ahead,
    /// The same, and a record from before that is damaged.
    AheadAndDamaged,
    /// It wrote on, and its successor has recycled the WAL since the fork.
    AheadOfRecycledWal,
}

/// Has `server` recycle the WAL it is writing now.
async fn recycle(server: &Supervisor) {
    let segment = segment(server).await;
    let keep = "ALTER SYSTEM SET wal_keep_size = 0";
    server.execute_sql(keep).await.unwrap();
    server.reload_config().await.unwrap();
    let started = Instant::now();
    let kept = format!("SELECT count(*) FROM pg_ls_waldir() WHERE name = '{segment}'");
    while count(server, &kept).await == 1 {
        assert!(started.elapsed() < Duration::from_secs(60), "never gone");
        for sql in ["CREATE TABLE s ()", "DROP TABLE s"] {
            server.execute_sql(sql).await.unwrap();
        }
        for sql in ["SELECT pg_switch_wal()", "CHECKPOINT"] {
            server.execute_sql(sql).await.unwrap();
        }
    }
}

/// Waits until `server` has listed the running transactions after its last
/// commit, as it does within 15 s. With nobody writing it logs nothing more.
async fn falls_silent(server: &Supervisor, config: &SupervisorConfig) {
    let path = config
        .pg_data_dir
        .join("pg_wal")
        .join(segment(server).await);
    let started = Instant::now();
    loop {
        let dump = Command::new(config.pg_bin_dir.join("pg_waldump"))
            .arg(&path)
            .output()
            .unwrap();
        let records = String::from_utf8(dump.stdout).unwrap();
        let last = records.lines().last();
        if last.is_some_and(|last| last.contains("RUNNING_XACTS")) {
            return;
        }
        let waited = started.elapsed();
        assert!(waited < Duration::from_secs(60), "never silent: {last:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What a node is like once it follows its successor.
#[derive(Debug, PartialEq, Eq)]
struct Rejoined {
    /// Its directory was neither rewound nor cloned.
    kept: bool,
    cloned: bool,
    /// Of the rows both nodes took, and the successor alone.
    rows: u32,
    /// Of those only it ever had.
    ghosts: u32,
}

impl Rejoined {
    /// With all there is, and nothing of its own.
    const fn on(kept: bool, cloned: bool) -> Self {
        Self {
            kept,
            cloned,
            rows: 6,
            ghosts: 0,
        }
    }
}

/// The programs in `bin`, linked into `dir`, but for a `pg_basebackup` that
/// leaves a file `cloned` there.
fn programs_that_tell_of_a_clone(bin: &Path, dir: &Path) {
    std::fs::create_dir(dir).unwrap();
    for program in std::fs::read_dir(bin).unwrap() {
        let program = program.unwrap();
        if program.file_name() != "pg_basebackup" {
            let link = dir.join(program.file_name());
            std::os::unix::fs::symlink(program.path(), link).unwrap();
        }
    }
    let script = format!(
        "#!/bin/sh\ntouch {}/cloned\nexec {}/pg_basebackup \"$@\"\n",
        dir.display(),
        bin.display()
    );
    let clones = dir.join("pg_basebackup");
    std::fs::write(&clones, script).unwrap();
    std::fs::set_permissions(&clones, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Asked of a primary with one standby: that has all it wrote.
const STREAMS: &str = "SELECT count(*) FROM pg_stat_replication \
                       WHERE state = 'streaming' AND flush_lsn >= pg_current_wal_lsn()";

/// Tells `node` to follow `leader`, pass after pass as the reconciler does,
/// until it streams and shows the last row, 5.
async fn comes_to_follow(node: &mut Supervisor, leader: &Supervisor, at: SocketAddr) {
    let follows = async {
        while count(leader, STREAMS).await != 1 {
            let stays = Deposal::never();
            node.demote(at, TERMS, stays).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let followed = tokio::time::timeout(Duration::from_secs(60), follows).await;
    followed.expect("never follows");
    let last = "SELECT count(*) FROM (SELECT max(id) AS last FROM t) AS t WHERE last = 5";
    until_one(node, last).await;
}

/// Node 1 leads, node 2 takes over, node 1 goes as `crash` says and follows,
/// once it has recovered `in_place`, or from where its WAL ends.
async fn rejoins(crash_as: Crash, in_place: bool) -> Rejoined {
    let dir = tempfile::tempdir().unwrap();
    let [mut first, second] = [config(dir.path(), 1), config(dir.path(), 2)];
    let programs = dir.path().join("programs");
    programs_that_tell_of_a_clone(&first.pg_bin_dir, &programs);
    first.pg_bin_dir.clone_from(&programs);
    let server = primary(&first).await;
    server.create_replication_slot(2).await.unwrap();
    let mut successor = supervisor(second.clone());
    let stays = Deposal::never();
    let follows = successor.demote(address(&first), TERMS, stays);
    follows.await.unwrap();
    for sql in ["CREATE EXTENSION pg_buffercache", "CREATE TABLE u (id int)"] {
        server.execute_sql(sql).await.unwrap();
    }
    if in_place {
        opens_many_subtransactions(&server, &first).await;
    }
    insert(&server, 0..3).await;
    if crash_as == Crash::Not {
        falls_silent(&server, &first).await;
    }
    until_one(&server, STREAMS).await;
    successor.promote("").await.unwrap();
    if !matches!(crash_as, Crash::Not | Crash::Level) {
        for _ in 0..3 {
            server
                .execute_sql("INSERT INTO u VALUES (0)")
                .await
                .unwrap();
        }
        let evict = "SELECT count(pg_buffercache_evict(bufferid)) FROM pg_buffercache \
                     WHERE relfilenode = pg_relation_filenode('u')";
        assert!(count(&server, evict).await > 0);
    }
    let segment = segment(&server).await;
    let runs_on = if crash_as == Crash::Not {
        Some(server)
    } else {
        crash(server, &first);
        None
    };
    if crash_as == Crash::AheadAndDamaged {
        // The last insert its successor has: three more came after.
        damage_commit(&first, &segment, 3);
    }

    successor.set_readonly(false).await.unwrap();
    if crash_as == Crash::AheadOfRecycledWal {
        recycle(&successor).await;
    }
    successor.create_replication_slot(1).await.unwrap();
    insert(&successor, 3..6).await;
    // A clone starts from an empty directory, and a rewind removes it.
    let kept = first.pg_data_dir.join("kept");
    std::fs::write(&kept, "").unwrap();
    let mut server = if let Some(server) = runs_on {
        server
    } else {
        let mut server = supervisor(first);
        server.start().await.unwrap();
        server
    };
    comes_to_follow(&mut server, &successor, address(&second)).await;
    let rejoined = Rejoined {
        kept: kept.exists(),
        cloned: programs.join("cloned").exists(),
        rows: count(&server, "SELECT count(*) FROM t").await,
        ghosts: count(&server, "SELECT count(*) FROM u").await,
    };
    server.stop().await.unwrap();
    successor.stop().await.unwrap();
    rejoined
}

/// It hands over, and keeps the only other copy of what its successor has. A
/// shutdown would log a checkpoint, and cost it that copy.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_that_handed_over_follows_where_it_stands() {
    let handed_over = rejoins(Crash::Not, false).await;
    assert_eq!(handed_over, Rejoined::on(true, false));
}

/// It holds exactly what it sent, so it has nothing to undo.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_crashed_primary_that_is_level_follows_where_it_stands() {
    let level = rejoins(Crash::Level, false).await;
    assert_eq!(level, Rejoined::on(true, false));
}

/// So is one that was level, and recovered in place: that wrote past the fork.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_crashed_primary_that_is_ahead_is_rewound() {
    for (crash_as, in_place) in [(Crash::Ahead, false), (Crash::Level, true)] {
        let ahead = rejoins(crash_as, in_place).await;
        assert_eq!(ahead, Rejoined::on(false, false));
    }
}

/// A rewound copy is not whole without the leader's WAL from the fork on, which
/// nobody has any more.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_whose_rewind_needs_recycled_wal_is_cloned() {
    let recycled = rejoins(Crash::AheadOfRecycledWal, false).await;
    assert_eq!(recycled, Rejoined::on(false, true));
}

/// Its WAL ends before the fork, with the rest of it still in its files. Were it
/// to follow from there, it would read that past the fork, find a "record with
/// incorrect prev-link", and ask for the same place for ever.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_crashed_primary_that_lost_wal_is_rebuilt() {
    for in_place in [false, true] {
        let short = rejoins(Crash::AheadAndDamaged, in_place).await;
        assert_eq!(short, Rejoined::on(false, true));
    }
}

fn signal(signal: &str, pid: u32) {
    let sent = Command::new("sh")
        .args(["-c", &format!("kill -{signal} {pid}")])
        .status();
    assert!(sent.unwrap().success());
}

/// Has `server` begin a record of which `standby` gets the first segments, and
/// stops it there, for good. Without its WAL writer a server flushes a long
/// record segment by segment, and sends no more than it has flushed.
async fn stops_in_a_record(
    server: &Supervisor,
    config: &SupervisorConfig,
    standby: &Supervisor,
    with_a_segment: bool,
) {
    if with_a_segment {
        let writer = "SELECT pid FROM pg_stat_activity WHERE backend_type = 'walwriter'";
        let writer = count(server, writer).await;
        // At work it may hold the lock that every flush needs.
        let idles = format!(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE pid = {writer} AND wait_event = 'WalWriterMain'"
        );
        signal("STOP", writer);
        while count(server, &idles).await != 1 {
            signal("CONT", writer);
            tokio::time::sleep(Duration::from_millis(20)).await;
            signal("STOP", writer);
        }
    }
    let begun = "SELECT count(*) WHERE pg_last_wal_receive_lsn() - pg_last_wal_replay_lsn() \
                 >= 16 * 1024 * 1024";
    let writing = "SELECT coalesce(max(pid), 0) FROM pg_stat_activity \
                   WHERE state = 'active' AND query LIKE 'SELECT pg_logical_emit_message%'";
    let unfinished =
        "SELECT count(*) WHERE pg_current_wal_flush_lsn() < pg_current_wal_insert_lsn()";
    loop {
        let writer = supervisor(config.clone());
        let long = "SELECT pg_logical_emit_message(false, '', repeat('x', 300_000_000))";
        let written = tokio::spawn(async move { drop(writer.execute_sql(long).await) });
        until_one(standby, begun).await;
        let pid = count(server, writing).await;
        // One that was too fast is written again.
        if pid != 0 {
            signal("STOP", pid);
            if count(server, unfinished).await == 1 {
                break;
            }
            signal("CONT", pid);
        }
        written.await.unwrap();
    }
    if with_a_segment {
        let has_all = "SELECT count(*) FROM pg_stat_replication \
                       WHERE application_name LIKE 'pgbattery_node_3%' \
                       AND flush_lsn = pg_current_wal_flush_lsn()";
        until_one(server, has_all).await;
        let ends = "SELECT count(*) WHERE pg_wal_lsn_diff(pg_last_wal_receive_lsn(), '0/0') \
                    % (16 * 1024 * 1024) = 0";
        assert_eq!(count(standby, ends).await, 1, "it ends within a segment");
    }
}

/// The leader dies in the middle of a record, of which node 3 has the beginning.
/// Node 2 leads on from the last whole one. So node 3 is past the fork and has
/// nothing to undo: `pg_rewind` finds no record there.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_standby_with_half_a_record_follows_where_it_stands() {
    goes_on_from_half_a_record(false).await;
}

/// What it has of the record ends with a segment. `PostgreSQL` reads all that as
/// it starts, and then asks for the next segment and for nothing else. The new
/// leader has yet to write that far.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn so_does_one_whose_half_ends_with_a_segment() {
    goes_on_from_half_a_record(true).await;
}

async fn goes_on_from_half_a_record(with_a_segment: bool) {
    let dir = tempfile::tempdir().unwrap();
    let [first, second, mut third] = [1, 2, 3].map(|id| config(dir.path(), id));
    let programs = dir.path().join("programs");
    programs_that_tell_of_a_clone(&third.pg_bin_dir, &programs);
    third.pg_bin_dir.clone_from(&programs);
    let server = primary(&first).await;
    let mut successor = supervisor(second.clone());
    let mut standby = supervisor(third.clone());
    for (id, node) in [(2, &mut successor), (3, &mut standby)] {
        server.create_replication_slot(id).await.unwrap();
        let stays = Deposal::never();
        let follows = node.demote(address(&first), TERMS, stays);
        follows.await.unwrap();
    }
    std::fs::remove_file(programs.join("cloned")).unwrap();
    insert(&server, 0..3).await;
    // A recovery that is to end where it is consistent does so after a commit,
    // or as it reads the next record. So no commit is to be the last.
    let no_commit = "SELECT pg_logical_emit_message(false, '', 'x')";
    server.execute_sql(no_commit).await.unwrap();
    stops_in_a_record(&server, &first, &standby, with_a_segment).await;
    crash(server, &first);

    successor.promote("").await.unwrap();
    successor.set_readonly(false).await.unwrap();
    successor.create_replication_slot(3).await.unwrap();
    insert(&successor, 3..6).await;
    let half = "SELECT count(*) WHERE pg_last_wal_receive_lsn() > pg_last_wal_replay_lsn()";
    assert_eq!(count(&standby, half).await, 1, "the record was whole");
    let kept = third.pg_data_dir.join("kept");
    std::fs::write(&kept, "").unwrap();
    comes_to_follow(&mut standby, &successor, address(&second)).await;
    assert!(kept.exists(), "its directory was replaced");
    assert!(!programs.join("cloned").exists(), "it was cloned");
    assert_eq!(count(&standby, "SELECT count(*) FROM t").await, 6);
    standby.stop().await.unwrap();
    successor.stop().await.unwrap();
}

/// How the old timeline ends on a standby that is promoted.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LastWal {
    Replayed,
    /// Replay is paused behind it.
    Received,
    /// Its last record is there up to the middle.
    CutShort,
}

/// The rest of the segment `standby` receives is gone from the middle of the
/// long record that begins at `from`. It starts on that, following nobody.
async fn cut_short(
    standby: &mut Supervisor,
    config: &SupervisorConfig,
    segment: &str,
    from: WalEnd,
) {
    let received = settles(standby).await;
    standby.stop().await.unwrap();
    let at = usize::try_from(from.lsn % (16 << 20)).unwrap() + LONG_RECORD / 2;
    let path = config.pg_data_dir.join("pg_wal").join(segment);
    let mut wal = std::fs::read(&path).unwrap();
    wal[at..].fill(0);
    std::fs::write(&path, wal).unwrap();
    standby.start().await.unwrap();
    assert!(settles(standby).await < received, "nothing was cut");
}

const LONG_RECORD: usize = 100_000;

/// What `config`'s control file says of its last checkpoint.
fn checkpoint_timeline(config: &SupervisorConfig) -> u32 {
    let control = Command::new(config.pg_bin_dir.join("pg_controldata"))
        .arg(&config.pg_data_dir)
        .output()
        .unwrap();
    let control = String::from_utf8(control.stdout).unwrap();
    let named = "Latest checkpoint's TimeLineID:";
    let timeline = control.lines().find_map(|line| line.strip_prefix(named));
    timeline.unwrap().trim().parse().unwrap()
}

/// Its checkpointer is held for good, so its control file goes on naming the
/// timeline it leaves. It takes writes then.
async fn promoted_without_a_checkpoint(standby: &mut Supervisor) {
    let checkpointer = "SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'";
    signal("STOP", count(standby, checkpointer).await);
    standby.promote("").await.unwrap();
    standby.set_readonly(false).await.unwrap();
}

/// Node 2 crashes before its first checkpoint since it was promoted, and has to
/// recover in place. Its WAL goes over to the new timeline. With archiving the
/// old one's last file has another name by then, and where the fork is between
/// two files none follows it.
#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_new_primary_that_recovers_in_place_claims_what_it_held() {
    for (archives, between_files, damaged) in [
        (false, false, true),
        (true, false, true),
        (false, true, true),
        (false, false, false),
        (true, false, false),
        (false, true, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let [first, mut second] = [config(dir.path(), 1), config(dir.path(), 2)];
        if archives {
            let archive = dir.path().join("archive");
            std::fs::create_dir(&archive).unwrap();
            second.wal_archive_dir = Some(archive);
        }
        let server = primary(&first).await;
        server.create_replication_slot(2).await.unwrap();
        let mut successor = supervisor(second.clone());
        let follows = successor.demote(address(&first), TERMS, Deposal::never());
        follows.await.unwrap();
        successor.set_sync_standby_names("").await.unwrap();
        opens_many_subtransactions(&server, &first).await;
        let replayed = "SELECT count(*) FROM pg_stat_replication \
                        WHERE state = 'streaming' AND replay_lsn >= pg_current_wal_lsn()";
        until_one(&server, replayed).await;
        successor.execute_sql("CHECKPOINT").await.unwrap();
        if between_files {
            for unasked in ["checkpointer", "background writer"] {
                let pid =
                    format!("SELECT pid FROM pg_stat_activity WHERE backend_type = '{unasked}'");
                signal("STOP", count(&server, &pid).await);
            }
            server.execute_sql("SELECT pg_switch_wal()").await.unwrap();
            until_one(&server, replayed).await;
        }
        promoted_without_a_checkpoint(&mut successor).await;
        let history = second.pg_data_dir.join("pg_wal/00000002.history");
        let history = std::fs::read_to_string(history).unwrap();
        let fork = history.split_whitespace().nth(1).unwrap();
        assert_eq!(fork.ends_with("000000"), between_files, "{fork}");
        insert(&successor, 1_000..1_100).await;
        let confirmed = wal_end(&successor).await;
        assert_eq!(confirmed.timeline, 2);
        let segment = segment(&successor).await;
        crash(successor, &second);
        assert_eq!(checkpoint_timeline(&second), 1, "it had its checkpoint");
        if damaged {
            damage_commit(&second, &segment, 0);
        }

        let what = format!("archives {archives}, between {between_files}, damaged {damaged}");
        let mut successor = supervisor(second);
        let started = tokio::time::timeout(Duration::from_secs(60), successor.start()).await;
        assert!(started.is_ok(), "never took a session: {what}");
        started.unwrap().unwrap();
        let count = count(&successor, "SELECT count(*) FROM t").await;
        assert_eq!(count, 100 - u32::from(damaged), "{what}");
        successor.set_sync_standby_names(NO_STANDBY).await.unwrap();
        for claimed in [settles(&successor).await, wal_end(&successor).await] {
            if damaged {
                assert!(claimed < confirmed, "{what}: {claimed:?} of {confirmed:?}");
            } else {
                assert_eq!(claimed, confirmed, "{what}");
            }
        }
        successor.stop().await.unwrap();
        crash(server, &first);
    }
}

/// Node 2 is promoted and takes a write, and crashes before its first
/// checkpoint since. Its control file names the timeline it left, so the newest
/// one it has a history of is its own.
async fn keeps_its_promotion(last: LastWal, archives: bool) {
    let dir = tempfile::tempdir().unwrap();
    let [first, mut second] = [config(dir.path(), 1), config(dir.path(), 2)];
    if archives {
        let archive = dir.path().join("archive");
        std::fs::create_dir(&archive).unwrap();
        second.wal_archive_dir = Some(archive);
    }
    let mut server = primary(&first).await;
    server.create_replication_slot(2).await.unwrap();
    let mut successor = supervisor(second.clone());
    let stays = Deposal::never();
    let follows = successor.demote(address(&first), TERMS, stays);
    follows.await.unwrap();
    // Its commits are to wait for nobody, and a checkpointer that is held does
    // not say so. It reads that before it serves the next request.
    successor.set_sync_standby_names("").await.unwrap();
    successor.execute_sql("CHECKPOINT").await.unwrap();
    let streams = "SELECT count(*) FROM pg_stat_replication \
                   WHERE state = 'streaming' AND flush_lsn >= pg_current_wal_lsn()";
    insert(&server, 0..3).await;
    until_one(&server, streams).await;
    let mut rows = 3;
    if last != LastWal::Replayed {
        let caught_up = "SELECT count(*) FROM (SELECT count(*) AS rows FROM t) AS t WHERE rows = 3";
        until_one(&successor, caught_up).await;
        let pause = "SELECT pg_wal_replay_pause()";
        successor.execute_sql(pause).await.unwrap();
        let paused = "SELECT count(*) WHERE pg_get_wal_replay_pause_state() = 'paused'";
        until_one(&successor, paused).await;
        let from = wal_end(&server).await;
        if last == LastWal::Received {
            insert(&server, 3..6).await;
            rows = 6;
        } else {
            let long =
                format!("SELECT pg_logical_emit_message(true, '', repeat('x', {LONG_RECORD}))");
            server.execute_sql(&long).await.unwrap();
        }
        until_one(&server, streams).await;
        let behind = "SELECT count(*) WHERE pg_last_wal_replay_lsn() < pg_last_wal_receive_lsn()";
        assert_eq!(count(&successor, behind).await, 1, "replay is not held");
        if last == LastWal::CutShort {
            let segment = segment(&server).await;
            successor.take_wal_only_from(None).await.unwrap();
            cut_short(&mut successor, &second, &segment, from).await;
        }
    }

    promoted_without_a_checkpoint(&mut successor).await;
    insert(&successor, 10..11).await;
    crash(successor, &second);
    assert_eq!(checkpoint_timeline(&second), 1, "it had its checkpoint");
    let pg_wal = second.pg_data_dir.join("pg_wal");
    let partial = || {
        let mut files = std::fs::read_dir(&pg_wal).unwrap();
        files.any(|file| file.unwrap().path().extension() == Some("partial".as_ref()))
    };
    assert_eq!(
        partial(),
        archives,
        "how the old timeline's last file is named"
    );

    let mut successor = supervisor(second.clone());
    let started = tokio::time::timeout(Duration::from_secs(60), successor.start()).await;
    started.expect("never took a session").unwrap();
    assert!(
        pg_wal.join("00000002.history").exists(),
        "forgot its own promotion"
    );
    let written = "SELECT count(*) FROM t WHERE id = 10";
    until_one(&successor, written).await;
    let all = count(&successor, "SELECT count(*) FROM t").await;
    assert_eq!(all, rows + 1);
    successor.stop().await.unwrap();
    server.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn a_primary_that_crashed_before_its_first_checkpoint_keeps_its_promotion() {
    for archives in [false, true] {
        keeps_its_promotion(LastWal::Replayed, archives).await;
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn so_does_one_promoted_while_its_replay_was_paused() {
    for archives in [false, true] {
        keeps_its_promotion(LastWal::Received, archives).await;
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server; see the top of this file"]
async fn so_does_one_promoted_from_a_record_cut_short() {
    for archives in [false, true] {
        keeps_its_promotion(LastWal::CutShort, archives).await;
    }
}
