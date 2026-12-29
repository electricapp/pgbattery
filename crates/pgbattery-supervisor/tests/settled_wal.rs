//! What a node answers a new leader, against a real `PostgreSQL`: once it has
//! said where its WAL ends, it confirms no commit of an older leader.
//!
//! `PGBATTERY_PG_BIN_DIR=/usr/lib/postgresql/18/bin \
//!  cargo test -p pgbattery-supervisor --test settled_wal -- --ignored`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]

mod ports;

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pgbattery_core::{PgAuthMode, WalEnd, WalLevel};
use pgbattery_supervisor::{
    Deposal, FollowTerms, InMemory, LineageTerm, NO_STANDBY, SettledWal, Supervisor,
    SupervisorConfig,
};
use tokio::task::JoinHandle;

/// Ends a hang. Nothing here is judged by how long it takes.
const PATIENCE: Duration = Duration::from_secs(60);

/// Asked of a primary: its commits wait for the standby, which streams.
const COUNTS_THE_STANDBY: &str =
    "SELECT count(*) = 1 FROM pg_stat_replication WHERE sync_state = 'sync'";

/// Nobody listens there: the new leader has yet to open.
const NEW_LEADER: ([u8; 4], u16) = ([127, 0, 0, 1], 1);

const TERMS: FollowTerms = FollowTerms {
    async_through: 0,
    lineage: LineageTerm::Unenforced,
};

fn supervisor(config: SupervisorConfig) -> Supervisor {
    Supervisor::new(config, Arc::new(InMemory::default()))
}

/// A primary, and the standby it waits for on every commit.
struct Pair {
    primary: Supervisor,
    standby: Supervisor,
    primary_addr: SocketAddr,
    configs: [SupervisorConfig; 2],
    _dir: tempfile::TempDir,
}

fn config(dir: &Path, node_id: u64) -> SupervisorConfig {
    let bin = std::env::var("PGBATTERY_PG_BIN_DIR").expect("PGBATTERY_PG_BIN_DIR is not set");
    let port = ports::for_a_server();
    let pg_data_dir = dir.join(format!("node{node_id}"));
    std::fs::create_dir(&pg_data_dir).unwrap();
    SupervisorConfig {
        pg_bin_dir: bin.into(),
        pg_data_dir,
        pg_port: port,
        pg_user: "postgres".to_string(),
        wal_level: WalLevel::Replica,
        node_id,
        pg_auth_mode: PgAuthMode::Trust,
        wal_archive_dir: None,
    }
}

/// Polls `probe` until it answers true. An error is no answer yet: a standby
/// may still have to replay the table it asks for.
async fn eventually(server: &Supervisor, probe: &str) {
    let started = Instant::now();
    loop {
        let answer = server.execute_sql(probe).await;
        if matches!(&answer, Ok(rows) if rows.trim() == "t") {
            return;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "never: {probe}, last {answer:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl Pair {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let configs = [config(dir.path(), 1), config(dir.path(), 2)];
        let [mut primary, mut standby] = configs.clone().map(supervisor);
        let primary_addr = SocketAddr::from(([127, 0, 0, 1], configs[0].pg_port));
        primary.initialize().await.unwrap();
        primary.start().await.unwrap();
        primary.set_readonly(false).await.unwrap();
        primary.create_replication_slot(2).await.unwrap();
        standby
            .demote(primary_addr, TERMS, Deposal::never())
            .await
            .unwrap();
        for sql in ["CREATE TABLE acked (id int)", "CREATE TABLE held (id int)"] {
            primary.execute_sql(sql).await.unwrap();
        }
        let list = "FIRST 1 (pgbattery_node_2)";
        primary.set_sync_standby_names(list).await.unwrap();
        eventually(&primary, COUNTS_THE_STANDBY).await;
        Self {
            primary,
            standby,
            primary_addr,
            configs,
            _dir: dir,
        }
    }

    /// Runs `sql` on a session of its own.
    fn run(&self, node: usize, sql: &'static str) -> JoinHandle<()> {
        let session = supervisor(self.configs[node].clone());
        tokio::spawn(async move { drop(session.execute_sql(sql).await) })
    }

    /// Commits a write the standby confirms; returns where the WAL ends then.
    async fn acknowledged_write(&self) -> u64 {
        let insert = "INSERT INTO acked VALUES (1)";
        self.primary.execute_sql(insert).await.unwrap();
        self.primary.wal_end().await.unwrap().unwrap().lsn
    }

    /// From here on the standby replays nothing that it receives. One that is
    /// paused before it streams never begins to.
    async fn standby_stops_replaying(&self) {
        eventually(&self.primary, COUNTS_THE_STANDBY).await;
        let pause = "SELECT pg_wal_replay_pause()";
        self.standby.execute_sql(pause).await.unwrap();
        let paused = "SELECT pg_get_wal_replay_pause_state() = 'paused'";
        eventually(&self.standby, paused).await;
    }

    /// The standby leaves the primary for a leader yet to open.
    async fn standby_settles(&self) -> WalEnd {
        let started = Instant::now();
        loop {
            self.standby
                .take_wal_only_from(Some(NEW_LEADER.into()))
                .await
                .unwrap();
            let settled = self.standby.settled_wal(NEW_LEADER.into()).await.unwrap();
            if let SettledWal::Ends(end) = settled {
                return end;
            }
            assert!(started.elapsed() < PATIENCE, "never settled");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Commits on the primary, and waits until that waits for a standby.
    async fn commit_waits(&self) -> JoinHandle<()> {
        let insert = self.run(0, "INSERT INTO acked VALUES (2)");
        let waits = "SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event = 'SyncRep'";
        eventually(&self.primary, waits).await;
        insert
    }

    /// Has the standby follow, trying again what fails as the reconciler does.
    async fn standby_follows_until(&mut self, probe: &str) {
        let follows = async {
            loop {
                drop(
                    self.standby
                        .demote(self.primary_addr, TERMS, Deposal::never())
                        .await,
                );
                if matches!(self.standby.execute_sql(probe).await, Ok(rows) if rows.trim() == "t") {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let follows = tokio::time::timeout(PATIENCE, follows).await;
        follows.expect("it never follows the leader");
    }

    async fn stop(mut self) {
        self.standby.stop().await.unwrap();
        self.primary.stop().await.unwrap();
    }
}

/// `PostgreSQL` speaks of a file that is missing before it has a log, and over
/// an empty one it ends itself by a signal.
async fn a_standby_is_rebuilt_after(damage: fn(&Path) -> std::io::Result<()>) {
    let mut pair = Pair::start().await;
    pair.acknowledged_write().await;
    pair.standby.stop().await.unwrap();
    damage(&pair.configs[1].pg_data_dir.join("global/pg_control")).unwrap();
    let has = "SELECT count(*) = 1 FROM acked";
    pair.standby_follows_until(has).await;
    pair.stop().await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_without_a_control_file_is_rebuilt() {
    a_standby_is_rebuilt_after(|file| std::fs::remove_file(file)).await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_with_an_empty_control_file_is_rebuilt() {
    a_standby_is_rebuilt_after(|file| std::fs::write(file, "")).await;
}

#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_confirms_nothing_once_it_has_said_where_its_wal_ends() {
    for replay in ["idle", "held back by a query", "paused"] {
        let pair = Pair::start().await;
        match replay {
            // An operator lets it: the managed configuration does not.
            "held back by a query" => {
                let lets = "ALTER SYSTEM SET max_standby_streaming_delay = -1";
                pair.standby.execute_sql(lets).await.unwrap();
                pair.standby.reload_config().await.unwrap();
                pair.primary
                    .execute_sql("INSERT INTO held VALUES (1)")
                    .await
                    .unwrap();
                eventually(&pair.standby, "SELECT count(*) = 1 FROM held").await;
                drop(pair.run(1, "SELECT pg_sleep(3600) FROM held"));
                let reads =
                    "SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep'";
                eventually(&pair.standby, reads).await;
                let locks = "ALTER TABLE held ADD COLUMN more int";
                pair.primary.execute_sql(locks).await.unwrap();
            }
            "paused" => pair.standby_stops_replaying().await,
            _ => {}
        }
        let acked = pair.acknowledged_write().await;
        if replay != "idle" {
            let behind = "SELECT pg_last_wal_replay_lsn() < pg_last_wal_receive_lsn()";
            eventually(&pair.standby, behind).await;
        }

        // Replay never goes on, so it settled without waiting for that.
        let end = pair.standby_settles().await;
        assert!(end.lsn >= acked, "replay {replay}: {end:?} lacks {acked}");
        // Only a walsender confirms a commit, and there is none left.
        let gone = "SELECT count(*) = 0 FROM pg_stat_replication";
        eventually(&pair.primary, gone).await;
        let commit = pair.commit_waits().await;
        eventually(&pair.primary, gone).await;
        assert!(!commit.is_finished(), "confirmed after the answer");
        pair.stop().await;
    }
}

/// Startup ends a walreceiver by itself once the primary is no longer the one
/// configured, and may do so just before the signal.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_receiver_that_ends_before_its_signal_has_ended() {
    let mut pair = Pair::start().await;
    let SupervisorConfig {
        pg_bin_dir,
        pg_data_dir,
        ..
    } = pair.configs[1].clone();
    let late = tempfile::tempdir().unwrap();
    let pg_ctl = late.path().join("pg_ctl");
    let script = format!(
        "#!/bin/sh\n\
         if [ \"$1\" = kill ]; then\n\
           kill \"$3\"; while kill -0 \"$3\" 2>/dev/null; do sleep 0.01; done\n\
         fi\n\
         exec {}/pg_ctl \"$@\"\n",
        pg_bin_dir.display()
    );
    std::fs::write(&pg_ctl, script).unwrap();
    std::fs::set_permissions(&pg_ctl, std::fs::Permissions::from_mode(0o755)).unwrap();
    let late = late.path().to_path_buf();
    pair.standby.retarget_paths(late, pg_data_dir);

    pair.standby_settles().await;
    pair.stop().await;
}

/// Its replay position says less than it holds, and it has received nothing
/// since it started.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_restarted_standby_answers_only_once_it_has_replayed_its_wal() {
    let mut pair = Pair::start().await;
    pair.standby_stops_replaying().await;
    let acked = pair.acknowledged_write().await;
    // A pause ends with the server, and this is read by the next one.
    let delay = "ALTER SYSTEM SET recovery_min_apply_delay = '1h'";
    pair.standby.execute_sql(delay).await.unwrap();
    pair.standby
        .take_wal_only_from(Some(NEW_LEADER.into()))
        .await
        .unwrap();
    pair.standby.stop().await.unwrap();
    pair.standby.start().await.unwrap();
    for _ in 0..20 {
        let settled = pair.standby.settled_wal(NEW_LEADER.into()).await.unwrap();
        assert_eq!(settled, SettledWal::Replaying, "acknowledged up to {acked}");
    }
    let no_delay = "ALTER SYSTEM RESET recovery_min_apply_delay";
    pair.standby.execute_sql(no_delay).await.unwrap();
    pair.standby.reload_config().await.unwrap();
    let end = pair.standby_settles().await;
    assert!(end.lsn >= acked, "{end:?} lacks {acked}");
    pair.stop().await;
}

/// The stopped standby had begun to receive timeline 2, which leaves the first
/// where its WAL ends, and was cut off eight pages short of that.
fn cut_short(pg_wal: &Path, fork: WalEnd) {
    const PAGE: u64 = 8_192;
    const SEGMENT: u64 = 16 << 20;
    assert_eq!(fork.timeline, 1);
    let history = format!("1\t0/{:X}\tno recovery target specified\n", fork.lsn);
    std::fs::write(pg_wal.join("00000002.history"), history).unwrap();
    let written = usize::try_from((fork.lsn % SEGMENT / PAGE - 8) * PAGE).unwrap();
    let number = format!("{:016X}", fork.lsn / SEGMENT);
    let mut segment = std::fs::read(pg_wal.join(format!("00000001{number}"))).unwrap();
    segment[written..].fill(0);
    std::fs::write(pg_wal.join(format!("00000002{number}")), segment).unwrap();
}

/// Its old leader is gone and a new one waits for its answer. All it confirmed
/// is on its own disk. Left to itself, `PostgreSQL` refuses such a directory or
/// waits for a primary on it.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_cut_off_before_a_fork_answers_from_its_own_wal() {
    for replays_from in ["before the cut", "behind the cut"] {
        let mut pair = Pair::start().await;
        pair.primary.execute_sql("CHECKPOINT").await.unwrap();
        let much = "INSERT INTO acked SELECT generate_series(10, 30000)";
        pair.primary.execute_sql(much).await.unwrap();
        let acked = pair.acknowledged_write().await;
        // The last record is a checkpoint after an orderly stop.
        let mode = if replays_from == "behind the cut" {
            "fast"
        } else {
            "immediate"
        };
        let stop = Command::new(pair.configs[0].pg_bin_dir.join("pg_ctl"))
            .args(["stop", "-m", mode, "-D"])
            .arg(&pair.configs[0].pg_data_dir)
            .status();
        assert!(stop.unwrap().success());
        let fork = pair.standby_settles().await;
        pair.standby.stop().await.unwrap();
        cut_short(&pair.configs[1].pg_data_dir.join("pg_wal"), fork);

        let start = tokio::time::timeout(PATIENCE, pair.standby.start()).await;
        start.expect("it waits for a primary").unwrap();
        let end = pair.standby_settles().await;
        assert!(end.lsn >= acked, "{replays_from}: {end:?} lacks {acked}");
        pair.standby.stop().await.unwrap();
    }
}

fn copy(from: &Path, to: &Path) {
    let copied = Command::new("cp").arg("-a").args([from, to]).status();
    assert!(copied.unwrap().success());
}

/// It had flushed the last write and replayed none of it. Restored from an
/// older backup, it answers with all it confirmed, leads with none of it, and
/// confirms nothing before it has all of that again.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_put_back_to_a_backup_answers_with_what_it_confirmed() {
    let mut pair = Pair::start().await;
    let data = pair.configs[1].pg_data_dir.clone();
    let backup = data.with_extension("backup");
    pair.standby.stop().await.unwrap();
    copy(&data, &backup);
    pair.standby
        .demote(pair.primary_addr, TERMS, Deposal::never())
        .await
        .unwrap();
    pair.standby_stops_replaying().await;
    let acked = pair.acknowledged_write().await;
    let behind = "SELECT pg_last_wal_replay_lsn() < pg_last_wal_receive_lsn()";
    eventually(&pair.standby, behind).await;

    pair.standby.stop_for_restore().await.unwrap();
    std::fs::remove_dir_all(&data).unwrap();
    copy(&backup, &data);
    // Nobody to stream from: what it has is what the backup had.
    pair.primary.stop().await.unwrap();
    pair.standby.start().await.unwrap();
    let leader = NEW_LEADER.into();
    let leaves = pair.standby.take_wal_only_from(Some(leader));
    leaves.await.unwrap();
    // Once it has replayed the backup it is sure that it has no more.
    let started = Instant::now();
    let end = loop {
        match pair.standby.settled_wal(leader).await.unwrap() {
            SettledWal::Gone(Some(end)) => break end,
            SettledWal::GaveUp(end) => assert!(end.lsn >= acked, "{end:?} lacks {acked}"),
            settled => panic!("{settled:?} of a backup"),
        }
        assert!(started.elapsed() < PATIENCE, "never sure of what it has");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(end.lsn >= acked, "{end:?} lacks {acked}");
    let held = format!("SELECT pg_last_wal_replay_lsn() < '0/{acked:X}'::pg_lsn");
    eventually(&pair.standby, &held).await;
    assert_eq!(pair.standby.wal_end().await.unwrap(), None);

    pair.primary.start().await.unwrap();
    pair.primary.set_readonly(false).await.unwrap();
    loop {
        // In this order: whether it counts, and then what it has.
        let counts = pair.primary.execute_sql(COUNTS_THE_STANDBY).await.unwrap();
        if counts.trim() == "t" {
            break;
        }
        pair.standby
            .demote(pair.primary_addr, TERMS, Deposal::never())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(pair.standby.given_up().await.unwrap(), None);
    assert!(pair.standby.wal_end().await.unwrap().unwrap() >= end);
    pair.acknowledged_write().await;
    pair.stop().await;
}

/// The programs in `bin`, but for a `pg_rewind` whose source dies as it ends,
/// and with it all WAL of timeline 2: what a source writes while it is copied is
/// not in the copy either.
fn programs_that_lose_the_source(bin: &Path, source: &Path) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for program in std::fs::read_dir(bin).unwrap() {
        let program = program.unwrap();
        if program.file_name() != "pg_rewind" {
            std::os::unix::fs::symlink(program.path(), dir.path().join(program.file_name()))
                .unwrap();
        }
    }
    let (bin, source) = (bin.display(), source.display());
    let script = format!(
        "#!/bin/sh\n\
         {bin}/pg_rewind \"$@\" || exit\n\
         while [ \"$1\" != -D ]; do shift; done\n\
         {bin}/pg_ctl stop -m immediate -D {source}\n\
         rm \"$2\"/pg_wal/00000002????????????????\n"
    );
    let pg_rewind = dir.path().join("pg_rewind");
    std::fs::write(&pg_rewind, script).unwrap();
    std::fs::set_permissions(&pg_rewind, std::fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

/// A copy of node 1 is rewound onto node 2, which dies with WAL that the copy
/// would need. Node 1 is as it was. Node 3 leads next.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_node_whose_rewind_loses_its_source_holds_what_it_held() {
    let mut pair = Pair::start().await;
    let [first, second] = pair.configs.clone();
    let third = config(first.pg_data_dir.parent().unwrap(), 3);
    let address = |config: &SupervisorConfig| SocketAddr::from(([127, 0, 0, 1], config.pg_port));
    let (lost, next) = (address(&second), address(&third));
    let mut third = supervisor(third);
    pair.primary.create_replication_slot(3).await.unwrap();
    third
        .demote(pair.primary_addr, TERMS, Deposal::never())
        .await
        .unwrap();
    let acked = pair.acknowledged_write().await;
    eventually(&third, "SELECT count(*) = 1 FROM acked").await;
    third.take_wal_only_from(None).await.unwrap();

    pair.standby.promote("").await.unwrap();
    pair.standby.set_readonly(false).await.unwrap();
    pair.standby.create_replication_slot(1).await.unwrap();
    // It is past the fork then.
    pair.primary.execute_sql("CHECKPOINT").await.unwrap();
    let (bin, data) = (first.pg_bin_dir, first.pg_data_dir);
    let programs = programs_that_lose_the_source(&bin, &second.pg_data_dir);
    pair.primary
        .retarget_paths(programs.path().to_path_buf(), data.clone());
    let rewound =
        tokio::time::timeout(PATIENCE, pair.primary.demote(lost, TERMS, Deposal::never()));
    let rewound = rewound.await.expect("holds the supervisor");
    rewound.expect_err("the copy had all the WAL it needs");
    pair.primary.retarget_paths(bin, data);

    // As the next pass does, for whoever leads by then.
    pair.primary.start().await.unwrap();
    let held = "SELECT count(*) = 1 FROM acked";
    eventually(&pair.primary, held).await;
    let end = pair.primary.wal_end().await.unwrap().unwrap();
    assert!(end.lsn >= acked, "{end:?} lacks {acked}");
    assert_eq!(pair.primary.given_up().await.unwrap(), None);

    third.prepare_promotion_onto(3).await.unwrap();
    third.promote("").await.unwrap();
    third.set_readonly(false).await.unwrap();
    third.create_replication_slot(1).await.unwrap();
    pair.primary
        .demote(next, TERMS, Deposal::never())
        .await
        .unwrap();
    eventually(&pair.primary, "SELECT count(*) = 1 FROM acked").await;
    assert_eq!(pair.primary.given_up().await.unwrap(), None);
    third
        .execute_sql("INSERT INTO acked VALUES (2)")
        .await
        .unwrap();
    eventually(&pair.primary, "SELECT count(*) = 2 FROM acked").await;
    third.stop().await.unwrap();
    pair.stop().await;
}

/// Node 3 leads for a while without a commit that node 2 has and nobody
/// acknowledged, and node 1 is rewound onto it before it leads again. Node 2
/// follows node 1 all along: it hears of both timelines, and is past the fork.
async fn overtaken(pair: &mut Pair) {
    let third = config(pair.configs[0].pg_data_dir.parent().unwrap(), 3);
    let leader = SocketAddr::from(([127, 0, 0, 1], third.pg_port));
    let mut third = supervisor(third);
    pair.primary.create_replication_slot(3).await.unwrap();
    third
        .demote(pair.primary_addr, TERMS, Deposal::never())
        .await
        .unwrap();
    // The fork is inside a segment then. At the start of one there is nothing
    // left of the old timeline to send, and node 2 would not be heard.
    let insert = "INSERT INTO held VALUES (1)";
    pair.primary.execute_sql(insert).await.unwrap();
    eventually(&third, "SELECT count(*) = 1 FROM held").await;
    third.take_wal_only_from(None).await.unwrap();

    let list = "FIRST 2 (pgbattery_node_2, pgbattery_node_3)";
    pair.primary.set_sync_standby_names(list).await.unwrap();
    drop(pair.commit_waits().await);
    eventually(&pair.standby, "SELECT count(*) = 1 FROM acked").await;

    third.promote("").await.unwrap();
    third.set_readonly(false).await.unwrap();
    third.create_replication_slot(1).await.unwrap();
    pair.primary
        .demote(leader, TERMS, Deposal::never())
        .await
        .unwrap();
    eventually(&pair.primary, "SELECT count(*) = 0 FROM acked").await;
    third.stop().await.unwrap();
    pair.primary.promote("").await.unwrap();
    pair.primary.set_readonly(false).await.unwrap();

    let started = Instant::now();
    while pair.standby.newest_timeline_history().await.unwrap() < 3 {
        assert!(started.elapsed() < PATIENCE, "never heard of timeline 3");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Its host goes down so, before a pass has rewound it.
async fn an_overtaken_standby_comes_back_after(stop: &str) {
    let mut pair = Pair::start().await;
    overtaken(&mut pair).await;
    let stopped = Command::new(pair.configs[1].pg_bin_dir.join("pg_ctl"))
        .args(["stop", "-m", stop, "-D"])
        .arg(&pair.configs[1].pg_data_dir)
        .status();
    assert!(stopped.unwrap().success());

    // The leader's WAL goes on well past where that of node 2 ends.
    for sql in [
        "INSERT INTO acked VALUES (3)",
        "INSERT INTO held SELECT generate_series(1, 30000)",
    ] {
        pair.primary.execute_sql(sql).await.unwrap();
    }
    pair.primary.create_replication_slot(2).await.unwrap();
    let slot = "FROM pg_replication_slots WHERE slot_name = 'replica_2'";
    let reserved = format!("SELECT restart_lsn {slot}");
    let reserved = pair.primary.execute_sql(&reserved).await.unwrap();

    pair.standby = supervisor(pair.configs[1].clone());
    pair.standby.start().await.unwrap();
    // Before the first pass it asks nobody for WAL.
    let receivers = "SELECT count(*) = 0 FROM pg_stat_activity WHERE backend_type = 'walreceiver'";
    eventually(&pair.standby, receivers).await;
    let unasked = format!(
        "SELECT NOT active AND restart_lsn = '{}' {slot}",
        reserved.trim()
    );
    eventually(&pair.primary, &unasked).await;
    let has = "SELECT string_agg(id::text, ',') = '3' FROM acked";
    pair.standby_follows_until(has).await;
    pair.stop().await;
}

/// `PostgreSQL` refuses to start towards a timeline that left before the pages
/// here were written.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_stopped_past_a_fork_it_heard_of_comes_back() {
    an_overtaken_standby_comes_back_after("fast").await;
}

/// No page is from past the fork, so it does start, and would take the leader's
/// WAL on top of its own.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_standby_crashed_past_a_fork_it_heard_of_comes_back() {
    an_overtaken_standby_comes_back_after("immediate").await;
}

/// The commit was waiting before the list named nobody, and a standby then
/// receives all of it.
#[tokio::test]
#[ignore = "needs a PostgreSQL"]
async fn a_deposed_primary_confirms_nothing_once_it_counts_no_standby() {
    let mut pair = Pair::start().await;
    pair.standby_settles().await;
    let commit = pair.commit_waits().await;

    pair.primary
        .set_sync_standby_names(NO_STANDBY)
        .await
        .unwrap();
    let SettledWal::Ends(end) = pair.primary.settled_wal(NEW_LEADER.into()).await.unwrap() else {
        panic!("the primary has not settled");
    };
    pair.standby
        .demote(pair.primary_addr, TERMS, Deposal::never())
        .await
        .unwrap();
    let flushed = "SELECT count(*) = 1 FROM pg_stat_replication \
                   WHERE flush_lsn = pg_current_wal_flush_lsn()";
    eventually(&pair.primary, flushed).await;
    assert!(pair.standby.wal_end().await.unwrap().unwrap() >= end);
    // A walsender notes how far a standby came, and only then releases commits.
    // Once it has noted something later it is done with that commit.
    pair.primary.execute_sql("CHECKPOINT").await.unwrap();
    eventually(&pair.primary, flushed).await;
    assert!(!commit.is_finished(), "confirmed by a deposed primary");
    pair.stop().await;
}
