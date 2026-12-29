//! WAL that holds no record.
//!
//! A segment switch zeroes the rest of its segment. With archiving on a server
//! switches once a minute and again as it shuts down, so a tail many segments
//! long can hold a few kilobytes.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::Path;

use super::Supervisor;
use super::controldata::parse_controldata_fields;

/// How a directory lays out its WAL files, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    pub(super) segment: u64,
    pub(super) page: u64,
}

impl Layout {
    pub(super) fn parse(controldata: &str) -> Option<Self> {
        let fields = parse_controldata_fields(controldata);
        let bytes = |field: &str| fields.get(field)?.parse().ok().filter(|bytes| *bytes > 0);
        Some(Self {
            segment: bytes("Bytes per WAL segment")?,
            page: bytes("WAL block size")?,
        })
    }

    pub(super) fn file_name(self, timeline: u32, number: u64) -> String {
        let per_file_id = (1 << 32) / self.segment;
        let (id, segment) = (number / per_file_id, number % per_file_id);
        format!("{timeline:08X}{id:08X}{segment:08X}")
    }

    /// How much of the segment in `path` a switch left empty: every page from
    /// the first that is zero throughout. A page with WAL on it has a header.
    fn padding_in(self, path: &Path) -> io::Result<u64> {
        let file = File::open(path)?;
        if file.metadata()?.len() != self.segment {
            return Ok(0);
        }
        let mut page = vec![0; usize::try_from(self.page).map_err(io::Error::other)?];
        let (mut used, mut empty) = (0, self.segment / self.page);
        while used < empty {
            let middle = used.midpoint(empty);
            file.read_exact_at(&mut page, middle * self.page)?;
            if page.iter().all(|byte| *byte == 0) {
                empty = middle;
            } else {
                used = middle + 1;
            }
        }
        Ok(self.segment - empty * self.page)
    }
}

impl Supervisor {
    /// How much of this node's WAL from `from` to `to` holds no record. What
    /// its files do not show counts as WAL.
    pub(super) async fn padding_between(&self, from: u64, to: u64) -> u64 {
        let layout = self.controldata().await.ok();
        let layout = layout.as_deref().and_then(Layout::parse);
        let (Some(layout), Some(history)) = (layout, self.own_history().await) else {
            return 0;
        };
        let pg_wal = self.config.pg_data_dir.join("pg_wal");
        let read = tokio::task::spawn_blocking(move || {
            // The one the WAL ends in was never switched from.
            let left = from / layout.segment..to / layout.segment;
            let padding = left.map(|number| {
                let end = (number + 1) * layout.segment;
                let name = layout.file_name(history.timeline_before(end), number);
                let padding = layout.padding_in(&pg_wal.join(name));
                padding.unwrap_or(0).min(end - from)
            });
            padding.sum()
        });
        read.await.unwrap_or(0)
    }
}

#[cfg(test)]
#[path = "../../tests/ports/mod.rs"]
mod ports;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use pgbattery_core::constants::PG_REWIND_DIVERGENCE_THRESHOLD_BYTES;
    use pgbattery_core::{Error, PgAuthMode, WalEnd, WalLevel};

    use super::super::fakes::supervisor_running;
    use super::super::standing::{Divergence, WalStanding};
    use super::super::{Deposal, FollowTerms, InMemory, LineageTerm, SupervisorConfig};
    use super::*;

    const SEGMENT: u64 = 16 * 1024 * 1024;
    const LAYOUT: Layout = Layout {
        segment: SEGMENT,
        page: 8_192,
    };

    /// A segment with WAL on its first `used` pages.
    fn write_segment(path: PathBuf, used: usize) {
        let mut bytes = vec![0_u8; usize::try_from(SEGMENT).unwrap()];
        for page in bytes.chunks_mut(8_192).take(used) {
            page[..2].copy_from_slice(&0xD118_u16.to_ne_bytes());
        }
        std::fs::write(path, bytes).unwrap();
    }

    #[test]
    fn a_segment_is_named_as_postgresql_names_it() {
        assert_eq!(LAYOUT.file_name(1, 2), "000000010000000000000002");
        assert_eq!(LAYOUT.file_name(0x1A, 0x1_FF), "0000001A00000001000000FF");
        let megabyte = Layout {
            segment: 1024 * 1024,
            ..LAYOUT
        };
        assert_eq!(megabyte.file_name(1, 0x1000), "000000010000000100000000");
    }

    #[test]
    fn only_whole_empty_pages_are_padding() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segment");
        for (used, padding) in [(0, SEGMENT), (1, SEGMENT - 8_192), (2_048, 0)] {
            write_segment(path.clone(), used);
            assert_eq!(LAYOUT.padding_in(&path).unwrap(), padding, "{used} pages");
        }
        std::fs::write(&path, [0; 8_192]).unwrap();
        assert_eq!(LAYOUT.padding_in(&path).unwrap(), 0, "not a whole segment");
    }

    /// A stopped node: on timeline 1 up to 0/3000100, on 2 up to 0/6000090.
    fn stopped_node(dir: &Path) -> Supervisor {
        let supervisor = supervisor_running(
            dir,
            &[(
                "pg_controldata",
                "echo 'Database cluster state: shut down'\n\
                 echo 'Latest checkpoint location: 0/6000090'\n\
                 echo \"Latest checkpoint's TimeLineID: 2\"\n\
                 echo 'WAL block size: 8192'\n\
                 echo 'Bytes per WAL segment: 16777216'",
            )],
        );
        let data = dir.join("data");
        std::fs::write(data.join("PG_VERSION"), "").unwrap();
        std::fs::create_dir(data.join("pg_wal")).unwrap();
        let history = "1\t0/3000100\tno recovery target specified\n";
        std::fs::write(data.join("pg_wal/00000002.history"), history).unwrap();
        supervisor
    }

    /// Archiving had this node leave three segments after a page each. What
    /// it would lose is those pages and not the three segments.
    #[tokio::test]
    async fn a_tail_of_nearly_empty_segments_is_no_loss() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = stopped_node(dir.path());
        let pg_wal = dir.path().join("data/pg_wal");
        let fork = WalEnd {
            timeline: 1,
            lsn: 0x0300_0100,
        };
        let held = 0x0600_0090;
        let judge = || supervisor.judge_discard(held, fork, 1);

        // Nothing to read says nothing of what is lost.
        assert!(matches!(
            judge().await,
            Err(Error::RewindDataLossRisk { divergence_bytes, .. }) if divergence_bytes == held - fork.lsn
        ));
        // Timeline 2 took over the segment 1 ended in.
        for number in 3..6 {
            write_segment(pg_wal.join(LAYOUT.file_name(2, number)), 1);
        }
        judge().await.unwrap();

        // The same three segments, two of them full.
        for number in 3..5 {
            write_segment(pg_wal.join(LAYOUT.file_name(2, number)), 2_048);
        }
        assert!(matches!(
            judge().await,
            Err(Error::RewindDataLossRisk { divergence_bytes, .. })
                if divergence_bytes == held - fork.lsn - (SEGMENT - 8_192)
        ));
    }

    const TERMS: FollowTerms = FollowTerms {
        async_through: 1,
        lineage: LineageTerm::Unenforced,
    };

    fn real_node(dir: &Path, node_id: u64) -> Supervisor {
        let config = SupervisorConfig {
            pg_bin_dir: std::env::var_os("PGBATTERY_PG_BIN_DIR").unwrap().into(),
            pg_data_dir: dir.join(format!("node{node_id}")),
            pg_port: ports::for_a_server(),
            pg_user: "postgres".to_string(),
            wal_level: WalLevel::Replica,
            node_id,
            pg_auth_mode: PgAuthMode::Trust,
            wal_archive_dir: Some(dir.join(format!("archive{node_id}"))),
        };
        Supervisor::new(config, Arc::new(InMemory::default()))
    }

    /// A primary whose successor forked, and that left two segments early since:
    /// one as `archive_timeout` has it do, and one, after writing `megabytes`,
    /// at a clean stop. Returns it, the successor and how much it wrote.
    async fn deposed(dir: &Path, megabytes: u32) -> (Supervisor, Supervisor, u64) {
        let (mut old, mut new) = (real_node(dir, 1), real_node(dir, 2));
        std::fs::create_dir(old.data_dir()).unwrap();
        old.initialize().await.unwrap();
        old.start().await.unwrap();
        old.set_readonly(false).await.unwrap();
        // A vacuum would write WAL of its own.
        let table = "CREATE TABLE t (v text) WITH (autovacuum_enabled = off)";
        old.execute_sql(table).await.unwrap();
        old.stop().await.unwrap();

        let copied = std::process::Command::new("cp")
            .arg("-a")
            .args([old.data_dir(), new.data_dir()])
            .status();
        assert!(copied.unwrap().success());
        new.ensure_standby_signal().await.unwrap();
        new.start().await.unwrap();
        new.promote("").await.unwrap();
        new.set_readonly(false).await.unwrap();
        new.create_replication_slot(1).await.unwrap();
        let write = "INSERT INTO t VALUES ('of the successor')";
        new.execute_sql(write).await.unwrap();

        old.start().await.unwrap();
        old.set_readonly(false).await.unwrap();
        old.execute_sql("SELECT pg_switch_wal()").await.unwrap();
        let before = old.wal_end().await.unwrap().unwrap();
        let rows = megabytes * 1_000;
        old.execute_sql(&format!(
            "INSERT INTO t SELECT repeat('w', 1000) FROM generate_series(1, {rows})"
        ))
        .await
        .unwrap();
        let written = old.wal_end().await.unwrap().unwrap().lsn - before.lsn;
        old.stop().await.unwrap();
        old.start().await.unwrap();
        (old, new, written)
    }

    fn address(node: &Supervisor) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], node.local_psql_params().1))
    }

    /// As a running primary; as a build that takes the padding for WAL leaves
    /// it, a standby of nobody; and as this build then finds it, stopped.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL"]
    async fn a_node_past_the_fork_by_padding_is_let_back_in() {
        for (megabytes, refused, stopped) in
            [(1, false, false), (14, true, false), (14, true, true)]
        {
            let dir = tempfile::tempdir().unwrap();
            let (mut old, mut new, written) = deposed(dir.path(), megabytes).await;
            let leader = address(&new);
            let WalStanding::Past(Divergence { held, fork }) = old.standing_against(leader).await
            else {
                panic!("the old primary did not diverge");
            };
            let apart = held.lsn - fork.lsn;
            println!("wrote {written} bytes, and ends {apart} past the fork");
            assert!(written < PG_REWIND_DIVERGENCE_THRESHOLD_BYTES);
            assert!(apart > PG_REWIND_DIVERGENCE_THRESHOLD_BYTES);
            if refused {
                old.follow_nobody().await.unwrap();
            }
            if stopped {
                old.stop().await.unwrap();
            }

            old.demote(leader, TERMS, Deposal::never()).await.unwrap();
            let catches_up = async {
                while !matches!(
                    old.execute_sql("SELECT v FROM t")
                        .await
                        .as_deref()
                        .map(str::trim),
                    Ok("of the successor")
                ) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            let caught_up = tokio::time::timeout(Duration::from_secs(30), catches_up).await;
            caught_up.expect("it has the successor's rows and none of its own");
            assert!(old.is_in_recovery().await.unwrap());
            old.stop().await.unwrap();
            new.stop().await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL"]
    async fn more_writes_than_the_rpo_keep_a_node_out() {
        let dir = tempfile::tempdir().unwrap();
        let (mut old, mut new, written) = deposed(dir.path(), 17).await;
        assert!(written > PG_REWIND_DIVERGENCE_THRESHOLD_BYTES);
        // The first pass finds a primary, the next a standby of nobody.
        for _ in 0..2 {
            let refused = old.demote(address(&new), TERMS, Deposal::never()).await;
            let Err(Error::RewindDataLossRisk {
                divergence_bytes, ..
            }) = refused
            else {
                panic!("not refused: {refused:?}");
            };
            println!("wrote {written} bytes, and is refused over {divergence_bytes}");
            assert!((written..written + 1024 * 1024).contains(&divergence_bytes));
        }
        let rows = old.execute_sql("SELECT count(*) FROM t").await.unwrap();
        assert_eq!(rows.trim(), "17000");
        old.stop().await.unwrap();
        new.stop().await.unwrap();
    }
}
