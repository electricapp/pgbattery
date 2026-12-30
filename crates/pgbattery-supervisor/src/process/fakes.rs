//! A supervisor whose `PostgreSQL` programs are shell scripts.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use pgbattery_core::{PgAuthMode, WalLevel};

use super::padding::Layout;
use super::{InMemory, Supervisor, SupervisorConfig};

/// What every stand-in for `pg_controldata` says of the WAL files.
pub(super) const LAYOUT: Layout = Layout {
    segment: 16 * 1_024 * 1_024,
    page: 8_192,
};

/// WAL file `number` of `timeline` in `data`, of full size and with nothing in it.
pub(crate) fn wal_file(data: &Path, timeline: u32, number: u64) {
    let path = data.join("pg_wal").join(LAYOUT.file_name(timeline, number));
    let file = std::fs::File::create(path).unwrap();
    file.set_len(LAYOUT.segment).unwrap();
}

/// Write `script` as `program`, by a process of its own: a file this one has
/// open for writing cannot run while another test's child still holds a copy.
pub(crate) fn stand_in(program: &Path, script: &str) {
    let written = Command::new("sh")
        .args([
            "-c",
            "printf '#!/bin/sh\\n%s\\n' \"$1\" > \"$0\" && chmod +x \"$0\"",
        ])
        .arg(program)
        .arg(script)
        .status()
        .unwrap();
    assert!(written.success());
}

/// A supervisor on `dir/data` that finds each `(name, script)` as a program.
pub(crate) fn supervisor_running(dir: &Path, programs: &[(&str, &str)]) -> Supervisor {
    let pg_data_dir = dir.join("data");
    std::fs::create_dir(&pg_data_dir).unwrap();
    for (name, script) in programs {
        stand_in(&dir.join(name), script);
    }
    let config = SupervisorConfig {
        pg_bin_dir: dir.to_path_buf(),
        pg_data_dir,
        // Nobody listens there.
        pg_port: 1,
        pg_user: "postgres".to_string(),
        wal_level: WalLevel::Replica,
        node_id: 1,
        pg_auth_mode: PgAuthMode::Trust,
        wal_archive_dir: None,
    };
    Supervisor::new(config, Arc::new(InMemory::default()))
}
