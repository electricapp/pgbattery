//! A supervisor whose `PostgreSQL` programs are shell scripts.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use pgbattery_core::{PgAuthMode, WalLevel};

use super::{InMemory, Supervisor, SupervisorConfig};

/// A supervisor on `dir/data` that finds each `(name, script)` as a program.
pub(super) fn supervisor_running(dir: &Path, programs: &[(&str, &str)]) -> Supervisor {
    let pg_data_dir = dir.join("data");
    std::fs::create_dir(&pg_data_dir).unwrap();
    for (name, script) in programs {
        // Written by a process of its own: a file this one has open for writing
        // cannot run while another test's child still holds a copy of it.
        let written = Command::new("sh")
            .args([
                "-c",
                "printf '#!/bin/sh\\n%s\\n' \"$1\" > \"$0\" && chmod +x \"$0\"",
            ])
            .arg(dir.join(name))
            .arg(script)
            .status()
            .unwrap();
        assert!(written.success());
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
