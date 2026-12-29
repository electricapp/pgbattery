//! The password pgbattery logs in with, where libpq has it: in the file that
//! `PGPASSFILE` names, else in `~/.pgpass`.
//!
//! Every program pgbattery starts inherits the environment and reads the file
//! itself, the server's walreceiver included, so no password is on a command
//! line or in `primary_conninfo`. pgbattery reads it at every login of its own
//! and keeps no copy: a password that changes there holds from the next login.

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use pgbattery_core::{Error, RedactedSecret, Result};

/// The database libpq looks up a replication connection by.
pub(crate) const REPLICATION: &str = "replication";

/// What a line of the file is chosen by.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Login<'a> {
    pub(crate) host: &'a str,
    pub(crate) port: u16,
    pub(crate) database: &'a str,
    pub(crate) user: &'a str,
}

/// The password for `login`.
///
/// # Errors
/// There is none, or libpq would not read the file.
pub(crate) async fn password_for(login: Login<'_>) -> Result<RedactedSecret> {
    let path = path()?;
    let text = read(&path).await?;
    password_in(&text, login).ok_or_else(|| {
        Error::Postgres(format!(
            "{} has no password for {} at {}:{}, database {}: add a line \
             hostname:port:database:username:password, such as *:*:*:{}:<password>",
            path.display(),
            login.user,
            login.host,
            login.port,
            login.database,
            login.user,
        ))
    })
}

/// That there is a password for `user` on each of `servers`, for its queries
/// and for replication: one that is missing shows here, and not at the first
/// failover to need it.
///
/// # Errors
/// A password is missing, or libpq would not read the file.
pub async fn check(user: &str, servers: impl IntoIterator<Item = SocketAddr>) -> Result<()> {
    for server in servers {
        for database in ["postgres", REPLICATION] {
            let host = server.ip().to_string();
            let login = Login {
                host: &host,
                port: server.port(),
                database,
                user,
            };
            password_for(login).await?;
        }
    }
    Ok(())
}

fn path() -> Result<PathBuf> {
    let named = std::env::var_os("PGPASSFILE").filter(|name| !name.is_empty());
    named
        .map(PathBuf::from)
        .or_else(|| std::env::home_dir().map(|home| home.join(".pgpass")))
        .ok_or_else(|| {
            Error::Postgres("no PGPASSFILE, and no home directory to have a .pgpass".to_string())
        })
}

/// The file, if libpq reads it too: it passes over one that others may read.
async fn read(path: &Path) -> Result<String> {
    let refused = |why: String| Error::Postgres(format!("password file {}: {why}", path.display()));
    let file = tokio::fs::metadata(path).await;
    let file = file.map_err(|e| refused(e.to_string()))?;
    if !file.is_file() {
        return Err(refused("not a regular file".to_string()));
    }
    let mode = file.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(refused(format!("its mode is {mode:o}, and has to be 600")));
    }
    let text = tokio::fs::read_to_string(path).await;
    text.map_err(|e| refused(e.to_string()))
}

/// The password of the first line for `login`, as libpq's `passwordFromFile`
/// chooses it. It takes an empty one for none.
fn password_in(text: &str, login: Login<'_>) -> Option<RedactedSecret> {
    let port = login.port.to_string();
    let wanted = [login.host, &port, login.database, login.user];
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| {
            let mut rest = line;
            for wanted in wanted {
                let (field, after) = field(rest);
                if field != "*" && unescaped(field) != wanted {
                    return None;
                }
                rest = after?;
            }
            Some(unescaped(field(rest).0))
        })
        .filter(|password| !password.is_empty())
        .map(RedactedSecret::new)
}

/// `line` up to its first `:` that no `\` precedes, and what comes after it.
fn field(line: &str) -> (&str, Option<&str>) {
    let mut escaped = false;
    for (at, byte) in line.bytes().enumerate() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b':' => return (&line[..at], Some(&line[at + 1..])),
            _ => {}
        }
    }
    (line, None)
}

fn unescaped(field: &str) -> String {
    let mut text = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        // A `\` that ends the line stands for itself.
        text.push(if c == '\\' {
            chars.next().unwrap_or(c)
        } else {
            c
        });
    }
    text
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    const LOGIN: Login<'static> = Login {
        host: "10.0.0.1",
        port: 5434,
        database: "replication",
        user: "postgres",
    };

    fn found(text: &str) -> Option<String> {
        password_in(text, LOGIN).map(|password| password.as_str().to_owned())
    }

    #[test]
    fn the_first_line_that_fits_the_login_has_its_password() {
        let one = Some("one".to_string());
        assert_eq!(found("*:*:*:postgres:one"), one);
        assert_eq!(found("10.0.0.1:5434:replication:postgres:one"), one);
        assert_eq!(found("*:*:*:postgres:one\n*:*:*:*:two\n"), one);
        let others = "# *:*:*:*:commented\n\n10.0.0.2:*:*:*:host\n*:5432:*:*:port\n\
                      *:*:postgres:*:database\n*:*:*:app:user\n*:*:*:postgres:one\r\n";
        assert_eq!(found(others), one);
        for none in ["", "10.0.0.1:5434:replication:postgres", "*:*:*:app:one"] {
            assert_eq!(found(none), None, "{none:?}");
        }
    }

    #[test]
    fn a_backslash_takes_the_next_character_for_itself() {
        assert_eq!(found(r"*:*:*:postgres:a\:b\\c"), Some(r"a:b\c".into()));
        assert_eq!(found(r"*:*:*:postgres:ends\"), Some(r"ends\".into()));
        assert_eq!(found(r"*:*:*:post\gres:one"), Some("one".into()));
        assert_eq!(found("*:*:*:postgres:one:more"), Some("one".into()));
        assert_eq!(found(r"\*:*:*:postgres:one"), None, "a host named *");
    }

    /// libpq does not try one, and pgbattery would be refused with it.
    #[test]
    fn an_empty_password_is_none() {
        assert_eq!(found("*:*:*:postgres:"), None);
    }

    /// libpq passes over such a file, so every program would do without it.
    #[tokio::test]
    async fn a_file_others_may_read_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pgpass");
        let allow = |mode| {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        std::fs::write(&path, "*:*:*:postgres:one\n").unwrap();
        allow(0o600);
        assert_eq!(read(&path).await.unwrap(), "*:*:*:postgres:one\n");
        allow(0o640);
        let refused = read(&path).await.unwrap_err().to_string();
        assert!(refused.contains("mode is 640"), "{refused}");
        assert!(read(dir.path()).await.is_err(), "a directory");
        assert!(read(&dir.path().join("none")).await.is_err());
    }
}
