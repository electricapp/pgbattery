//! `IDENTIFY_SYSTEM` on a physical replication connection to the local server.
//!
//! The one place `PostgreSQL` names the timeline its WAL ends on: a primary
//! answers its flush position on the timeline it writes; a standby its replay
//! position on the timeline it replays, or its receive position when that is
//! on the same timeline. SQL exposes no replay timeline, and the control
//! file's lags until a restartpoint.

use std::time::Duration;

use bytes::BytesMut;
use fallible_iterator::FallibleIterator;
use pgbattery_core::{Error, Result, WalEnd, parse_lsn};
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::{backend, frontend};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::session::{INVALID_PASSWORD, LOCAL};

/// Connect as `user` to the server on `port`, with `password` if it asks for
/// one, and ask where its WAL ends, all within `budget`: a hung postmaster takes the connection into its
/// listen backlog and never answers, and an unbounded wait would stall the
/// caller's pass along with the liveness probe that runs after it.
///
/// # Errors
/// `PostgresNotReady` when nothing accepts the connection, the server
/// refuses it (still starting, shutting down), or the exchange outlasts
/// `budget`; `Postgres` for a password it refuses, and any other answer that is
/// not a timeline and a position.
pub(crate) async fn identify_system(
    port: u16,
    user: &str,
    password: &str,
    application_name: &str,
    budget: Duration,
) -> Result<WalEnd> {
    tokio::time::timeout(budget, exchange(port, user, password, application_name))
        .await
        .map_err(|_| {
            Error::PostgresNotReady(format!(
                "IDENTIFY_SYSTEM was not answered within {} ms",
                budget.as_millis()
            ))
        })?
}

async fn exchange(port: u16, user: &str, password: &str, application_name: &str) -> Result<WalEnd> {
    let stream = TcpStream::connect((LOCAL, port))
        .await
        .map_err(|e| Error::PostgresNotReady(format!("replication connection: {e}")))?;
    let mut conn = Connection {
        stream,
        inbound: BytesMut::new(),
    };
    let mut out = BytesMut::new();
    frontend::startup_message(
        [
            ("user", user),
            ("database", "postgres"),
            ("replication", "true"),
            ("application_name", application_name),
        ],
        &mut out,
    )?;
    conn.send(&mut out).await?;
    let mut scram = ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());
    loop {
        match conn.next().await? {
            backend::Message::ReadyForQuery(_) => break,
            backend::Message::AuthenticationSasl(offered)
                if offered.mechanisms().any(|name| Ok(name == SCRAM_SHA_256))? =>
            {
                frontend::sasl_initial_response(SCRAM_SHA_256, scram.message(), &mut out)?;
                conn.send(&mut out).await?;
            }
            backend::Message::AuthenticationSaslContinue(body) => {
                scram.update(body.data())?;
                frontend::sasl_response(scram.message(), &mut out)?;
                conn.send(&mut out).await?;
            }
            backend::Message::AuthenticationSaslFinal(body) => scram.finish(body.data())?,
            backend::Message::AuthenticationOk
            | backend::Message::ParameterStatus(_)
            | backend::Message::BackendKeyData(_)
            | backend::Message::NoticeResponse(_) => {}
            backend::Message::ErrorResponse(body) => {
                let text = error_text(&body);
                let sqlstate = error_field(&body, b'C');
                return Err(if sqlstate == INVALID_PASSWORD {
                    Error::Postgres(text)
                } else {
                    Error::PostgresNotReady(text)
                });
            }
            _ => {
                return Err(Error::Postgres(
                    "the replication connection asked for authentication other than \
                     scram-sha-256"
                        .to_string(),
                ));
            }
        }
    }

    frontend::query("IDENTIFY_SYSTEM", &mut out)?;
    conn.send(&mut out).await?;
    let mut end = None;
    loop {
        match conn.next().await? {
            backend::Message::DataRow(row) => end = Some(parse_row(&row)?),
            backend::Message::ReadyForQuery(_) => break,
            backend::Message::ErrorResponse(body) => {
                return Err(Error::Postgres(error_text(&body)));
            }
            _ => {}
        }
    }
    frontend::terminate(&mut out);
    if let Err(e) = conn.send(&mut out).await {
        // The answer is in hand; a failed goodbye changes nothing.
        tracing::debug!(error = %e, "Replication connection did not take its Terminate");
    }
    end.ok_or_else(|| Error::Postgres("IDENTIFY_SYSTEM returned no row".to_string()))
}

struct Connection {
    stream: TcpStream,
    inbound: BytesMut,
}

impl Connection {
    async fn send(&mut self, out: &mut BytesMut) -> Result<()> {
        self.stream.write_all(out).await?;
        out.clear();
        Ok(())
    }

    async fn next(&mut self) -> Result<backend::Message> {
        loop {
            if let Some(message) = backend::Message::parse(&mut self.inbound)? {
                return Ok(message);
            }
            if self.stream.read_buf(&mut self.inbound).await? == 0 {
                return Err(Error::PostgresNotReady(
                    "the server closed the replication connection".to_string(),
                ));
            }
        }
    }
}

/// `systemid | timeline | xlogpos | dbname`, all text.
fn parse_row(row: &backend::DataRowBody) -> Result<WalEnd> {
    let fields: Vec<Option<&[u8]>> = row
        .ranges()
        .map(|range| Ok(range.and_then(|r| row.buffer().get(r))))
        .collect()?;
    let text = |index: usize| {
        fields
            .get(index)
            .copied()
            .flatten()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
    };
    let timeline = text(1).and_then(|t| t.parse().ok());
    let lsn = text(2).and_then(parse_lsn);
    match (timeline, lsn) {
        (Some(timeline), Some(lsn)) => Ok(WalEnd { timeline, lsn }),
        _ => Err(Error::Postgres(format!(
            "IDENTIFY_SYSTEM answered no timeline and position: {:?} {:?}",
            text(1),
            text(2)
        ))),
    }
}

fn error_text(body: &backend::ErrorResponseBody) -> String {
    error_field(body, b'M')
}

fn error_field(body: &backend::ErrorResponseBody, field_type: u8) -> String {
    let mut fields = body.fields();
    let mut value = String::new();
    while let Ok(Some(field)) = fields.next() {
        if field.type_() == field_type {
            value = String::from_utf8_lossy(field.value_bytes()).into_owned();
        }
    }
    value
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use super::*;

    /// A postmaster stopped by `SIGSTOP`: the kernel completes the handshake
    /// into the listen backlog, and nothing ever answers the startup message.
    #[tokio::test]
    async fn a_server_that_never_answers_is_not_ready_rather_than_awaited_forever() {
        let frozen = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = frozen.local_addr().unwrap().port();
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            identify_system(
                port,
                "postgres",
                "",
                "pgbattery-test",
                Duration::from_millis(200),
            ),
        )
        .await;
        assert!(
            matches!(outcome, Ok(Err(Error::PostgresNotReady(_)))),
            "{outcome:?}"
        );
        drop(frozen);
    }
}
