//! The programs this process runs, but for the server itself.
//!
//! One runs for as long as somebody waits for it. Left behind by an operation
//! that was cut short, as by a shutdown, it would go on writing to a data
//! directory that the next process starts on. `clippy.toml` refuses any other
//! way to start one.

use std::io;
use std::process::{ExitStatus, Output, Stdio};

use rustix::process::{Pid, Signal, kill_process_group};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

/// Run `command` to its end.
pub(crate) async fn status(command: &mut Command) -> io::Result<ExitStatus> {
    Running::start(command)?.wait().await
}

/// [`status`], with `input` to read. One that ends without reading it all says
/// why by its status.
pub(crate) async fn status_told(command: &mut Command, input: String) -> io::Result<ExitStatus> {
    let mut running = Running::start(command.stdin(Stdio::piped()))?;
    let pipe = running.child.stdin.take();
    let tell = async {
        if let Some(mut pipe) = pipe
            && let Err(e) = pipe.write_all(input.as_bytes()).await
        {
            tracing::debug!(error = %e, "A program did not read all it was given");
        }
    };
    let (status, ()) = tokio::join!(running.wait(), tell);
    status
}

/// [`status`], and what it wrote.
pub(crate) async fn output(command: &mut Command) -> io::Result<Output> {
    piped(command.stdout(Stdio::piped()).stderr(Stdio::piped())).await
}

/// [`status`], and what it wrote to the pipes it was given.
pub(crate) async fn piped(command: &mut Command) -> io::Result<Output> {
    let mut running = Running::start(command)?;
    let written = (running.child.stdout.take(), running.child.stderr.take());
    let (status, stdout, stderr) =
        tokio::try_join!(running.wait(), all_of(written.0), all_of(written.1))?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

async fn all_of(pipe: Option<impl AsyncRead + Unpin>) -> io::Result<Vec<u8>> {
    let mut read = Vec::new();
    if let Some(mut pipe) = pipe {
        pipe.read_to_end(&mut read).await?;
    }
    Ok(read)
}

/// A program at work. Dropped, it is killed.
#[derive(Debug)]
pub(crate) struct Running {
    pub(crate) child: Child,
    /// Its process group, until it has ended.
    group: Option<Pid>,
}

impl Running {
    #[allow(clippy::disallowed_methods, reason = "every other one starts here")]
    pub(crate) fn start(command: &mut Command) -> io::Result<Self> {
        let child = command.process_group(0).spawn()?;
        let group = child.id().and_then(|pid| i32::try_from(pid).ok());
        Ok(Self {
            child,
            group: group.and_then(Pid::from_raw),
        })
    }

    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait().await?;
        self.group = None;
        Ok(status)
    }

    /// Kill it and whatever it started: the process of `pg_basebackup` that
    /// receives the WAL does not end with the one that started it.
    pub(crate) fn kill(&mut self) {
        if let Some(group) = self.group.take()
            && let Err(e) = kill_process_group(group, Signal::KILL)
        {
            tracing::warn!(?group, error = %e, "Could not kill a program");
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
mod tests {
    use tokio::io::{AsyncBufReadExt, BufReader};

    use super::*;

    /// A program whose child holds its output open for as long as either runs.
    #[tokio::test]
    async fn a_program_cut_short_is_gone_with_what_it_started() {
        let mut command = Command::new("sh");
        command.args(["-c", "tail -f /dev/null & echo started; wait"]);
        command.stdout(Stdio::piped()).stderr(Stdio::null());
        let mut running = Running::start(&mut command).unwrap();
        let mut said = BufReader::new(running.child.stdout.take().unwrap()).lines();
        assert_eq!(said.next_line().await.unwrap().unwrap(), "started");
        drop(running);
        assert_eq!(said.next_line().await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_program_that_ends_says_how_and_what() {
        let mut command = Command::new("sh");
        let ended = output(command.args(["-c", "echo out; echo err >&2; exit 3"]));
        let ended = ended.await.unwrap();
        assert_eq!(ended.status.code(), Some(3));
        assert_eq!(
            (&*ended.stdout, &*ended.stderr),
            (&b"out\n"[..], &b"err\n"[..])
        );
    }
}
