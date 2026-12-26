//! The byte streams a session runs over, and how one to a backend is opened.

use std::fmt::Debug;
use std::io;
use std::net::SocketAddr;

use futures_util::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

pub trait ByteStream: AsyncRead + AsyncWrite + Debug + Unpin + Send + Sync {}

impl<S: AsyncRead + AsyncWrite + Debug + Unpin + Send + Sync> ByteStream for S {}

/// The client's or the backend's side of a session.
pub type SessionStream = Box<dyn ByteStream>;

/// Opens the connection to a backend.
pub trait Connect: Debug + Send + Sync {
    fn connect(&self, addr: SocketAddr) -> BoxFuture<'_, io::Result<SessionStream>>;
}

#[derive(Debug, Clone, Copy)]
pub struct Tcp;

impl Connect for Tcp {
    fn connect(&self, addr: SocketAddr) -> BoxFuture<'_, io::Result<SessionStream>> {
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            stream.set_nodelay(true)?;
            let stream: SessionStream = Box::new(stream);
            Ok(stream)
        })
    }
}
