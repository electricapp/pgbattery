//! The simulated network: connections between hosts, as TCP gives them.
//!
//! Bytes on one connection arrive in order; those on two connections overtake
//! each other freely. A lost segment is a late one, a cut link delivers
//! nothing until it heals, and a crashed host closes what it held. Every delay
//! comes from the seed, and none is shorter than [`Net::MIN_LATENCY`], which is
//! what lets the hosts run one at a time.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Buf as _, Bytes};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use rand::rngs::SmallRng;
use rand::{RngExt as _, SeedableRng as _};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::history::History;
use super::runtime::HostClock;
use crate::error::{Error, Result};
use crate::governor::network::{Dial, PeerStream};
use crate::governor::state_machine::NodeId;

const RAFT_PORT: u16 = 5_433;
const PG_PORT: u16 = 5_434;
const MGMT_PORT: u16 = 9_091;

/// The hosts' addresses: node `n` is `10.0.0.n`.
pub(super) fn raft_addr(node: NodeId) -> SocketAddr {
    addr(node, RAFT_PORT)
}

pub(super) fn pg_addr(node: NodeId) -> SocketAddr {
    addr(node, PG_PORT)
}

pub(super) fn mgmt_addr(node: NodeId) -> SocketAddr {
    addr(node, MGMT_PORT)
}

fn addr(node: NodeId, port: u16) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(node).unwrap()], port))
}

pub(super) fn node_at(addr: SocketAddr) -> NodeId {
    match addr {
        SocketAddr::V4(v4) => u64::from(v4.ip().octets()[3]),
        SocketAddr::V6(_) => panic!("the simulated network has no {addr}"),
    }
}

/// Whose connections a cut holds up. One rule of a firewall can be about one of
/// the two.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Traffic {
    /// Raft's, and the questions the nodes ask each other.
    Agents,
    /// To a `PostgreSQL`, from anyone.
    Postgres,
}

impl Traffic {
    pub(super) const ALL: [Self; 2] = [Self::Agents, Self::Postgres];

    fn to(addr: SocketAddr) -> Self {
        if addr.port() == PG_PORT {
            Self::Postgres
        } else {
            Self::Agents
        }
    }
}

/// `(from, to)`, and what of that.
pub(super) type Link = (NodeId, NodeId, Traffic);

/// How the network behaves apart from cuts.
#[derive(Debug, Clone, Copy)]
pub(super) struct Weather {
    /// The longest an ordinary segment takes.
    pub max_latency: Duration,
    /// Chance in a thousand that a segment is lost and sent again.
    pub loss_per_mille: u32,
}

impl Weather {
    pub(super) const CALM: Self = Self {
        max_latency: Duration::from_millis(8),
        loss_per_mille: 0,
    };
}

struct Chunk {
    /// `None` while the link it was sent over is cut.
    due: Option<Duration>,
    /// Empty at the end of the stream.
    data: Bytes,
}

/// One direction of a connection.
struct Pipe {
    from: NodeId,
    to: NodeId,
    of: Traffic,
    chunks: VecDeque<Chunk>,
    last_due: Duration,
    reader: Option<Waker>,
    /// Broken by a fault, for both ends.
    reset: bool,
    /// Its writer has gone.
    closed: bool,
}

impl Pipe {
    const fn link(&self) -> Link {
        (self.from, self.to, self.of)
    }
}

#[derive(Default)]
struct Port {
    backlog: VecDeque<(Duration, Half)>,
    acceptor: Option<Waker>,
}

/// The two pipes of a connection, as one end holds them.
#[derive(Debug, Clone, Copy)]
struct Half {
    peer: NodeId,
    inbound: u64,
    outbound: u64,
}

struct Links {
    rng: SmallRng,
    weather: Weather,
    /// What one sends the other over these does not arrive, and how many cuts
    /// hold each.
    cut: BTreeMap<Link, u32>,
    /// `(from, to)`: how much later than usual it arrives.
    late: BTreeMap<(NodeId, NodeId), Duration>,
    ports: BTreeMap<SocketAddr, Port>,
    pipes: BTreeMap<u64, Pipe>,
    next_pipe: u64,
    history: History,
}

#[derive(Clone)]
pub(super) struct Net(Arc<Mutex<Links>>);

impl std::fmt::Debug for Net {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Net").finish_non_exhaustive()
    }
}

impl Net {
    /// Nothing one host does reaches another sooner.
    pub(super) const MIN_LATENCY: Duration = Duration::from_millis(5);
    /// The shortest wait before a lost or held segment is sent again.
    const RETRANSMIT: Duration = Duration::from_millis(200);
    /// The first wait before an unanswered connection attempt is repeated.
    const SYN_RETRY: Duration = Duration::from_secs(1);

    pub(super) fn new(seed: u64, history: History) -> Self {
        Self(Arc::new(Mutex::new(Links {
            rng: SmallRng::seed_from_u64(seed),
            weather: Weather::CALM,
            cut: BTreeMap::new(),
            late: BTreeMap::new(),
            ports: BTreeMap::new(),
            pipes: BTreeMap::new(),
            next_pipe: 0,
            history,
        })))
    }

    pub(super) fn set_weather(&self, weather: Weather) {
        self.0.lock().weather = weather;
    }

    /// Stop delivering what is sent over `link`.
    pub(super) fn cut(&self, link: Link) {
        *self.0.lock().cut.entry(link).or_default() += 1;
    }

    /// End one cut of `link`. After the last, deliver again, starting with what
    /// they held back. Returns how many segments that was.
    pub(super) fn heal(&self, link: Link, now: Duration) -> usize {
        let mut links = self.0.lock();
        let held = links.cut.remove(&link).unwrap_or_default();
        if held > 1 {
            links.cut.insert(link, held - 1);
            return 0;
        }
        let ids: Vec<u64> = links.pipes.keys().copied().collect();
        let mut released = 0;
        for id in ids {
            let pipe = links.pipes.get(&id);
            if pipe.is_some_and(|pipe| pipe.link() == link) {
                released += links.release_held(id, now);
            }
        }
        released
    }

    /// Whether each hears the other's node.
    pub(super) fn connects(&self, a: NodeId, b: NodeId) -> bool {
        !self.0.lock().is_cut(a, b, Traffic::Agents)
    }

    /// Whether each hears the other's node and its `PostgreSQL`.
    pub(super) fn connects_all(&self, a: NodeId, b: NodeId) -> bool {
        let links = self.0.lock();
        Traffic::ALL.iter().all(|of| !links.is_cut(a, b, *of))
    }

    /// Have what `from` sends `to` from now on arrive this much later.
    pub(super) fn delay(&self, from: NodeId, to: NodeId, by: Duration) {
        self.0.lock().late.insert((from, to), by);
    }

    /// Break every connection between two hosts. Returns how many there were.
    pub(super) fn reset(&self, a: NodeId, b: NodeId) -> usize {
        let mut links = self.0.lock();
        let mut broken = 0;
        for pipe in links.pipes.values_mut() {
            if (pipe.from, pipe.to) == (a, b) || (pipe.from, pipe.to) == (b, a) {
                pipe.reset = true;
                broken += 1;
                if let Some(reader) = pipe.reader.take() {
                    reader.wake();
                }
            }
        }
        broken / 2
    }

    /// Forget what a cut held back of what `node` sent: once its power is gone
    /// there is nobody to send it again. That a stream has ended still shows, in
    /// the reset that answers whatever its peer sends next.
    pub(super) fn lose_unsent(&self, node: NodeId) {
        let mut links = self.0.lock();
        for pipe in links.pipes.values_mut().filter(|pipe| pipe.from == node) {
            let stays = |chunk: &Chunk| chunk.due.is_some() || chunk.data.is_empty();
            pipe.chunks.retain(stays);
        }
    }

    /// Close everything `node` holds, as its kernel does when it dies.
    ///
    /// Before its tasks are dropped: tokio drops them in the order of ids it
    /// numbers across the whole process, which no seed decides.
    pub(super) fn lose_host(&self, node: NodeId, now: Duration) {
        let mut links = self.0.lock();
        links.ports.retain(|addr, _| node_at(*addr) != node);
        links.pipes.retain(|_, pipe| pipe.to != node);
        let open = links.pipes.iter().filter(|(_, pipe)| pipe.from == node);
        let open: Vec<u64> = open.map(|(id, _)| *id).collect();
        for id in open {
            links.close(id, now);
        }
    }

    /// Start listening on `addr`.
    pub(super) fn listen(&self, addr: SocketAddr, clock: HostClock) -> Listener {
        self.0.lock().ports.insert(addr, Port::default());
        Listener {
            net: self.clone(),
            addr,
            clock,
        }
    }

    /// Connect `from` to whatever listens on `to`, trying for as long as the
    /// caller waits.
    pub(super) async fn connect(
        &self,
        clock: HostClock,
        from: NodeId,
        to: SocketAddr,
    ) -> io::Result<Stream> {
        let (peer, of) = (node_at(to), Traffic::to(to));
        let mut retry = Self::SYN_RETRY;
        loop {
            let round_trip = {
                let mut links = self.0.lock();
                (!links.is_cut(from, peer, of))
                    .then(|| links.latency(from, peer) + links.latency(peer, from))
            };
            if let Some(round_trip) = round_trip {
                tokio::time::sleep(round_trip).await;
                let mut links = self.0.lock();
                if !links.is_cut(from, peer, of) {
                    return links
                        .open(from, to, clock.elapsed())
                        .map(|half| Stream::new(self.clone(), clock, half));
                }
            }
            tokio::time::sleep(retry).await;
            retry *= 2;
        }
    }

    /// Dials peers on behalf of `node`'s Raft client.
    pub(super) fn dialer(&self, node: NodeId, clock: HostClock) -> impl Dial + 'static {
        Dialer {
            net: self.clone(),
            node,
            clock,
        }
    }
}

impl Links {
    fn is_cut(&self, a: NodeId, b: NodeId, of: Traffic) -> bool {
        self.cut.contains_key(&(a, b, of)) || self.cut.contains_key(&(b, a, of))
    }

    fn latency(&mut self, from: NodeId, to: NodeId) -> Duration {
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap();
        let mut latency = self
            .rng
            .random_range(millis(Net::MIN_LATENCY)..=millis(self.weather.max_latency));
        if self.rng.random_range(0..1_000) < self.weather.loss_per_mille {
            latency += millis(Net::RETRANSMIT) * self.rng.random_range(1..=3);
        }
        let late = self.late.get(&(from, to)).copied().unwrap_or_default();
        Duration::from_millis(latency) + late
    }

    fn open(&mut self, from: NodeId, to: SocketAddr, now: Duration) -> io::Result<Half> {
        let (peer, of) = (node_at(to), Traffic::to(to));
        if !self.ports.contains_key(&to) {
            return Err(io::ErrorKind::ConnectionRefused.into());
        }
        let outbound = self.pipe((from, peer, of), now);
        let inbound = self.pipe((peer, from, of), now);
        if let Some(port) = self.ports.get_mut(&to) {
            let theirs = Half {
                peer: from,
                inbound: outbound,
                outbound: inbound,
            };
            port.backlog.push_back((now, theirs));
            if let Some(acceptor) = port.acceptor.take() {
                acceptor.wake();
            }
        }
        Ok(Half {
            peer,
            inbound,
            outbound,
        })
    }

    fn pipe(&mut self, (from, to, of): Link, now: Duration) -> u64 {
        let id = self.next_pipe;
        self.next_pipe += 1;
        self.pipes.insert(
            id,
            Pipe {
                from,
                to,
                of,
                chunks: VecDeque::new(),
                last_due: now,
                reader: None,
                reset: false,
                closed: false,
            },
        );
        id
    }

    /// End a pipe from the writer's side, once.
    fn close(&mut self, id: u64, now: Duration) {
        self.send(id, Bytes::new(), now);
        if let Some(pipe) = self.pipes.get_mut(&id) {
            pipe.closed = true;
        }
    }

    /// Put `data` on a pipe. A reader that has gone never sees it.
    fn send(&mut self, id: u64, data: Bytes, now: Duration) {
        let open = self.pipes.get(&id).filter(|pipe| !pipe.closed);
        let Some((from, to)) = open.map(|pipe| (pipe.from, pipe.to)) else {
            return;
        };
        let latency = self.latency(from, to);
        let Some(pipe) = self.pipes.get_mut(&id) else {
            return;
        };
        let held = self.cut.contains_key(&pipe.link())
            || pipe.chunks.back().is_some_and(|chunk| chunk.due.is_none());
        let due = (!held).then(|| pipe.last_due.max(now + latency));
        self.history.segment(id, now, due, data.len());
        pipe.last_due = due.unwrap_or(pipe.last_due);
        pipe.chunks.push_back(Chunk { due, data });
        if let Some(reader) = pipe.reader.take() {
            reader.wake();
        }
    }

    fn release_held(&mut self, id: u64, now: Duration) -> usize {
        let backoff = Duration::from_millis(self.rng.random_range(0..400));
        let Some((from, to)) = self.pipes.get(&id).map(|pipe| (pipe.from, pipe.to)) else {
            return 0;
        };
        let resent = now + self.latency(from, to) + backoff;
        let Some(pipe) = self.pipes.get_mut(&id) else {
            return 0;
        };
        let due = pipe.last_due.max(resent);
        let mut released = 0;
        for chunk in pipe.chunks.iter_mut().filter(|chunk| chunk.due.is_none()) {
            chunk.due = Some(due);
            released += 1;
        }
        if released > 0 {
            pipe.last_due = due;
            if let Some(reader) = pipe.reader.take() {
                reader.wake();
            }
        }
        released
    }
}

pub(super) struct Listener {
    net: Net,
    addr: SocketAddr,
    clock: HostClock,
}

impl Listener {
    /// The next connection, and the node that opened it.
    pub(super) async fn accept(&self) -> (Stream, NodeId) {
        let (opened, half) = std::future::poll_fn(|cx| self.poll_accept(cx)).await;
        tokio::time::sleep_until(self.clock.instant(opened)).await;
        let stream = Stream::new(self.net.clone(), self.clock, half);
        (stream, half.peer)
    }

    fn poll_accept(&self, cx: &Context<'_>) -> Poll<(Duration, Half)> {
        let mut links = self.net.0.lock();
        let Some(port) = links.ports.get_mut(&self.addr) else {
            return Poll::Pending;
        };
        let Some(next) = port.backlog.pop_front() else {
            port.acceptor = Some(cx.waker().clone());
            return Poll::Pending;
        };
        Poll::Ready(next)
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let mut links = self.net.0.lock();
        let now = self.clock.elapsed();
        // Connections nobody accepted end as the listener does.
        if let Some(port) = links.ports.remove(&self.addr) {
            for (_, half) in port.backlog {
                links.pipes.remove(&half.inbound);
                links.close(half.outbound, now);
            }
        }
    }
}

/// One end of a connection. Dropping it closes the connection.
pub(super) struct Stream {
    net: Net,
    clock: HostClock,
    half: Half,
    /// What is left of a chunk read in part.
    rest: Bytes,
    /// Fires when the next chunk is due.
    arrival: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("half", &self.half)
            .finish_non_exhaustive()
    }
}

impl Stream {
    const fn new(net: Net, clock: HostClock, half: Half) -> Self {
        Self {
            net,
            clock,
            half,
            rest: Bytes::new(),
            arrival: None,
        }
    }

    /// Send one message, whole.
    pub(super) fn send<T: Serialize>(&self, message: &T) {
        let data = Bytes::from(postcard::to_allocvec(message).unwrap());
        let now = self.clock.elapsed();
        self.net.0.lock().send(self.half.outbound, data, now);
    }

    /// The next message, or why none will come.
    pub(super) async fn recv<T: DeserializeOwned>(&mut self) -> io::Result<T> {
        let data = std::future::poll_fn(|cx| self.poll_chunk(cx)).await?;
        if data.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(postcard::from_bytes(&data).unwrap())
    }

    /// The next chunk once it is due; an empty one at the end of the stream.
    fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Bytes>> {
        loop {
            let due = {
                let mut links = self.net.0.lock();
                let Some(pipe) = links.pipes.get_mut(&self.half.inbound) else {
                    return Poll::Ready(Ok(Bytes::new()));
                };
                if pipe.reset {
                    return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                }
                match pipe.chunks.front() {
                    Some(Chunk { due: Some(due), .. }) if *due <= self.clock.elapsed() => {
                        // The end of the stream stays for the next read.
                        let ended = pipe.chunks.front().is_some_and(|c| c.data.is_empty());
                        let data = if ended {
                            Bytes::new()
                        } else {
                            pipe.chunks.pop_front().map_or_default(|c| c.data)
                        };
                        return Poll::Ready(Ok(data));
                    }
                    next => {
                        let due = next.and_then(|chunk| chunk.due);
                        pipe.reader = Some(cx.waker().clone());
                        due
                    }
                }
            };
            let Some(due) = due else {
                return Poll::Pending;
            };
            let mut arrival = Box::pin(tokio::time::sleep_until(self.clock.instant(due)));
            let arrived = arrival.as_mut().poll(cx).is_ready();
            self.arrival = Some(arrival);
            if !arrived {
                return Poll::Pending;
            }
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let now = self.clock.elapsed();
        let mut links = self.net.0.lock();
        links.pipes.remove(&self.half.inbound);
        links.close(self.half.outbound, now);
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.rest.is_empty() {
            match this.poll_chunk(cx) {
                Poll::Ready(Ok(chunk)) => this.rest = chunk,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        let n = this.rest.len().min(buf.remaining());
        buf.put_slice(&this.rest.slice(..n));
        this.rest.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let now = self.clock.elapsed();
        let mut links = self.net.0.lock();
        links.send(self.half.outbound, Bytes::copy_from_slice(data), now);
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[derive(Debug)]
struct Dialer {
    net: Net,
    node: NodeId,
    clock: HostClock,
}

impl Dial for Dialer {
    fn dial(&self, peer: SocketAddr) -> BoxFuture<'_, Result<Box<dyn PeerStream>>> {
        Box::pin(async move {
            // As long as the production client waits for a TCP connect.
            let connect = self.net.connect(self.clock, self.node, peer);
            let stream: Box<dyn PeerStream> =
                match tokio::time::timeout(Duration::from_secs(10), connect).await {
                    Ok(Ok(stream)) => Box::new(stream),
                    Ok(Err(source)) => return Err(Error::Connect { addr: peer, source }),
                    Err(_) => return Err(Error::ConnectionTimeout(peer)),
                };
            Ok(stream)
        })
    }
}

/// One node cut off as a whole, and another from Raft alone, share a link. The
/// first of them to end reopened it for the other.
#[test]
fn a_link_is_cut_for_as_long_as_any_cut_holds_it() {
    let net = Net::new(0, History::default());
    let link = (1, 2, Traffic::Agents);
    net.cut(link);
    net.cut(link);
    net.heal(link, Duration::ZERO);
    assert!(!net.connects(1, 2), "the other cut is still on");
    net.heal(link, Duration::ZERO);
    assert!(net.connects(1, 2));
}
