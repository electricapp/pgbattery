//! What makes one host's execution a function of the seed.
//!
//! [`SeededRuntime`] is tokio as openraft sees it, without its two unseedable
//! draws: the election timeout, and the slot a `watch` waiter lands in, which
//! orders the tasks one send wakes. [`HostClock`] reads a host's paused clock.

use std::cell::RefCell;
use std::time::{Duration, Instant};

use openraft::{AsyncRuntime, OptionalSend};
use openraft_rt_tokio::TokioRuntime;
use pgbattery_core::Clock;
use rand::rngs::SmallRng;
use rand::{Rng as _, SeedableRng as _};

thread_local! {
    static RAFT_RNG: RefCell<Option<SmallRng>> = const { RefCell::new(None) };
    static PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// This thread while it runs one simulation: every draw openraft makes comes
/// from the seed, and no task's panic goes unseen.
pub(super) struct SimulationThread(());

impl SimulationThread {
    pub(super) fn new(seed: u64) -> Self {
        static HOOK: std::sync::Once = std::sync::Once::new();
        HOOK.call_once(|| {
            let report = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |panic| {
                // Tokio catches it, and the task is gone without a trace.
                PANIC.with_borrow_mut(|seen| seen.get_or_insert_with(|| panic.to_string()).len());
                report(panic);
            }));
        });
        RAFT_RNG.set(Some(SmallRng::seed_from_u64(seed)));
        PANIC.set(None);
        Self(())
    }

    /// The first panic since this simulation began.
    pub(super) fn panic() -> Option<String> {
        PANIC.take()
    }
}

impl Drop for SimulationThread {
    fn drop(&mut self) {
        RAFT_RNG.set(None);
    }
}

/// The runtime every test build's Raft runs on. Off a [`SimulationThread`]
/// its draws are the operating system's, as in production.
#[derive(Debug)]
pub struct SeededRuntime(TokioRuntime);

impl AsyncRuntime for SeededRuntime {
    type JoinError = <TokioRuntime as AsyncRuntime>::JoinError;
    type JoinHandle<T: OptionalSend + 'static> = <TokioRuntime as AsyncRuntime>::JoinHandle<T>;
    type Sleep = <TokioRuntime as AsyncRuntime>::Sleep;
    type Instant = <TokioRuntime as AsyncRuntime>::Instant;
    type TimeoutError = <TokioRuntime as AsyncRuntime>::TimeoutError;
    type Timeout<R, T: Future<Output = R> + OptionalSend> =
        <TokioRuntime as AsyncRuntime>::Timeout<R, T>;
    type ThreadLocalRng = SmallRng;

    fn spawn<T>(future: T) -> Self::JoinHandle<T::Output>
    where
        T: Future + OptionalSend + 'static,
        T::Output: OptionalSend + 'static,
    {
        TokioRuntime::spawn(future)
    }

    fn sleep(duration: Duration) -> Self::Sleep {
        TokioRuntime::sleep(duration)
    }

    fn sleep_until(deadline: Self::Instant) -> Self::Sleep {
        TokioRuntime::sleep_until(deadline)
    }

    fn timeout<R, F: Future<Output = R> + OptionalSend>(
        duration: Duration,
        future: F,
    ) -> Self::Timeout<R, F> {
        TokioRuntime::timeout(duration, future)
    }

    fn timeout_at<R, F: Future<Output = R> + OptionalSend>(
        deadline: Self::Instant,
        future: F,
    ) -> Self::Timeout<R, F> {
        TokioRuntime::timeout_at(deadline, future)
    }

    fn is_panic(join_error: &Self::JoinError) -> bool {
        TokioRuntime::is_panic(join_error)
    }

    fn thread_rng() -> SmallRng {
        let seeded = RAFT_RNG.with_borrow_mut(|rng| rng.as_mut().map(rand::Rng::next_u64));
        SmallRng::seed_from_u64(seeded.unwrap_or_else(|| rand::rng().next_u64()))
    }

    type Mpsc = <TokioRuntime as AsyncRuntime>::Mpsc;
    type Watch = openraft_rt_sim::SimWatch;
    type Oneshot = <TokioRuntime as AsyncRuntime>::Oneshot;
    type Mutex<T: OptionalSend + 'static> = <TokioRuntime as AsyncRuntime>::Mutex<T>;

    fn new(threads: usize) -> Self {
        Self(TokioRuntime::new(threads))
    }

    fn block_on<F, T>(&mut self, future: F) -> T
    where
        F: Future<Output = T>,
    {
        self.0.block_on(future)
    }
}

/// One incarnation of a host's clock, placed on the simulation's own time.
///
/// Read only inside that host's runtime, whose clock is paused: time there is
/// what the simulation has stepped it to.
#[derive(Debug, Clone, Copy)]
pub(super) struct HostClock {
    born: Duration,
    epoch: tokio::time::Instant,
}

impl HostClock {
    /// The clock of a host that starts now, `born` into the simulation.
    pub(super) fn starting_at(born: Duration) -> Self {
        Self {
            born,
            epoch: tokio::time::Instant::now(),
        }
    }

    /// Time since the simulation began.
    pub(super) fn elapsed(&self) -> Duration {
        self.born + self.epoch.elapsed()
    }

    /// The local instant at which the simulation is `at` old.
    pub(super) fn instant(&self, at: Duration) -> tokio::time::Instant {
        self.epoch + at.saturating_sub(self.born)
    }
}

/// The clock leases and hold-downs read.
impl Clock for HostClock {
    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }
}
