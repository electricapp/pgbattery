//! What the proofs of every crate share: symbolic text, symbolic instants, and
//! stand-ins for what the solver cannot run.
#![allow(
    unsafe_code,
    reason = "values no safe constructor makes without a system call or a scan of every byte"
)]

use std::hash::RandomState;
use std::time::{Duration, Instant};

/// A symbolic NUL-terminated string of up to `N - 1` bytes.
#[derive(Debug)]
pub struct Text<const N: usize> {
    bytes: [u8; N],
    len: usize,
}

impl<const N: usize> Text<N> {
    /// Any ASCII string without a NUL. Bytes past its end are zero.
    #[must_use]
    pub fn any() -> Self {
        let len = kani::any_where(|len| *len < N);
        let mut bytes = [0; N];
        for (at, byte) in bytes.iter_mut().enumerate() {
            if at < len {
                *byte = kani::any_where(|b: &u8| b.is_ascii() && *b != 0);
            }
        }
        Self { bytes, len }
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        ascii(self.as_bytes())
    }

    #[must_use]
    pub const fn as_ptr(&self) -> *const u8 {
        self.bytes.as_ptr()
    }
}

/// Bytes a proof has made ASCII, as text: checking them is all the solver
/// would do.
#[must_use]
pub const fn ascii(bytes: &[u8]) -> &str {
    // SAFETY: every caller passes ASCII only.
    unsafe { std::str::from_utf8_unchecked(bytes) }
}

/// The eight digits `%08X` gives `value`.
#[must_use]
pub fn hex8(value: u32) -> [u8; 8] {
    std::array::from_fn(|place| b"0123456789ABCDEF"[((value >> (28 - 4 * place)) & 0xF) as usize])
}

/// Longest uptime the time proofs cover, in seconds: 34 000 years.
const MAX_UPTIME_SECS: u64 = 1 << 40;

/// Any time a monotonic clock can read, as time since [`epoch`].
#[must_use]
pub fn any_uptime() -> Duration {
    let secs = kani::any_where(|secs| *secs < MAX_UPTIME_SECS);
    Duration::new(secs, kani::any_where(|nanos| *nanos < 1_000_000_000))
}

/// The instant a monotonic clock starts from.
#[must_use]
pub const fn epoch() -> Instant {
    // SAFETY: on the Unix targets proofs run on, an `Instant` is a
    // seconds-and-nanoseconds pair, for which zero is a value.
    unsafe { std::mem::zeroed() }
}

/// The value of `result`, its error leaked: dropping one that can own anything
/// puts every destructor there is before the solver.
#[must_use]
pub fn ok<T, E>(result: Result<T, E>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            std::mem::forget(error);
            None
        }
    }
}

/// Stub for `RandomState::new`, which asks the system for its keys. No
/// property here depends on a map's order.
#[must_use]
pub const fn no_hash_keys() -> RandomState {
    // SAFETY: the state is two integers, for which zero is a value.
    unsafe { std::mem::zeroed() }
}

/// Stub for `std::fmt::format` where only error text is built: no decision
/// reads it, and formatting is all the solver would do.
#[must_use]
pub const fn no_text(_: std::fmt::Arguments<'_>) -> String {
    String::new()
}
