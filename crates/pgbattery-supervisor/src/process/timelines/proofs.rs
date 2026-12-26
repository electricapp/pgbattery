//! History file names against `PostgreSQL`'s own `IsTLHistoryFileName` and
//! `TLHistoryFileName`, vendored in `proofs/c/wal_file_name.c`.
#![allow(unsafe_code, reason = "calls PostgreSQL's C, vendored in proofs/c")]

use super::*;
use pgbattery_core::proof_support::Text;

unsafe extern "C" {
    fn pgproof_history_timeline(name: *const u8) -> i64;
    fn pgproof_history_file_name(name: *mut u8, timeline: u32) -> i32;
}

/// Bytes of `0000000A.history`.
const NAME: usize = 16;

/// A file is a history file here exactly when it is one to `PostgreSQL`, and
/// names the same timeline.
#[kani::proof]
#[kani::unwind(19)]
fn a_history_file_is_one_exactly_when_postgres_says_so() {
    let name = Text::<{ NAME + 2 }>::any();
    // SAFETY: `name` is NUL-terminated and outlives the call.
    let postgres = unsafe { pgproof_history_timeline(name.as_ptr()) };
    let ours = history_timeline(name.as_str()).map_or(-1, i64::from);
    assert_eq!(ours, postgres);
    kani::cover!(ours >= 0, "some name is a history file");
}

/// The placeholder is written under the name `PostgreSQL` probes for.
#[kani::proof]
#[kani::unwind(18)]
fn a_history_file_is_named_as_postgres_names_it() {
    let timeline: u32 = kani::any();
    let mut expected = [0u8; NAME + 1];
    // SAFETY: the name and its terminator fill `expected` exactly.
    let len = unsafe { pgproof_history_file_name(expected.as_mut_ptr(), timeline) };
    let name = history_file_name(timeline);
    assert!(i32::try_from(name.len()) == Ok(len));
    assert!(name.as_bytes() == &expected[..NAME]);
}

/// Control: a lower-case name is not a history file to `PostgreSQL`.
#[kani::proof]
#[kani::unwind(19)]
#[kani::should_panic]
fn must_fail_any_eight_hex_digits_name_a_timeline() {
    let digits: [u8; 8] = std::array::from_fn(|_| kani::any_where(u8::is_ascii_hexdigit));
    let mut name = *b"00000000.history\0";
    name[..8].copy_from_slice(&digits);
    // SAFETY: `name` is NUL-terminated and outlives the call.
    let postgres = unsafe { pgproof_history_timeline(name.as_ptr()) };
    assert!(postgres >= 0, "PostgreSQL reads upper case only");
}
