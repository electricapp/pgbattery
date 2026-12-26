//! Quoting against `PostgreSQL`'s own `quote_literal_internal` and
//! `quote_identifier`, vendored in `proofs/c/quote.c`.
//!
//! Both tell apart the two quotes, the backslash and any other character, so
//! these are proved over every text of up to two of those, one text at a time.
//! Symbolic text of the same length is past the time limit.
#![allow(unsafe_code, reason = "calls PostgreSQL's C, vendored in proofs/c")]

use super::*;
use crate::proof_support::ascii;

unsafe extern "C" {
    fn pgproof_quote_literal(value: *const u8) -> *const u8;
    fn pgproof_quote_identifier(name: *const u8) -> *const u8;
}

/// Whether `ours` spells the NUL-terminated string at `postgres`.
fn same(ours: impl Iterator<Item = char>, postgres: *const u8) -> bool {
    let mut len = 0;
    for c in ours {
        // SAFETY: the string is terminated, and no read passes the first
        // character that differs, the terminator at the latest.
        if c != char::from(unsafe { *postgres.add(len) }) {
            return false;
        }
        len += 1;
    }
    // SAFETY: every character before `len` was the string's.
    unsafe { *postgres.add(len) == 0 }
}

/// Call `check` with every text of `len` of the four kinds of character, and
/// a pointer to it NUL-terminated.
fn every_text_of(len: usize, check: impl Fn(&str, *const u8)) {
    for text in 0..4_usize.pow(u32::try_from(len).unwrap_or(0)) {
        let mut bytes = [0; 3];
        for (at, byte) in bytes[..len].iter_mut().enumerate() {
            *byte = b"'\"\\a"[(text >> (2 * at)) & 3];
        }
        check(ascii(&bytes[..len]), bytes.as_ptr());
    }
}

#[kani::proof]
#[kani::unwind(17)]
fn a_literal_is_quoted_as_postgres_quotes_it() {
    for len in 0..=2 {
        every_text_of(len, |value, pointer| {
            // SAFETY: `pointer` is to `value`, NUL-terminated.
            let postgres = unsafe { pgproof_quote_literal(pointer) };
            assert!(same(literal(value), postgres));
        });
    }
}

#[kani::proof]
#[kani::unwind(17)]
fn an_identifier_is_quoted_as_postgres_quotes_it() {
    for len in 0..=2 {
        every_text_of(len, |name, pointer| {
            // SAFETY: `pointer` is to `name`, NUL-terminated.
            let postgres = unsafe { pgproof_quote_identifier(pointer) };
            assert!(same(quoted(name, '"', false), postgres));
        });
    }
}

/// Control: doubling quotes alone is not what `PostgreSQL` does with a
/// backslash.
#[kani::proof]
#[kani::unwind(11)]
#[kani::should_panic]
fn must_fail_a_backslash_needs_no_care() {
    let value = [b'\\', 0];
    // SAFETY: `value` is NUL-terminated and outlives the call.
    let postgres = unsafe { pgproof_quote_literal(value.as_ptr()) };
    let ours = quoted("\\", '\'', false);
    assert!(same(ours, postgres), "a backslash was left bare");
}
