//! LSN text against `PostgreSQL`'s own `pg_lsn_in_internal`, vendored in
//! `proofs/c/pg_lsn.c`.
#![allow(unsafe_code, reason = "calls PostgreSQL's C, vendored in proofs/c")]

use super::{exact_lsn, hex32};
use crate::proof_support::{Text, hex8};

unsafe extern "C" {
    fn pgproof_lsn_in(text: *const u8, have_error: *mut i32) -> u64;
}

fn postgres_reads<const N: usize>(text: &Text<N>) -> Option<u64> {
    let mut have_error = 0;
    // SAFETY: `text` is NUL-terminated and outlives the call.
    let lsn = unsafe { pgproof_lsn_in(text.as_ptr(), &raw mut have_error) };
    (have_error == 0).then_some(lsn)
}

/// The longest LSN is 17 bytes; 18 reaches a digit too many in either half.
#[kani::proof]
#[kani::unwind(20)]
fn an_lsn_is_read_as_pg_lsn_in_reads_it() {
    let text = Text::<19>::any();
    let ours = exact_lsn(text.as_bytes());
    assert!(ours == postgres_reads(&text), "the two parsers disagree");
    kani::cover!(ours.is_some(), "some text is an LSN");
    kani::cover!(ours.is_none(), "some text is not");
}

/// Control: digits taken without counting them are caught.
#[kani::proof]
#[kani::unwind(14)]
#[kani::should_panic]
fn must_fail_a_half_may_have_any_number_of_digits() {
    let text = Text::<12>::any();
    let bytes = text.as_bytes();
    let slashes = bytes.iter().filter(|b| **b == b'/').count();
    let digits = bytes.iter().filter(|b| b.is_ascii_hexdigit()).count();
    let ends = |b: Option<&u8>| b.is_some_and(u8::is_ascii_hexdigit);
    let lenient =
        slashes == 1 && digits + 1 == bytes.len() && ends(bytes.first()) && ends(bytes.last());
    assert!(
        lenient == postgres_reads(&text).is_some(),
        "too many digits"
    );
}

/// Every 32-bit value has eight digits that read back as it.
#[kani::proof]
#[kani::unwind(10)]
fn eight_hex_digits_reach_every_value() {
    let value: u32 = kani::any();
    assert!(hex32(&hex8(value)) == Some(value));
}
