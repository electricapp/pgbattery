//! The Raft RPC frame codec: what any peer's bytes can make of it.

use super::*;
use pgbattery_core::proof_support::{no_text, ok};
use std::mem::forget;

/// The longest body these proofs make symbolic, and the frame it needs.
const BODY: usize = 3;
const FRAME: usize = 4 + FRAME_OVERHEAD_AFTER_LEN + BODY;

/// Any bytes, up to `N` of them, and the buffer that received them.
fn any_received<const N: usize>() -> ([u8; N], usize, BytesMut) {
    let bytes: [u8; N] = kani::any();
    let len = kani::any_where(|len: &usize| *len <= N);
    let mut buf = BytesMut::from(&bytes[..]);
    buf.truncate(len);
    (bytes, len, buf)
}

/// Whether two byte strings are equal, looked at in one place. Asserted, it
/// has to hold wherever the solver looks, which is everywhere.
fn same(ours: &[u8], theirs: &[u8]) -> bool {
    let at: usize = kani::any();
    ours.len() == theirs.len() && (at >= ours.len() || ours[at] == theirs[at])
}

/// Any bytes at all: no panic, no read out of bounds, a refusal or an
/// incomplete frame leaves the buffer as it was, and a frame taken is exactly
/// the bytes that encode it.
#[kani::proof]
#[kani::unwind(10)]
#[kani::stub(std::fmt::format, no_text)]
fn any_bytes_decode_to_what_encodes_them_or_stay() {
    let (received, len, mut buf) = any_received::<FRAME>();
    match ok(take_frame(&mut buf, "proof")).flatten() {
        Some(frame) => {
            let taken = 4 + FRAME_OVERHEAD_AFTER_LEN + frame.body.len();
            assert!(taken + buf.len() == len);
            assert!(received[4] == RAFT_RPC_FRAME_VERSION);
            assert!(received[5] == frame.type_byte);
            assert!(received[6..14] == frame.corr_id.to_be_bytes());
            assert!(same(&received[14..taken], &frame.body));
            assert!(same(&received[taken..len], &buf));
            kani::cover!(!buf.is_empty(), "bytes of a next frame remain");
            forget(frame);
        }
        None => assert!(same(&received[..len], &buf)),
    }
    forget(buf);
}

/// The version and correlation id are read off whatever has arrived, once
/// both have.
#[kani::proof]
#[kani::unwind(10)]
fn a_header_is_peeked_once_it_has_arrived() {
    let (received, len, buf) = any_received::<15>();
    let peeked = peek_frame_header(&buf);
    assert!(peeked.is_some() == (len >= 14));
    assert!(peeked.is_none_or(|(version, corr_id)| {
        version == received[4] && received[6..14] == corr_id.to_be_bytes()
    }));
    forget(buf);
}

/// What this node sends is what a peer of its version takes.
#[kani::proof]
#[kani::unwind(10)]
#[kani::stub(std::fmt::format, no_text)]
fn decoding_undoes_encoding() {
    let (type_byte, corr_id): (u8, u64) = (kani::any(), kani::any());
    let (body, len): ([u8; BODY], _) = (kani::any(), kani::any_where(|len| *len <= BODY));
    let mut buf = BytesMut::with_capacity(FRAME);
    let sent = append_frame_bytes(&mut buf, type_byte, corr_id, &body[..len]);
    assert!(ok(sent).is_some());
    let frame = ok(take_frame(&mut buf, "proof")).flatten();
    assert!(frame.is_some() && buf.is_empty());
    if let Some(frame) = frame {
        assert!(frame.type_byte == type_byte && frame.corr_id == corr_id);
        assert!(same(&frame.body, &body[..len]));
        forget(frame);
    }
    forget(buf);
}

/// Any length prefix: one is taken only within the bounds, so a peer can make
/// this node hold no more than the largest frame.
#[kani::proof]
#[kani::stub(std::fmt::format, no_text)]
fn a_length_is_accepted_only_within_its_bounds() {
    let len: usize = kani::any();
    let accepted = ok(validate_rpc_frame_len(len, "proof"));
    let bounds = FRAME_OVERHEAD_AFTER_LEN..=MAX_RPC_FRAME_LEN;
    assert!(accepted.is_some() == bounds.contains(&len));
    assert!(accepted.is_none_or(|body| body + FRAME_OVERHEAD_AFTER_LEN == len));
}

/// Control: a decoder that took a frame of another version would be caught.
#[kani::proof]
#[kani::unwind(10)]
#[kani::should_panic]
#[kani::stub(std::fmt::format, no_text)]
fn must_fail_every_version_is_decoded() {
    let mut bytes = [0u8; 4 + FRAME_OVERHEAD_AFTER_LEN];
    bytes[3] = 10;
    bytes[4] = kani::any();
    let mut buf = BytesMut::from(&bytes[..]);
    let taken = ok(take_frame(&mut buf, "proof"));
    assert!(taken.is_some(), "a version was refused");
}

/// Every request has one response type, every other byte none, and a type's
/// byte reads back as it.
#[kani::proof]
#[kani::stub(std::fmt::format, no_text)]
fn a_type_byte_names_one_type() {
    let byte: u8 = kani::any();
    let read = ok(RpcType::try_from(byte));
    assert!(read.is_none_or(|rpc| rpc as u8 == byte));
    if let Some(response) = read.and_then(|rpc| ok(rpc.response())) {
        assert!(response as u8 == byte + 1);
        assert!(ok(response.response()).is_none());
    }
}
