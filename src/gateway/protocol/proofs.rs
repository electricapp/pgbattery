//! The wire framing the gateway cuts sessions by. Every byte of it is a
//! client's or a backend's to choose.
#![allow(unsafe_code, reason = "calls PostgreSQL's C, vendored in proofs/c")]

use super::*;
use pgbattery_core::proof_support::ascii;

unsafe extern "C" {
    fn pgproof_starts_walsender(packet: *mut u8, len: i32) -> i32;
}

/// Any message of up to `N` bytes.
fn any_message<const N: usize>() -> ([u8; N], usize) {
    (kani::any(), kani::any_where(|len: &usize| *len <= N))
}

/// A header reads the same whatever follows it, and its frame is never
/// shorter than itself nor longer than the limit once the length is accepted.
/// As `PostgreSQL`'s `pq_getmessage` does, a length below its own four bytes
/// is refused.
#[kani::proof]
fn a_frame_is_its_header_and_what_the_length_says() {
    let (bytes, len) = any_message::<7>();
    let limit: usize = kani::any();
    let header = PacketHeader::parse(&bytes[..len]);
    assert!(header.is_some() == (len >= PacketHeader::HEADER_SIZE));
    let Some(header) = header else { return };
    let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    assert!(header.length == length);
    assert!(header.total_length() == length as usize + 1);
    if header.is_length_valid(limit) {
        assert!(header.total_length() >= PacketHeader::HEADER_SIZE);
        assert!(header.total_length() <= limit);
    } else {
        assert!(length < 4 || header.total_length() > limit);
    }
}

/// Only an idle session is moved, and only `I` or a byte `PostgreSQL` never
/// sends reads as idle.
#[kani::proof]
fn no_open_transaction_reads_as_migratable() {
    let status: u8 = kani::any();
    let migratable = TransactionStatus::from_byte(status).is_migratable();
    assert!(migratable == !matches!(status, b'T' | b'E'));
    assert!(extract_transaction_status(&[]).is_none());
}

/// A startup packet is one of the special requests, or none of them.
#[kani::proof]
fn a_special_request_is_exactly_one_of_them() {
    let (bytes, len) = any_message::<9>();
    let packet = &bytes[..len];
    let code = (len >= 8).then(|| u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]));
    assert!(is_ssl_request(packet) == (code == Some(80_877_103)));
    assert!(is_cancel_request(packet) == (code == Some(80_877_102)));
    assert!(is_gssenc_request(packet) == (code == Some(80_877_104)));
}

/// A cancel request built is one recognised, with the same key.
#[kani::proof]
#[kani::unwind(7)]
fn a_cancel_request_carries_its_key() {
    let pid: i32 = kani::any();
    let (secret, len) = any_message::<4>();
    let request = build_cancel_request(pid, &secret[..len]);
    assert!(is_cancel_request(&request));
    assert!(request[..4] == u32::try_from(request.len()).unwrap_or(0).to_be_bytes());
    let key = cancel_request_key(&request);
    assert!(key == (len > 0).then_some((pid, &secret[..len])));
}

/// Stub for `from_utf8` where every byte is ASCII: checking them is all the
/// solver would do.
fn checked(bytes: &[u8]) -> Result<&str, std::str::Utf8Error> {
    Ok(ascii(bytes))
}

/// No backend message panics the error parser, and a field it finds lies
/// inside the message.
#[kani::proof]
#[kani::unwind(12)]
#[kani::stub(std::str::from_utf8, checked)]
fn any_error_response_is_read_within_its_bounds() {
    let bytes: [u8; 10] = std::array::from_fn(|_| kani::any_where(u8::is_ascii));
    let len = kani::any_where(|len| *len <= bytes.len());
    let field = error_field(&bytes[..len], kani::any());
    assert!(field.is_none_or(|text| text.len() + PacketHeader::HEADER_SIZE + 2 <= len));
    kani::cover!(
        field.is_some_and(|text| !text.is_empty()),
        "a field is found"
    );
}

/// Protocol version, one parameter named `replication`, and the terminator,
/// with a value of `VALUE` bytes.
const VALUE: usize = 5;
const PACKET: usize = 4 + 12 + VALUE + 2;

/// Whatever `PostgreSQL` would start a walsender for, the gateway refuses to
/// proxy. The parameter's name is spelled out; every byte after it, a second
/// parameter included, is the client's.
#[kani::proof]
#[kani::unwind(14)]
fn no_walsender_gets_past_the_gateway() {
    let mut body = [0u8; PACKET + 1];
    body[..4].copy_from_slice(&0x0003_0000u32.to_be_bytes());
    body[4..16].copy_from_slice(b"replication\0");
    for byte in &mut body[16..PACKET] {
        *byte = kani::any();
    }
    let (replicates, refused) = walsender_and_refused(body, PACKET);
    assert!(!replicates || refused, "a walsender rides the proxy");
    kani::cover!(replicates, "PostgreSQL starts a walsender");
}

/// The same with the packet entirely the client's, as far as a name the
/// length of `replication` cannot reach: nothing short starts a walsender.
#[kani::proof]
#[kani::unwind(10)]
fn no_other_parameter_starts_a_walsender() {
    let mut body = [0u8; 13];
    for byte in &mut body[4..12] {
        *byte = kani::any();
    }
    assert!(!walsender_and_refused(body, 12).0);
}

/// Whether `PostgreSQL` starts a walsender for the startup packet with this
/// body, and whether the gateway refuses it.
fn walsender_and_refused<const N: usize>(mut body: [u8; N], len: usize) -> (bool, bool) {
    let mut packet = [0u8; 48];
    packet[4..4 + len].copy_from_slice(&body[..len]);
    let refused = startup_has_replication_option(&packet[..4 + len]);
    // SAFETY: `body` holds `len` bytes and the terminator `PostgreSQL` adds.
    let replicates =
        unsafe { pgproof_starts_walsender(body.as_mut_ptr(), i32::try_from(len).unwrap_or(0)) };
    (replicates != 0, refused)
}

/// Control: the gateway refuses more than `PostgreSQL` replicates for, so the
/// two are not the same function.
#[kani::proof]
#[kani::unwind(30)]
#[kani::should_panic]
fn must_fail_every_refusal_is_a_walsender() {
    let body = *b"\0\x03\0\0replication\0off\0\0\0";
    let (replicates, refused) = walsender_and_refused(body, body.len() - 1);
    assert!(refused == replicates, "refused, and not a walsender");
}
