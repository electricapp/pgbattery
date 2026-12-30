//! `PostgreSQL`'s hexadecimal names for a place in the WAL, read exactly as
//! `PostgreSQL` reads them.

#[cfg(kani)]
mod proofs;

/// Parse an LSN such as `0/16B3C90` as `pg_lsn_in` does: two halves of one to
/// eight hex digits. Whitespace around it is dropped.
#[must_use]
pub fn parse_lsn(text: &str) -> Option<u64> {
    exact_lsn(text.trim().as_bytes())
}

/// An LSN as `PostgreSQL` and its programs take it.
#[must_use]
pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

fn exact_lsn(text: &[u8]) -> Option<u64> {
    let mut halves = text.split(|byte| *byte == b'/');
    let (Some(high), Some(low), None) = (halves.next(), halves.next(), halves.next()) else {
        return None;
    };
    Some((u64::from(hex32(high)?) << 32) | u64::from(hex32(low)?))
}

/// One to eight hex digits, and nothing else: `from_str_radix` also takes a
/// sign, and any number of leading zeros.
#[must_use]
pub fn parse_hex32(digits: &str) -> Option<u32> {
    hex32(digits.as_bytes())
}

fn hex32(digits: &[u8]) -> Option<u32> {
    if digits.is_empty() || digits.len() > 8 {
        return None;
    }
    digits.iter().try_fold(0, |value, digit| {
        Some((value << 4) | char::from(*digit).to_digit(16)?)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_lsn_is_two_hex_halves() {
        assert_eq!(parse_lsn("0/16B3C90"), Some(0x016B_3C90));
        assert_eq!(parse_lsn("0/0"), Some(0));
        assert_eq!(parse_lsn("1/0"), Some(0x1_0000_0000));
        assert_eq!(parse_lsn("ff/ffffffff"), Some(0xFF_FFFF_FFFF));
        assert_eq!(parse_lsn("  0/16B3C90\n"), Some(0x016B_3C90));
        for malformed in ["", "0", "0/", "/0", "invalid", "0/0/0", "zz/1", "0 / 1"] {
            assert_eq!(parse_lsn(malformed), None, "{malformed:?}");
        }
    }

    #[test]
    fn a_formatted_lsn_reads_back() {
        assert_eq!(format_lsn(0x016B_3C90), "0/16B3C90");
        for lsn in [0, 0x1_0000_0000, 0xFF_0000_0001, u64::MAX] {
            assert_eq!(parse_lsn(&format_lsn(lsn)), Some(lsn));
        }
    }

    /// `pg_lsn_in` refuses each of these. Read leniently, a low half of nine
    /// digits spills into the high one and names another position.
    #[test]
    fn what_postgres_refuses_is_no_lsn() {
        for malformed in ["0/1FFFFFFFF", "123456789/0", "0/000000001", "+1/0", "0/+1"] {
            assert_eq!(parse_lsn(malformed), None, "{malformed:?}");
        }
    }
}
