use core::{net::Ipv6Addr, str};

use byte_hex::{hex_digit, hex_pair};

/// Exact byte length of a canonical lowercase `ip6.arpa.` reverse domain name.
pub const IP6_ARPA_MAX_LEN: usize = 73;

/// Length of the 32 dot-terminated nibbles preceding `ip6.arpa.`.
const NIBBLE_PART_LEN: usize = 64;
/// Length of the 32 dot-separated nibbles before `.ip6.arpa`.
const NIBBLE_DOMAIN_LEN: usize = 63;
/// Canonical trailing reverse-zone suffix.
const ARPA_SUFFIX: &[u8; 9] = b"ip6.arpa.";
/// Dotted reverse-zone suffix matched after stripping an optional trailing dot.
const ARPA_DOTTED_SUFFIX: &[u8; 9] = b".ip6.arpa";

/// Encodes an IPv6 address into a 73-byte lowercase `ip6.arpa.` domain name.
#[must_use]
pub fn encode_ip6_arpa(addr: Ipv6Addr, buf: &mut [u8; IP6_ARPA_MAX_LEN]) -> &str {
  let raw = addr.octets();
  let (nibble_part, suffix_part) = buf.split_at_mut(NIBBLE_PART_LEN);
  for (byte, chunk) in raw.iter().rev().zip(nibble_part.as_chunks_mut::<4>().0) {
    let [hi, lo] = hex_pair(*byte);
    chunk[0] = lo;
    chunk[1] = b'.';
    chunk[2] = hi;
    chunk[3] = b'.';
  }
  suffix_part.copy_from_slice(ARPA_SUFFIX);
  // SAFETY: hexadecimal digits, `b'.'`, and `ARPA_SUFFIX` are strictly ASCII bytes, so `buf` is valid UTF-8.
  unsafe { str::from_utf8_unchecked(buf) }
}

/// Decodes a case-insensitive `ip6.arpa` domain name (optional trailing dot).
#[must_use]
pub fn decode_ip6_arpa(name: &str) -> Option<Ipv6Addr> {
  let raw_name = name.as_bytes();
  let trimmed = raw_name.strip_suffix(b".").unwrap_or(raw_name);
  let prefix = strip_arpa_suffix(trimmed)?;
  if prefix.len() != NIBBLE_DOMAIN_LEN {
    return None;
  }

  let mut raw = [0u8; 16];
  let mut iter = prefix.iter().copied();
  for slot in raw.iter_mut().rev() {
    let low = hex_digit(iter.next()?)?;
    if iter.next()? != b'.' {
      return None;
    }
    let high = hex_digit(iter.next()?)?;
    if let Some(sep) = iter.next()
      && sep != b'.'
    {
      return None;
    }
    *slot = (high << 4) | low;
  }
  Some(Ipv6Addr::from(raw))
}

#[inline]
fn strip_arpa_suffix(raw: &[u8]) -> Option<&[u8]> {
  let split = raw.len().checked_sub(ARPA_DOTTED_SUFFIX.len())?;
  let (head, tail) = raw.split_at(split);
  if tail.eq_ignore_ascii_case(ARPA_DOTTED_SUFFIX) {
    Some(head)
  } else {
    None
  }
}
