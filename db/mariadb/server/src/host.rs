//! Host pattern matching and `CLIENT_CONNECT_ATTRS` decoding.
//!
//! MariaDB accounts are `'user'@'host'` pairs. The host half is a glob over the
//! client address, where `%` matches any sequence and `_` matches one byte.
//! Matching is ASCII case-insensitive, mirroring the server's host comparison.

use core::str::from_utf8;

/// Key of the tenant connection attribute used by every protocol front end.
pub const TENANT_ATTR: &str = "_tenant";

/// Whether `host` matches the MariaDB host `pattern`.
///
/// The implementation is the linear wildcard scan, so a pattern with many `%`
/// and `_` bytes never backtracks exponentially.
#[must_use]
pub fn host_match(pattern: &str, host: &str) -> bool {
  let pat = pattern.as_bytes();
  let raw = host.as_bytes();
  let (mut pi, mut hi) = (0_usize, 0_usize);
  let mut star: Option<(usize, usize)> = None;
  while hi < raw.len() {
    if pi < pat.len() && (pat[pi] == b'_' || pat[pi].eq_ignore_ascii_case(&raw[hi])) {
      pi += 1;
      hi += 1;
      continue;
    }
    if pat.get(pi) == Some(&b'%') {
      star = Some((pi, hi));
      pi += 1;
      continue;
    }
    match star {
      Some((star_pi, star_hi)) => {
        pi = star_pi + 1;
        hi = star_hi + 1;
        star = Some((star_pi, star_hi + 1));
      }
      None => return false,
    }
  }
  while pat.get(pi) == Some(&b'%') {
    pi += 1;
  }
  pi == pat.len()
}

/// Reads one connection attribute value out of the raw `CLIENT_CONNECT_ATTRS`
/// payload.
///
/// The payload is a sequence of length-encoded key/value string pairs. A
/// malformed length or a missing key yields `None`, so a corrupt attribute
/// blob can never route a login to a tenant.
#[must_use]
pub fn connect_attr<'a>(raw: &'a [u8], key: &str) -> Option<&'a str> {
  let mut pos = 0_usize;
  while pos < raw.len() {
    let (name_len, next) = lenenc(raw, pos)?;
    let name_end = next.checked_add(name_len)?;
    let name = from_utf8(raw.get(next..name_end)?).ok()?;
    pos = name_end;
    let (value_len, next) = lenenc(raw, pos)?;
    let value_end = next.checked_add(value_len)?;
    let value = from_utf8(raw.get(next..value_end)?).ok()?;
    pos = value_end;
    if name == key {
      return Some(value);
    }
  }
  None
}

/// Decodes one length-encoded integer and returns it with the next offset.
fn lenenc(raw: &[u8], pos: usize) -> Option<(usize, usize)> {
  let first = *raw.get(pos)?;
  match first {
    0x00..=0xfa => Some((usize::from(first), pos + 1)),
    0xfc => {
      let end = pos.checked_add(3)?;
      let raw = raw.get(pos + 1..end)?;
      Some((usize::from(u16::from_le_bytes([raw[0], raw[1]])), end))
    }
    0xfd => {
      let end = pos.checked_add(4)?;
      let raw = raw.get(pos + 1..end)?;
      let value = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
      Some((usize::try_from(value).ok()?, end))
    }
    0xfe => {
      let end = pos.checked_add(9)?;
      let raw = raw.get(pos + 1..end)?;
      let value = u64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
      ]);
      Some((usize::try_from(value).ok()?, end))
    }
    _ => None,
  }
}
