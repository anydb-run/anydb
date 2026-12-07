//! Host pattern matching and `CLIENT_CONNECT_ATTRS` decoding.
//!
//! MariaDB accounts are `'user'@'host'` pairs. The host half is a glob over the
//! client address, where `%` matches any sequence and `_` matches one byte; a
//! backslash makes the next byte literal. An IPv4 or IPv6 network with a prefix
//! length (`10.0.0.0/8`, `2001:db8::/32`) matches every address inside the
//! network's masked prefix. Matching is ASCII case-insensitive, mirroring the
//! server's host comparison.

use core::{net::IpAddr, str::from_utf8};

/// Key of the tenant connection attribute used by every protocol front end.
pub const TENANT_ATTR: &str = "_tenant";

/// Whether `host` matches the MariaDB host `pattern`.
///
/// A pattern that carries a prefix length is first tried as a CIDR network; a
/// malformed network falls back to the wildcard scan, so a host name that
/// contains a slash keeps its previous glob semantics.
#[must_use]
pub fn host_match(pattern: &str, host: &str) -> bool {
  if pattern.contains('/')
    && let Some(matched) = cidr_match(pattern, host)
  {
    return matched;
  }
  glob_match(pattern, host)
}

/// Whether `host` falls inside the CIDR `pattern`.
///
/// Returns `None` when `pattern` is not a valid `address/prefix` pair, so the
/// caller can fall back to glob matching.
fn cidr_match(pattern: &str, host: &str) -> Option<bool> {
  let (network, prefix) = pattern.split_once('/')?;
  let network: IpAddr = network.parse().ok()?;
  let prefix: u8 = prefix.parse().ok()?;
  let host: IpAddr = host.parse().ok()?;
  match (network, host) {
    (IpAddr::V4(network), IpAddr::V4(host)) if prefix <= 32 => {
      let mask = v4_mask(prefix);
      Some(u32::from(network) & mask == u32::from(host) & mask)
    }
    (IpAddr::V6(network), IpAddr::V6(host)) if prefix <= 128 => {
      let mask = v6_mask(prefix);
      Some(u128::from(network) & mask == u128::from(host) & mask)
    }
    _ => Some(false),
  }
}

/// Mask of one IPv4 prefix length.
fn v4_mask(prefix: u8) -> u32 {
  if prefix == 0 {
    0
  } else {
    u32::MAX << (32 - prefix)
  }
}

/// Mask of one IPv6 prefix length.
fn v6_mask(prefix: u8) -> u128 {
  if prefix == 0 {
    0
  } else {
    u128::MAX << (128 - prefix)
  }
}

/// Linear wildcard scan with backslash escapes.
///
/// The `%` fallback only remembers the most recent star, so the scan stays
/// linear even for a pattern with many wildcards.
fn glob_match(pattern: &str, host: &str) -> bool {
  let pat = pattern.as_bytes();
  let raw = host.as_bytes();
  let (mut pi, mut hi) = (0_usize, 0_usize);
  let mut star: Option<(usize, usize)> = None;
  while hi < raw.len() {
    if pi < pat.len() {
      match pat[pi] {
        b'%' => {
          star = Some((pi, hi));
          pi += 1;
          continue;
        }
        b'_' => {
          pi += 1;
          hi += 1;
          continue;
        }
        b'\\' => {
          let (literal, width) = escaped_literal(pat, pi);
          if literal.eq_ignore_ascii_case(&raw[hi]) {
            pi += width;
            hi += 1;
            continue;
          }
        }
        byte if byte.eq_ignore_ascii_case(&raw[hi]) => {
          pi += 1;
          hi += 1;
          continue;
        }
        _ => {}
      }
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
  trailing_wildcards(pat, pi)
}

/// Literal byte behind an escape and the pattern width it consumes.
fn escaped_literal(pat: &[u8], pos: usize) -> (u8, usize) {
  match pat.get(pos + 1) {
    Some(&literal) => (literal, 2),
    None => (b'\\', 1),
  }
}

/// Whether the pattern tail starting at `pos` matches only wildcards.
fn trailing_wildcards(pat: &[u8], pos: usize) -> bool {
  let mut idx = pos;
  while idx < pat.len() {
    match pat[idx] {
      b'%' => idx += 1,
      // An escape that survived the host bytes needs one more byte to match.
      b'\\' => return false,
      _ => return false,
    }
  }
  true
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
