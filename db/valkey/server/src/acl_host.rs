//! Peer-host matching for `host:<cidr>` ACL clauses.

use core::net::IpAddr;

/// Canonical textual form of one peer address.
#[must_use]
pub fn canonical_host(host: &str) -> String {
  match host.parse::<IpAddr>() {
    Ok(addr) => addr.to_canonical().to_string(),
    Err(_) => host.to_ascii_lowercase(),
  }
}

/// Whether `host` matches one ACL host pattern.
///
/// A pattern carrying a `/` is first interpreted as a CIDR network; a malformed
/// network falls back to wildcard matching, so a host name containing a slash
/// keeps its glob semantics. Both the peer and an IP-literal pattern are
/// canonicalized first, so an IPv4-mapped IPv6 peer reaches the same rule as
/// its IPv4 form.
#[must_use]
pub fn host_match(pattern: &str, host: &str) -> bool {
  let host = canonical_host(host);
  if pattern.contains('/')
    && let Some(matched) = cidr_match(pattern, &host)
  {
    return matched;
  }
  if let Ok(pattern_ip) = pattern.parse::<IpAddr>() {
    return match host.parse::<IpAddr>() {
      Ok(host_ip) => pattern_ip.to_canonical() == host_ip.to_canonical(),
      Err(_) => false,
    };
  }
  host_glob_match(pattern.as_bytes(), host.as_bytes())
}

/// CIDR network match of one pattern and address.
fn cidr_match(pattern: &str, host: &str) -> Option<bool> {
  let (network, prefix) = pattern.split_once('/')?;
  let network: IpAddr = network.parse().ok()?;
  let mut prefix: u8 = prefix.parse().ok()?;
  let host: IpAddr = host.parse().ok()?;
  let mapped = matches!(&network, IpAddr::V6(addr) if addr.to_ipv4_mapped().is_some());
  let network = network.to_canonical();
  let host = host.to_canonical();
  if mapped {
    // An IPv4-mapped network uses 96 leading bits for the mapping, so its
    // canonical IPv4 prefix is measured after dropping those bits.
    let Some(adjusted) = prefix.checked_sub(96) else {
      return Some(false);
    };
    prefix = adjusted;
  }
  match (network, host) {
    (IpAddr::V4(network), IpAddr::V4(host)) if prefix <= 32 => {
      let mask = if prefix == 0 {
        0
      } else {
        u32::MAX << (32 - prefix)
      };
      Some(u32::from(network) & mask == u32::from(host) & mask)
    }
    (IpAddr::V6(network), IpAddr::V6(host)) if prefix <= 128 => {
      let mask = if prefix == 0 {
        0
      } else {
        u128::MAX << (128 - prefix)
      };
      Some(u128::from(network) & mask == u128::from(host) & mask)
    }
    _ => Some(false),
  }
}

/// Linear wildcard match supporting `*`, `?` and backslash escapes.
fn host_glob_match(pattern: &[u8], raw: &[u8]) -> bool {
  wildcard_match(pattern, raw, b'*', b'?', true)
}

/// Linear key-pattern match supporting `*`, `?` and backslash escapes.
///
/// Key patterns are case-sensitive, unlike host patterns.
pub(crate) fn key_glob_match(pattern: &[u8], raw: &[u8]) -> bool {
  wildcard_match(pattern, raw, b'*', b'?', false)
}

/// Shared linear wildcard matcher.
fn wildcard_match(pattern: &[u8], raw: &[u8], star: u8, one: u8, ignore_case: bool) -> bool {
  let (mut pi, mut hi) = (0_usize, 0_usize);
  let mut backtrack: Option<(usize, usize)> = None;
  while hi < raw.len() {
    if pi < pattern.len() {
      let byte = pattern[pi];
      if byte == star {
        backtrack = Some((pi, hi));
        pi += 1;
        continue;
      }
      if byte == one {
        pi += 1;
        hi += 1;
        continue;
      }
      if byte == b'\\' {
        match pattern.get(pi + 1) {
          Some(&literal) if byte_eq(literal, raw[hi], ignore_case) => {
            pi += 2;
            hi += 1;
            continue;
          }
          _ => {}
        }
      } else if byte_eq(byte, raw[hi], ignore_case) {
        pi += 1;
        hi += 1;
        continue;
      }
    }
    match backtrack {
      Some((star_pi, star_hi)) => {
        pi = star_pi + 1;
        hi = star_hi + 1;
        backtrack = Some((star_pi, star_hi + 1));
      }
      None => return false,
    }
  }
  while pi < pattern.len() {
    if pattern[pi] == star {
      pi += 1;
    } else {
      return false;
    }
  }
  true
}

/// Compares two pattern bytes, optionally ignoring ASCII case.
#[inline]
fn byte_eq(left: u8, right: u8, ignore_case: bool) -> bool {
  if ignore_case {
    left.eq_ignore_ascii_case(&right)
  } else {
    left == right
  }
}
