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
/// keeps its glob semantics.
#[must_use]
pub fn host_match(pattern: &str, host: &str) -> bool {
  if pattern.contains('/')
    && let Some(matched) = cidr_match(pattern, host)
  {
    return matched;
  }
  host_glob_match(pattern.as_bytes(), host.as_bytes())
}

/// CIDR network match of one pattern and address.
fn cidr_match(pattern: &str, host: &str) -> Option<bool> {
  let (network, prefix) = pattern.split_once('/')?;
  let network: IpAddr = network.parse().ok()?;
  let prefix: u8 = prefix.parse().ok()?;
  let host: IpAddr = host.parse().ok()?;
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
  wildcard_match(pattern, raw, b'*', b'?')
}

/// Linear key-pattern match supporting `*`, `?` and backslash escapes.
pub(crate) fn key_glob_match(pattern: &[u8], raw: &[u8]) -> bool {
  wildcard_match(pattern, raw, b'*', b'?')
}

/// Shared linear wildcard matcher.
fn wildcard_match(pattern: &[u8], raw: &[u8], star: u8, one: u8) -> bool {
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
          Some(&literal) if literal.eq_ignore_ascii_case(&raw[hi]) => {
            pi += 2;
            hi += 1;
            continue;
          }
          _ => {}
        }
      } else if byte.eq_ignore_ascii_case(&raw[hi]) {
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
