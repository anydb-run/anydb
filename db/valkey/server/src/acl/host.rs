//! Peer-host matching and strict CIDR validation for `host:` ACL clauses.

use core::{net::IpAddr, str::from_utf8};

use anydb_base::glob_match;

use crate::error::{Error, Result};

/// Canonical textual form of one peer address.
#[must_use]
pub(crate) fn canonical_host(host: &str) -> String {
  match host.parse::<IpAddr>() {
    Ok(addr) => addr.to_canonical().to_string(),
    Err(_) => host.to_ascii_lowercase(),
  }
}

/// Validates one host rule pattern at clause-application time.
///
/// A pattern carrying `/` is a CIDR network and must parse completely, so an
/// out-of-range prefix such as `10.0.0.0/999` is rejected instead of degrading
/// to a wildcard glob at match time. A pattern without `/` is an address or a
/// host glob.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for an empty pattern or a malformed CIDR.
pub(crate) fn validate_host_pattern(pattern: &[u8]) -> Result<()> {
  if pattern.is_empty() {
    return Err(Error::Protocol("empty ACL host pattern"));
  }
  let Ok(text) = from_utf8(pattern) else {
    return Err(Error::Protocol("invalid ACL host pattern"));
  };
  if text
    .bytes()
    .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
  {
    return Err(Error::Protocol("invalid ACL host pattern"));
  }
  if text.contains('/') {
    parse_cidr(text).ok_or(Error::Protocol("invalid ACL host CIDR"))?;
  }
  Ok(())
}

/// Whether `host` matches one validated ACL host pattern.
///
/// The pattern is matched as CIDR when it carries `/`, as an IP literal when it
/// parses as one, and as a case-insensitive host glob otherwise. A malformed
/// CIDR never falls through to glob matching: it simply matches nothing.
#[must_use]
pub(crate) fn host_match(pattern: &str, host: &str) -> bool {
  let host = canonical_host(host);
  if pattern.contains('/') {
    return parse_cidr(pattern)
      .and_then(|cidr| cidr.matches(&host))
      .unwrap_or(false);
  }
  if let Ok(pattern_ip) = pattern.parse::<IpAddr>() {
    return match host.parse::<IpAddr>() {
      Ok(host_ip) => pattern_ip.to_canonical() == host_ip.to_canonical(),
      Err(_) => false,
    };
  }
  host_glob_match(pattern.as_bytes(), host.as_bytes())
}

/// One parsed CIDR network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cidr {
  /// Network address already canonicalized.
  network: IpAddr,
  /// Prefix length measured after canonicalization.
  prefix: u8,
}

impl Cidr {
  /// Whether one canonical textual peer address falls inside this network.
  fn matches(&self, host: &str) -> Option<bool> {
    let host: IpAddr = host.parse().ok()?;
    let host = host.to_canonical();
    match (self.network, host) {
      (IpAddr::V4(network), IpAddr::V4(host)) => {
        let mask = mask_v4(self.prefix);
        Some(u32::from(network) & mask == u32::from(host) & mask)
      }
      (IpAddr::V6(network), IpAddr::V6(host)) => {
        let mask = mask_v6(self.prefix);
        Some(u128::from(network) & mask == u128::from(host) & mask)
      }
      _ => Some(false),
    }
  }
}

/// Parses one strict CIDR network.
///
/// An IPv4-mapped IPv6 network keeps its 96-bit mapping prefix, so the caller
/// only has to measure the address bytes that remain after canonicalization.
fn parse_cidr(pattern: &str) -> Option<Cidr> {
  let (network, prefix) = pattern.split_once('/')?;
  let network: IpAddr = network.parse().ok()?;
  // Only an unsigned decimal prefix is valid; `parse` alone would accept `+24`.
  if prefix.is_empty() || !prefix.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let raw_prefix: u16 = prefix.parse().ok()?;
  let mapped = matches!(&network, IpAddr::V6(addr) if addr.to_ipv4_mapped().is_some());
  let network = network.to_canonical();
  let prefix = match network {
    IpAddr::V4(_) if mapped => raw_prefix.checked_sub(96)?,
    IpAddr::V4(_) => raw_prefix,
    IpAddr::V6(_) => raw_prefix,
  };
  let limit = match network {
    IpAddr::V4(_) => 32,
    IpAddr::V6(_) => 128,
  };
  if prefix > limit {
    return None;
  }
  Some(Cidr {
    network,
    prefix: u8::try_from(prefix).ok()?,
  })
}

/// Mask of one IPv4 prefix length.
fn mask_v4(prefix: u8) -> u32 {
  if prefix == 0 {
    0
  } else {
    u32::MAX << (32 - prefix)
  }
}

/// Mask of one IPv6 prefix length.
fn mask_v6(prefix: u8) -> u128 {
  if prefix == 0 {
    0
  } else {
    u128::MAX << (128 - prefix)
  }
}

/// Host-pattern match supporting `*`, `?`, bracket classes and escapes.
///
/// Host rules are case-insensitive, so both sides are folded to ASCII lower
/// case before the shared byte-oriented matcher runs.
fn host_glob_match(pattern: &[u8], raw: &[u8]) -> bool {
  let pattern_li: Vec<u8> = pattern.iter().map(u8::to_ascii_lowercase).collect();
  let raw_li: Vec<u8> = raw.iter().map(u8::to_ascii_lowercase).collect();
  glob_match(&pattern_li, &raw_li)
}

/// Key-pattern match supporting `*`, `?`, bracket classes and escapes.
///
/// Key patterns are case-sensitive, unlike host patterns.
pub(crate) fn key_glob_match(pattern: &[u8], raw: &[u8]) -> bool {
  glob_match(pattern, raw)
}
