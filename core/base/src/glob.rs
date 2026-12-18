//! Byte-oriented glob matching for opaque keys and ACL patterns.
//!
//! A single forward scan with one backtracking point keeps the hot path
//! allocation-free: `*` remembers the last split, `?` consumes one byte and
//! bracket classes are parsed in place. Patterns operate on raw bytes, so a
//! non-UTF-8 key matches exactly like the engine stores it.

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Matches one glob pattern against raw bytes.
///
/// `*` matches any run, `?` matches one byte, `[a-z]` matches one byte from a
/// class (`^` negates the first position), and `\` escapes the next byte.
pub fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
  let (mut p, mut t) = (0, 0);
  let mut star: Option<(usize, usize)> = None;
  while t < text.len() {
    if p < pattern.len() {
      match pattern[p] {
        b'*' => {
          star = Some((p, t));
          p += 1;
          continue;
        }
        b'?' => {
          p += 1;
          t += 1;
          continue;
        }
        b'[' => {
          if let Some((hit, next)) = class_match(pattern, p, text[t]) {
            if hit {
              p = next;
              t += 1;
              continue;
            }
          } else if pattern[p] == text[t] {
            // An unterminated class is a literal opening bracket.
            p += 1;
            t += 1;
            continue;
          }
        }
        b'\\' if p + 1 < pattern.len() => {
          if pattern[p + 1] == text[t] {
            p += 2;
            t += 1;
            continue;
          }
        }
        byte => {
          if byte == text[t] {
            p += 1;
            t += 1;
            continue;
          }
        }
      }
    }
    let Some((star_p, star_t)) = star else {
      return false;
    };
    star = Some((star_p, star_t + 1));
    p = star_p + 1;
    t = star_t + 1;
  }
  while p < pattern.len() && pattern[p] == b'*' {
    p += 1;
  }
  p == pattern.len()
}

/// Parses one bracket class starting at `open`.
///
/// Returns the match result and the index just after `]`, or `None` when the
/// class has no closing bracket and must be treated as a literal `[`.
fn class_match(pattern: &[u8], open: usize, byte: u8) -> Option<(bool, usize)> {
  let mut idx = open + 1;
  let negate = pattern.get(idx) == Some(&b'^');
  if negate {
    idx += 1;
  }
  let mut hit = false;
  let mut first = true;
  while idx < pattern.len() {
    if pattern[idx] == b']' && !first {
      return Some((hit != negate, idx + 1));
    }
    first = false;
    let (low, next) = class_byte(pattern, idx)?;
    idx = next;
    if idx < pattern.len()
      && pattern[idx] == b'-'
      && idx + 1 < pattern.len()
      && pattern[idx + 1] != b']'
    {
      let (high, after) = class_byte(pattern, idx + 1)?;
      idx = after;
      let (low, high) = if low <= high {
        (low, high)
      } else {
        (high, low)
      };
      if low <= byte && byte <= high {
        hit = true;
      }
    } else if low == byte {
      hit = true;
    }
  }
  None
}

/// Reads one literal or escaped byte of a bracket class.
fn class_byte(pattern: &[u8], idx: usize) -> Option<(u8, usize)> {
  let byte = *pattern.get(idx)?;
  if byte == b'\\' {
    let escaped = *pattern.get(idx + 1)?;
    Some((escaped, idx + 2))
  } else {
    Some((byte, idx + 1))
  }
}

/// ASCII case-insensitive SQL `LIKE` match with `%`, `_` and `\` escapes.
///
/// MariaDB and MySQL host comparisons fold only ASCII case, so a non-ASCII byte
/// is compared verbatim. The scan keeps one backtracking point, making a pattern
/// with many `%` still linear.
pub fn sql_like_match_ascii_ci(pattern: &[u8], text: &[u8]) -> bool {
  let (mut p, mut t) = (0_usize, 0_usize);
  let mut star: Option<(usize, usize)> = None;
  while t < text.len() {
    if p < pattern.len() {
      match pattern[p] {
        b'%' => {
          star = Some((p, t));
          p += 1;
          continue;
        }
        b'_' => {
          p += 1;
          t += 1;
          continue;
        }
        b'\\' if p + 1 < pattern.len() => {
          if pattern[p + 1].eq_ignore_ascii_case(&text[t]) {
            p += 2;
            t += 1;
            continue;
          }
        }
        byte => {
          if byte.eq_ignore_ascii_case(&text[t]) {
            p += 1;
            t += 1;
            continue;
          }
        }
      }
    }
    let Some((star_p, star_t)) = star else {
      return false;
    };
    star = Some((star_p, star_t + 1));
    p = star_p + 1;
    t = star_t + 1;
  }
  while p < pattern.len() && pattern[p] == b'%' {
    p += 1;
  }
  p == pattern.len()
}

/// One pre-parsed IPv4 or IPv6 network.
///
/// An IPv4-mapped IPv6 address is normalized to IPv4, including the 96-bit
/// prefix adjustment, so `::ffff:10.0.0.1` matches `10.0.0.0/8` instead of
/// silently living in a different family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CidrNet {
  network: IpAddr,
  prefix: u8,
}

impl CidrNet {
  /// Parses `address/prefix`, normalizing IPv4-mapped IPv6 networks.
  pub fn parse(text: &str) -> Option<Self> {
    let (network, prefix) = text.split_once('/')?;
    let network: IpAddr = network.parse().ok()?;
    let prefix: u8 = prefix.parse().ok()?;
    Self::new(network, prefix)
  }

  /// Builds a network, rejecting an out-of-range prefix.
  pub fn new(network: IpAddr, prefix: u8) -> Option<Self> {
    if let IpAddr::V6(v6) = network
      && let Some(v4) = v6.to_ipv4_mapped()
    {
      if prefix < 96 {
        return None;
      }
      return Self::new(IpAddr::V4(v4), prefix - 96);
    }
    let network = match network {
      IpAddr::V4(v4) if prefix <= 32 => IpAddr::V4(Ipv4Addr::from(u32::from(v4) & v4_mask(prefix))),
      IpAddr::V6(v6) if prefix <= 128 => {
        IpAddr::V6(Ipv6Addr::from(u128::from(v6) & v6_mask(prefix)))
      }
      _ => return None,
    };
    Some(Self { network, prefix })
  }

  /// Network address with the host bits cleared.
  #[inline]
  pub fn network(self) -> IpAddr {
    self.network
  }

  /// Prefix length in the normalized address family.
  #[inline]
  pub const fn prefix(self) -> u8 {
    self.prefix
  }

  /// Whether `host` lies inside this network.
  pub fn contains(self, host: IpAddr) -> bool {
    let host = normalize_mapped(host);
    match (self.network, host) {
      (IpAddr::V4(network), IpAddr::V4(host)) => {
        let mask = v4_mask(self.prefix);
        u32::from(network) & mask == u32::from(host) & mask
      }
      (IpAddr::V6(network), IpAddr::V6(host)) => {
        let mask = v6_mask(self.prefix);
        u128::from(network) & mask == u128::from(host) & mask
      }
      _ => false,
    }
  }
}

/// Folds an IPv4-mapped IPv6 address back to its IPv4 form.
#[inline]
fn normalize_mapped(ip: IpAddr) -> IpAddr {
  match ip {
    IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
      Some(v4) => IpAddr::V4(v4),
      None => ip,
    },
    IpAddr::V4(_) => ip,
  }
}

/// Mask of one IPv4 prefix length.
#[inline]
fn v4_mask(prefix: u8) -> u32 {
  if prefix == 0 {
    0
  } else {
    u32::MAX << (32 - prefix)
  }
}

/// Mask of one IPv6 prefix length.
#[inline]
fn v6_mask(prefix: u8) -> u128 {
  if prefix == 0 {
    0
  } else {
    u128::MAX << (128 - prefix)
  }
}

/// Pre-parsed host pattern for repeated ACL checks.
///
/// Building a matcher parses the CIDR prefix once; every later [`Self::matches`]
/// call only masks two integers or runs the linear wildcard scan. A pattern
/// containing `/` that is not a valid network keeps its previous glob meaning.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HostMatcher {
  /// One parsed network prefix.
  Cidr(CidrNet),
  /// One glob pattern in MariaDB `LIKE` form.
  Glob(Vec<u8>),
}

impl HostMatcher {
  /// Pre-compiles one MariaDB-style host pattern.
  pub fn new(pattern: &str) -> Self {
    if pattern.contains('/')
      && let Some(cidr) = CidrNet::parse(pattern)
    {
      return Self::Cidr(cidr);
    }
    Self::Glob(pattern.as_bytes().to_vec())
  }

  /// Whether `host` matches the compiled pattern.
  pub fn matches(&self, host: &str) -> bool {
    match self {
      Self::Cidr(cidr) => host
        .parse::<IpAddr>()
        .map(|ip| cidr.contains(ip))
        .unwrap_or(false),
      Self::Glob(pattern) => sql_like_match_ascii_ci(pattern, host.as_bytes()),
    }
  }
}

/// One-shot host match for callers that do not cache the compiled pattern.
pub fn host_match(pattern: &str, host: &str) -> bool {
  HostMatcher::new(pattern).matches(host)
}
