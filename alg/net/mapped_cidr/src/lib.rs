//! Canonical network membership for dual-stack applications.
#![no_std]
#![forbid(unsafe_code)]

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Coarse IP address reachability class for dual-stack routing and policy checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NetClass {
  /// Loopback address (`127.0.0.0/8` or `::1`).
  Loopback,
  /// Link-local address (`169.254.0.0/16` or `fe80::/10`).
  LinkLocal,
  /// RFC 1918 IPv4 private address or IPv6 ULA (`fc00::/7`).
  Private,
  /// Carrier-grade NAT shared space (`100.64.0.0/10`, RFC 6598).
  Cgnat,
  /// Multicast address (`224.0.0.0/4` or `ff00::/8`).
  Multicast,
  /// Documentation address (`192.0.2.0/24`, `198.51.100.0/24`,
  /// `203.0.113.0/24`, or `2001:db8::/32`).
  Documentation,
  /// Benchmarking address (`198.18.0.0/15` or `2001:2::/48`).
  Benchmark,
  /// IPv6 to IPv4 translation address (`64:ff9b::/96` or `64:ff9b:1::/48`).
  Nat64,
  /// Reserved, deprecated, or non-routable address space.
  Reserved,
  /// Unspecified address (`0.0.0.0` or `::`).
  Unspecified,
  /// Publicly routable unicast address.
  Public,
}

impl NetClass {
  /// Classifies a dual-stack IP address, folding IPv4-mapped IPv6 (`::ffff:0:0/96`) to IPv4.
  #[inline]
  #[must_use]
  pub const fn classify(ip: IpAddr) -> Self {
    classify_ip(ip)
  }

  /// Classifies an IPv4 address.
  #[inline]
  #[must_use]
  pub const fn classify_v4(ip: Ipv4Addr) -> Self {
    classify_v4(ip)
  }

  /// Classifies an IPv6 address, folding IPv4-mapped IPv6 (`::ffff:0:0/96`) to IPv4.
  #[inline]
  #[must_use]
  pub const fn classify_v6(ip: Ipv6Addr) -> Self {
    classify_v6(ip)
  }

  /// Whether this class belongs to private/internal reachability (`Loopback`,
  /// `LinkLocal`, `Private`, or `Cgnat`).
  #[inline]
  #[must_use]
  pub const fn is_private_reach(self) -> bool {
    matches!(
      self,
      Self::Loopback | Self::LinkLocal | Self::Private | Self::Cgnat
    )
  }

  /// Whether this class is a globally routable public unicast address suitable
  /// for outbound SSRF-safe connections.
  #[inline]
  #[must_use]
  pub const fn is_public_unicast(self) -> bool {
    matches!(self, Self::Public)
  }
}

/// Classifies an IPv4 address into its [`NetClass`].
#[inline]
#[must_use]
pub const fn classify_v4(ip: Ipv4Addr) -> NetClass {
  let oct = ip.octets();
  if oct[0] == 0 && oct[1] == 0 && oct[2] == 0 && oct[3] == 0 {
    return NetClass::Unspecified;
  }
  if oct[0] == 0 {
    return NetClass::Reserved;
  }
  if oct[0] == 127 {
    return NetClass::Loopback;
  }
  if oct[0] == 169 && oct[1] == 254 {
    return NetClass::LinkLocal;
  }
  if oct[0] == 10 || (oct[0] == 172 && (oct[1] & 0xf0) == 16) || (oct[0] == 192 && oct[1] == 168) {
    return NetClass::Private;
  }
  if oct[0] == 100 && (oct[1] & 0xc0) == 64 {
    return NetClass::Cgnat;
  }
  if (oct[0] & 0xf0) == 224 {
    return NetClass::Multicast;
  }
  if oct[0] == 192 && oct[1] == 0 && oct[2] == 0 {
    return NetClass::Reserved;
  }
  if (oct[0] == 192 && oct[1] == 0 && oct[2] == 2)
    || (oct[0] == 198 && oct[1] == 51 && oct[2] == 100)
    || (oct[0] == 203 && oct[1] == 0 && oct[2] == 113)
  {
    return NetClass::Documentation;
  }
  if oct[0] == 198 && (oct[1] & 0xfe) == 18 {
    return NetClass::Benchmark;
  }
  if oct[0] >= 240 {
    return NetClass::Reserved;
  }
  NetClass::Public
}

/// Classifies an IPv6 address into its [`NetClass`], folding `::ffff:0:0/96`
/// IPv4-mapped addresses to IPv4.
#[inline]
#[must_use]
pub const fn classify_v6(ip: Ipv6Addr) -> NetClass {
  let bits = ip.to_bits();
  if (bits >> 32) == 0xffff {
    return classify_v4(Ipv4Addr::from_bits(bits as u32));
  }
  if bits == 0 {
    return NetClass::Unspecified;
  }
  if bits == 1 {
    return NetClass::Loopback;
  }
  let segments = ip.segments();
  let seg0 = segments[0];
  if (seg0 & 0xfe00) == 0xfc00 {
    return NetClass::Private;
  }
  if (seg0 & 0xffc0) == 0xfe80 {
    return NetClass::LinkLocal;
  }
  if (seg0 & 0xff00) == 0xff00 {
    return NetClass::Multicast;
  }
  if seg0 == 0x0064 && segments[1] == 0xff9b {
    let well_known = segments[2] == 0 && segments[3] == 0 && segments[4] == 0 && segments[5] == 0;
    if well_known || segments[2] == 1 {
      return NetClass::Nat64;
    }
  }
  if seg0 == 0x2001 && segments[1] == 0x0db8 {
    return NetClass::Documentation;
  }
  if seg0 == 0x2001 && segments[1] == 0x0002 && segments[2] == 0 {
    return NetClass::Benchmark;
  }
  if (bits >> 32) == 0 {
    return NetClass::Reserved;
  }
  if seg0 == 0x2001 && segments[1] == 0 {
    return NetClass::Reserved;
  }
  if seg0 == 0x2002 {
    return NetClass::Reserved;
  }
  if seg0 == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0 {
    return NetClass::Reserved;
  }
  NetClass::Public
}

/// Classifies a dual-stack IP address into its [`NetClass`], folding
/// `::ffff:0:0/96` IPv4-mapped IPv6 addresses to IPv4.
#[inline]
#[must_use]
pub const fn classify_ip(ip: IpAddr) -> NetClass {
  match ip {
    IpAddr::V4(v4) => classify_v4(v4),
    IpAddr::V6(v6) => classify_v6(v6),
  }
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

  /// Builds a normalized IPv4 network, rejecting `prefix > 32`.
  #[inline]
  pub const fn v4(network: Ipv4Addr, prefix: u8) -> Option<Self> {
    if prefix > 32 {
      return None;
    }
    let masked = Ipv4Addr::from_bits(network.to_bits() & v4_mask(prefix));
    Some(Self {
      network: IpAddr::V4(masked),
      prefix,
    })
  }

  /// Builds a normalized IPv6 network, folding IPv4-mapped addresses (`::ffff:0:0/96`) to IPv4.
  #[inline]
  pub const fn v6(network: Ipv6Addr, prefix: u8) -> Option<Self> {
    let bits = network.to_bits();
    if (bits >> 32) == 0xffff {
      if prefix < 96 {
        return None;
      }
      return Self::v4(Ipv4Addr::from_bits(bits as u32), prefix - 96);
    }
    if prefix > 128 {
      return None;
    }
    let masked = Ipv6Addr::from_bits(bits & v6_mask(prefix));
    Some(Self {
      network: IpAddr::V6(masked),
      prefix,
    })
  }

  /// Builds a network, rejecting an out-of-range prefix.
  #[inline]
  pub const fn new(network: IpAddr, prefix: u8) -> Option<Self> {
    match network {
      IpAddr::V4(v4) => Self::v4(v4, prefix),
      IpAddr::V6(v6) => Self::v6(v6, prefix),
    }
  }

  /// Network address with the host bits cleared.
  #[inline]
  pub const fn network(self) -> IpAddr {
    self.network
  }

  /// Prefix length in the normalized address family.
  #[inline]
  pub const fn prefix(self) -> u8 {
    self.prefix
  }

  /// Whether `host` lies inside this network.
  #[inline]
  pub fn contains(self, host: IpAddr) -> bool {
    let host = host.to_canonical();
    match (self.network, host) {
      (IpAddr::V4(network), IpAddr::V4(host)) => {
        let mask = v4_mask(self.prefix);
        u32::from(network) == u32::from(host) & mask
      }
      (IpAddr::V6(network), IpAddr::V6(host)) => {
        let mask = v6_mask(self.prefix);
        u128::from(network) == u128::from(host) & mask
      }
      _ => false,
    }
  }
}

/// Mask of one IPv4 prefix length.
#[inline]
const fn v4_mask(prefix: u8) -> u32 {
  if prefix == 0 {
    0
  } else {
    u32::MAX << (32 - prefix)
  }
}

/// Mask of one IPv6 prefix length.
#[inline]
const fn v6_mask(prefix: u8) -> u128 {
  if prefix == 0 {
    0
  } else {
    u128::MAX << (128 - prefix)
  }
}
