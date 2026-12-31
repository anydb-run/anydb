use core::net::Ipv6Addr;

/// An IPv6 `/64` network prefix stored as eight big-endian octets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Prefix64([u8; 8]);

impl Prefix64 {
  /// Constructs a `/64` prefix from eight network-order bytes.
  #[must_use]
  #[inline]
  pub const fn from_octets(raw: [u8; 8]) -> Self {
    Self(raw)
  }

  /// Extracts the upper 64 bits from an IPv6 address, clearing the host bits.
  #[must_use]
  #[inline]
  pub const fn from_ipv6(addr: Ipv6Addr) -> Self {
    let raw = addr.octets();
    Self([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ])
  }

  /// Returns the eight network-order prefix bytes.
  #[must_use]
  #[inline]
  pub const fn octets(self) -> [u8; 8] {
    self.0
  }

  /// Returns the base network address with the low 64 bits zeroed.
  #[must_use]
  #[inline]
  pub const fn network(self) -> Ipv6Addr {
    self.compose(0)
  }

  /// Returns `true` when `addr` shares this `/64` prefix.
  #[must_use]
  #[inline]
  pub const fn contains(self, addr: Ipv6Addr) -> bool {
    let raw = addr.octets();
    u64::from_be_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]) == u64::from_be_bytes(self.0)
  }

  /// Combines this `/64` prefix with a 64-bit interface identifier.
  #[must_use]
  #[inline]
  pub const fn compose(self, iid: u64) -> Ipv6Addr {
    let hi = u64::from_be_bytes(self.0);
    Ipv6Addr::from_bits(((hi as u128) << 64) | (iid as u128))
  }
}
