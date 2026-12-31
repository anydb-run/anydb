//! Transport protection mode selection for cluster peer links.
//!
//! This module is a pure value-type policy layer: it maps fault-domain locality
//! and network class onto a transport protection mode without performing any IO
//! or dynamic dispatch.

use anydb_spi_type::{LinkScope, Locality, NetClass};

/// Transport protection mode selected for a cluster peer link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportMode {
  /// Intra-datacenter private link using CRC32C framing without TLS overhead.
  PlainCrc32c,
  /// Encrypted and authenticated mTLS/AEAD link for cross-DC, cross-region, or public hops.
  MtlsAead {
    /// Whether wire payload compression is enabled on this link.
    compress: bool,
  },
}

/// Selects the transport security mode from fault-domain locality and network class.
///
/// Intra-datacenter private links (`SameHost`, `SameRack`, `SameDc` with `NetClass::Private`)
/// use `PlainCrc32c`; cross-datacenter, cross-region, or `NetClass::Public` links enforce
/// `MtlsAead { compress: true }`.
#[inline]
#[must_use]
pub const fn transport_mode_for(
  local: &Locality,
  remote: &Locality,
  net_class: NetClass,
) -> TransportMode {
  match net_class {
    NetClass::Public => TransportMode::MtlsAead { compress: true },
    NetClass::Private => match local.scope_to(remote) {
      LinkScope::SameHost | LinkScope::SameRack | LinkScope::SameDc => TransportMode::PlainCrc32c,
      LinkScope::SameRegion | LinkScope::CrossRegion => TransportMode::MtlsAead { compress: true },
    },
  }
}
