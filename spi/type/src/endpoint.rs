//! Multi-plane, dual-stack network endpoint contracts for cluster members.

use core::{
  cmp::Reverse,
  ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not},
  slice::Iter,
};
use std::net::SocketAddr;

use crate::error::{TypeErr, TypeResult};

/// Maximum number of endpoints declared by a single cluster member.
pub const MAX_NODE_ENDPOINTS: usize = 8;

/// Reachability class of a node network endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum NetClass {
  /// Intra-datacenter private network or dedicated tunnel.
  #[default]
  Private,
  /// Public internet-routable address.
  Public,
}

impl NetClass {
  /// Encodes into a wire discriminant byte.
  #[inline]
  pub const fn raw(self) -> u8 {
    match self {
      Self::Private => 0,
      Self::Public => 1,
    }
  }

  /// Decodes from a wire discriminant byte.
  #[inline]
  pub const fn from_raw(raw: u8) -> TypeResult<Self> {
    match raw {
      0 => Ok(Self::Private),
      1 => Ok(Self::Public),
      _ => Err(TypeErr::InvalidTag(raw)),
    }
  }
}

/// Bitmask of traffic planes served by a [`NodeEndpoint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct PlaneMask(u8);

impl PlaneMask {
  /// Empty plane mask (rejected by endpoint validation).
  pub const EMPTY: Self = Self(0);
  /// Consensus heartbeats, voting, and topology control plane.
  pub const CONTROL: Self = Self(1 << 0);
  /// Low-latency KV 2PC and point-read data plane.
  pub const DATA: Self = Self(1 << 1);
  /// High-throughput EC object stripe, repair, and SST compaction bulk plane.
  pub const BULK: Self = Self(1 << 2);
  /// All defined traffic planes (`CONTROL | DATA | BULK`).
  pub const ALL: Self = Self(Self::CONTROL.0 | Self::DATA.0 | Self::BULK.0);

  /// Wraps raw plane bits without validation.
  #[inline]
  pub const fn from_raw(raw: u8) -> Self {
    Self(raw)
  }

  /// Validates that raw bits contain only defined planes and are non-empty.
  #[inline]
  pub const fn try_from_raw(raw: u8) -> TypeResult<Self> {
    if raw == 0 || (raw & !Self::ALL.0) != 0 {
      Err(TypeErr::InvalidValue("invalid or empty plane mask"))
    } else {
      Ok(Self(raw))
    }
  }

  /// Returns raw plane bits.
  #[inline]
  pub const fn raw(self) -> u8 {
    self.0
  }

  /// Returns `true` when no plane bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Returns `true` when all bits in `other` are present in `self`.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    (self.0 & other.0) == other.0
  }

  /// Returns `true` when `self` shares at least one plane bit with `other`.
  #[inline]
  pub const fn intersects(self, other: Self) -> bool {
    (self.0 & other.0) != 0
  }

  /// Union of two plane masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two plane masks.
  #[inline]
  pub const fn intersect(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }

  /// Difference `self & !other`.
  #[inline]
  pub const fn difference(self, other: Self) -> Self {
    Self(self.0 & !other.0)
  }
}

impl BitAnd for PlaneMask {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self::Output {
    Self(self.0 & rhs.0)
  }
}

impl BitAndAssign for PlaneMask {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    self.0 &= rhs.0;
  }
}

impl BitOr for PlaneMask {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    Self(self.0 | rhs.0)
  }
}

impl BitOrAssign for PlaneMask {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    self.0 |= rhs.0;
  }
}

impl BitXor for PlaneMask {
  type Output = Self;

  #[inline]
  fn bitxor(self, rhs: Self) -> Self::Output {
    Self(self.0 ^ rhs.0)
  }
}

impl BitXorAssign for PlaneMask {
  #[inline]
  fn bitxor_assign(&mut self, rhs: Self) {
    self.0 ^= rhs.0;
  }
}

impl Not for PlaneMask {
  type Output = Self;

  #[inline]
  fn not(self) -> Self::Output {
    Self(!self.0)
  }
}

/// Validated network endpoint descriptor for one NIC / IP / plane combination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeEndpoint {
  /// Socket address carrying IPv4 or IPv6 family and port.
  pub addr: SocketAddr,
  /// Private vs public reachability class.
  pub net_class: NetClass,
  /// Traffic planes carried on this endpoint.
  pub plane: PlaneMask,
  /// Physical NIC or ISP fault-domain group identifier.
  pub nic_group: u8,
  /// Relative scheduling bandwidth weight (strictly positive).
  pub weight: u16,
}

impl NodeEndpoint {
  /// Validates and constructs a [`NodeEndpoint`], rejecting empty/unknown planes and zero weight.
  pub const fn new(
    addr: SocketAddr,
    net_class: NetClass,
    plane: PlaneMask,
    nic_group: u8,
    weight: u16,
  ) -> TypeResult<Self> {
    if plane.is_empty() || (plane.raw() & !PlaneMask::ALL.raw()) != 0 {
      return Err(TypeErr::InvalidValue(
        "endpoint plane mask must be non-empty and valid",
      ));
    }
    if weight == 0 {
      return Err(TypeErr::InvalidValue("endpoint weight must be positive"));
    }
    Ok(Self {
      addr,
      net_class,
      plane,
      nic_group,
      weight,
    })
  }

  /// Validates field invariants when inspecting an externally constructed value.
  pub const fn validate(&self) -> TypeResult<()> {
    if self.plane.is_empty() || (self.plane.raw() & !PlaneMask::ALL.raw()) != 0 {
      return Err(TypeErr::InvalidValue(
        "endpoint plane mask must be non-empty and valid",
      ));
    }
    if self.weight == 0 {
      return Err(TypeErr::InvalidValue("endpoint weight must be positive"));
    }
    Ok(())
  }
}

/// Bounded, non-empty, canonically sorted and deduplicated set of [`NodeEndpoint`] entries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeEndpointSet {
  ep_li: Box<[NodeEndpoint]>,
}

impl NodeEndpointSet {
  /// Constructs a canonical [`NodeEndpointSet`].
  ///
  /// Rejects empty inputs, sets exceeding [`MAX_NODE_ENDPOINTS`], empty/invalid plane masks,
  /// zero weights, and conflicting metadata for the same [`SocketAddr`].
  pub fn new(ep_li: impl IntoIterator<Item = NodeEndpoint>) -> TypeResult<Self> {
    let mut list: Vec<NodeEndpoint> = ep_li.into_iter().collect();
    if list.is_empty() {
      return Err(TypeErr::InvalidValue("endpoint set cannot be empty"));
    }
    for ep in &list {
      ep.validate()?;
    }
    list.sort_unstable();
    list.dedup();
    if list.windows(2).any(|w| w[0].addr == w[1].addr) {
      return Err(TypeErr::InvalidValue(
        "conflicting endpoints for the same socket address",
      ));
    }
    if list.len() > MAX_NODE_ENDPOINTS {
      return Err(TypeErr::InvalidLen(list.len()));
    }
    Ok(Self {
      ep_li: list.into_boxed_slice(),
    })
  }

  /// Constructs a single-endpoint set after validation.
  #[inline]
  pub fn single(ep: NodeEndpoint) -> TypeResult<Self> {
    ep.validate()?;
    Ok(Self {
      ep_li: Box::new([ep]),
    })
  }

  /// Convenience builder for a single default-weight (`100`) endpoint on `nic_group = 0`.
  #[inline]
  pub fn from_addr(
    addr: SocketAddr,
    net_class: NetClass,
    plane: PlaneMask,
  ) -> TypeResult<Self> {
    let ep = NodeEndpoint::new(addr, net_class, plane, 0, 100)?;
    Ok(Self {
      ep_li: Box::new([ep]),
    })
  }

  /// Re-validates canonical invariants.
  pub fn validate(&self) -> TypeResult<()> {
    if self.ep_li.is_empty() {
      return Err(TypeErr::InvalidValue("endpoint set cannot be empty"));
    }
    if self.ep_li.len() > MAX_NODE_ENDPOINTS {
      return Err(TypeErr::InvalidLen(self.ep_li.len()));
    }
    for ep in self.ep_li.iter() {
      ep.validate()?;
    }
    if self
      .ep_li
      .windows(2)
      .any(|w| w[0] >= w[1] || w[0].addr == w[1].addr)
    {
      return Err(TypeErr::InvalidValue(
        "endpoint set is not canonically sorted and unique",
      ));
    }
    Ok(())
  }

  /// Returns the canonical slice of endpoints.
  #[inline]
  pub fn as_slice(&self) -> &[NodeEndpoint] {
    &self.ep_li
  }

  /// Number of endpoints in the set (`1..=MAX_NODE_ENDPOINTS`).
  #[inline]
  pub fn len(&self) -> usize {
    self.ep_li.len()
  }

  /// Always `false` for validated sets.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.ep_li.is_empty()
  }

  /// Iterates over endpoints in canonical order.
  #[inline]
  pub fn iter(&self) -> Iter<'_, NodeEndpoint> {
    self.ep_li.iter()
  }

  /// Iterates over endpoints supporting all planes in `plane`.
  #[inline]
  pub fn for_plane(&self, plane: PlaneMask) -> impl Iterator<Item = &NodeEndpoint> {
    self
      .ep_li
      .iter()
      .filter(move |ep| ep.plane.contains(plane))
  }

  /// Selects the preferred endpoint for `plane`, preferring `Private` over `Public`,
  /// higher `weight`, and canonical address order.
  pub fn primary_for_plane(&self, plane: PlaneMask) -> Option<&NodeEndpoint> {
    self
      .ep_li
      .iter()
      .filter(|ep| ep.plane.contains(plane))
      .min_by_key(|ep| (ep.net_class, Reverse(ep.weight), ep.addr))
  }

  /// Returns the first endpoint's [`SocketAddr`] in canonical order.
  #[inline]
  pub fn primary_addr(&self) -> Option<SocketAddr> {
    self.ep_li.first().map(|ep| ep.addr)
  }
}

impl AsRef<[NodeEndpoint]> for NodeEndpointSet {
  #[inline]
  fn as_ref(&self) -> &[NodeEndpoint] {
    &self.ep_li
  }
}

impl<'a> IntoIterator for &'a NodeEndpointSet {
  type Item = &'a NodeEndpoint;
  type IntoIter = Iter<'a, NodeEndpoint>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.ep_li.iter()
  }
}
