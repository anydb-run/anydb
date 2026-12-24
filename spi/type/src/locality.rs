//! Fault-domain locality and regulatory jurisdiction types for multi-region placement and transport policy.

use core::fmt;

use crate::error::{TypeErr, TypeResult};

macro_rules! define_u16_id {
  ($name:ident, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
    #[repr(transparent)]
    pub struct $name(pub u16);

    impl $name {
      /// Wraps a raw domain identifier.
      #[inline]
      pub const fn new(raw: u16) -> Self {
        Self(raw)
      }

      /// Returns the raw domain identifier.
      #[inline]
      pub const fn get(self) -> u16 {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
      }
    }
  };
}

define_u16_id!(RegionId, "Geographic region fault-domain identifier.");
define_u16_id!(DcId, "Availability zone or datacenter identifier within a region.");
define_u16_id!(RackId, "Physical rack fault-domain identifier within a datacenter.");

/// Regulatory data-residency jurisdiction boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Jurisdiction {
  /// No jurisdictional residency restriction.
  #[default]
  Global,
  /// European Union residency boundary.
  Eu,
  /// United States residency boundary.
  Us,
  /// Asia-Pacific residency boundary.
  Apac,
  /// Custom operator-defined jurisdiction tag.
  Custom(u8),
}

impl Jurisdiction {
  /// Encodes into a lossless `(tag, custom)` wire pair.
  #[inline]
  pub const fn to_raw_parts(self) -> (u8, u8) {
    match self {
      Self::Global => (0, 0),
      Self::Eu => (1, 0),
      Self::Us => (2, 0),
      Self::Apac => (3, 0),
      Self::Custom(code) => (4, code),
    }
  }

  /// Decodes from a `(tag, custom)` wire pair.
  #[inline]
  pub const fn from_raw_parts(tag: u8, custom: u8) -> TypeResult<Self> {
    match tag {
      0 => Ok(Self::Global),
      1 => Ok(Self::Eu),
      2 => Ok(Self::Us),
      3 => Ok(Self::Apac),
      4 => Ok(Self::Custom(custom)),
      _ => Err(TypeErr::InvalidTag(tag)),
    }
  }
}

/// Topological network scope between two cluster nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LinkScope {
  /// Same host machine.
  SameHost,
  /// Same rack within a datacenter.
  SameRack,
  /// Different racks within the same datacenter.
  SameDc,
  /// Different datacenters within the same geographic region.
  SameRegion,
  /// Different geographic regions.
  CrossRegion,
}

/// Fault-domain and compliance coordinates of one cluster member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Locality {
  /// Geographic region identifier.
  pub region: RegionId,
  /// Datacenter / availability-zone identifier.
  pub dc: DcId,
  /// Rack identifier.
  pub rack: RackId,
  /// Regulatory jurisdiction boundary.
  pub jurisdiction: Jurisdiction,
}

impl Locality {
  /// Constructs a [`Locality`] from its domain coordinates.
  #[inline]
  #[must_use]
  pub const fn new(
    region: RegionId,
    dc: DcId,
    rack: RackId,
    jurisdiction: Jurisdiction,
  ) -> Self {
    Self {
      region,
      dc,
      rack,
      jurisdiction,
    }
  }

  /// Computes the coarsest shared topological scope between `self` and `other`.
  #[inline]
  pub const fn scope_to(&self, other: &Self) -> LinkScope {
    if self.region.0 != other.region.0 {
      LinkScope::CrossRegion
    } else if self.dc.0 != other.dc.0 {
      LinkScope::SameRegion
    } else if self.rack.0 != other.rack.0 {
      LinkScope::SameDc
    } else {
      LinkScope::SameRack
    }
  }

  /// Encodes into lossless primitive wire fields.
  #[inline]
  pub const fn to_raw_parts(self) -> (u16, u16, u16, u8, u8) {
    let (j_tag, j_custom) = self.jurisdiction.to_raw_parts();
    (self.region.0, self.dc.0, self.rack.0, j_tag, j_custom)
  }

  /// Decodes from primitive wire fields.
  #[inline]
  pub const fn from_raw_parts(
    region: u16,
    dc: u16,
    rack: u16,
    j_tag: u8,
    j_custom: u8,
  ) -> TypeResult<Self> {
    let jurisdiction = match j_tag {
      0 => Jurisdiction::Global,
      1 => Jurisdiction::Eu,
      2 => Jurisdiction::Us,
      3 => Jurisdiction::Apac,
      4 => Jurisdiction::Custom(j_custom),
      _ => return Err(TypeErr::InvalidTag(j_tag)),
    };
    Ok(Self {
      region: RegionId(region),
      dc: DcId(dc),
      rack: RackId(rack),
      jurisdiction,
    })
  }
}
