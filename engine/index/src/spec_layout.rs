//! Immutable validated physical identity and key layout of one index.

use core::result::Result as CoreResult;

use anydb_base::{IndexId, KeyRange, OrgId, OwnedDatum, ScopeId, SqlDecimal};

use crate::{
  error::{Error, Result},
  key::{IndexKeyBuf, index_prefix_into},
};

/// Compact error preserved when a non-fallible builder receives an invalid
/// physical identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LayoutError {
  /// Physical table id is below the user table namespace.
  PhysTableId,
  /// Mode A scope id is zero.
  ZeroScopeId,
  /// Index id overflows the signed 64-bit storage width.
  IdOverflow,
}

impl LayoutError {
  /// Converts this compact error into the crate error type.
  #[inline]
  pub(crate) const fn into_error(self) -> Error {
    match self {
      Self::PhysTableId => Error::InvalidSpec("physical table id must be >= 1024"),
      Self::ZeroScopeId => Error::InvalidSpec("Mode A scope id must be non-zero"),
      Self::IdOverflow => Error::IdOverflow,
    }
  }

  /// Classifies a layout validation failure produced by `index_prefix_into`.
  #[inline]
  fn from_err(err: Error, scope_id: Option<ScopeId>) -> Self {
    match err {
      Error::IdOverflow => Self::IdOverflow,
      _ if scope_id == Some(ScopeId(0)) => Self::ZeroScopeId,
      _ => Self::PhysTableId,
    }
  }
}

/// Immutable validated physical identity, encoded prefix and half-open range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexLayout {
  org_id: OrgId,
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  index_id: IndexId,
  prefix: Vec<u8>,
  range: KeyRange,
}

impl IndexLayout {
  /// Validates the physical identity and derives both prefix and range from the
  /// same encoded bytes.
  pub(crate) fn build(
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
  ) -> CoreResult<Self, LayoutError> {
    let mut buf = IndexKeyBuf::new();
    index_prefix_into(phys_table_id, index_id, scope_id, &mut buf)
      .map_err(|err| LayoutError::from_err(err, scope_id))?;
    let prefix = buf.into_vec();
    let range = KeyRange::prefix_range(&prefix);
    Ok(Self {
      org_id,
      phys_table_id,
      scope_id,
      index_id,
      prefix,
      range,
    })
  }

  #[inline]
  pub(crate) fn prefix(&self) -> &[u8] {
    &self.prefix
  }

  #[inline]
  pub(crate) const fn range(&self) -> &KeyRange {
    &self.range
  }
}

/// Validated layout or preserved construction failure for one [`super::IndexSpec`].
///
/// The identity fields live strictly inside this type and are never exposed
/// mutably, so the encoded prefix and range can never drift away from the
/// physical table, scope or index id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IndexLayoutState {
  /// Identity passed layout validation; `prefix` and `range` match it exactly.
  Valid(IndexLayout),
  /// Non-fallible construction received an invalid identity; every key, range
  /// and validation call fails explicitly with `err`.
  Invalid {
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
    err: LayoutError,
  },
}

impl IndexLayoutState {
  /// Builds a layout state, recording any validation failure without panicking.
  pub(crate) fn new(
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
  ) -> Self {
    match IndexLayout::build(org_id, phys_table_id, scope_id, index_id) {
      Ok(layout) => Self::Valid(layout),
      Err(err) => Self::Invalid {
        org_id,
        phys_table_id,
        scope_id,
        index_id,
        err,
      },
    }
  }

  /// Builds a validated layout state or fails immediately.
  pub(crate) fn try_new(
    org_id: OrgId,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    index_id: IndexId,
  ) -> Result<Self> {
    IndexLayout::build(org_id, phys_table_id, scope_id, index_id)
      .map(Self::Valid)
      .map_err(LayoutError::into_error)
  }

  /// Returns the validated immutable layout or its preserved error.
  #[inline]
  pub(crate) fn validated(&self) -> Result<&IndexLayout> {
    match self {
      Self::Valid(layout) => Ok(layout),
      Self::Invalid { err, .. } => Err(err.into_error()),
    }
  }

  #[inline]
  pub(crate) const fn org_id(&self) -> OrgId {
    match self {
      Self::Valid(layout) => layout.org_id,
      Self::Invalid { org_id, .. } => *org_id,
    }
  }

  #[inline]
  pub(crate) const fn phys_table_id(&self) -> i64 {
    match self {
      Self::Valid(layout) => layout.phys_table_id,
      Self::Invalid { phys_table_id, .. } => *phys_table_id,
    }
  }

  #[inline]
  pub(crate) const fn scope_id(&self) -> Option<ScopeId> {
    match self {
      Self::Valid(layout) => layout.scope_id,
      Self::Invalid { scope_id, .. } => *scope_id,
    }
  }

  #[inline]
  pub(crate) const fn index_id(&self) -> IndexId {
    match self {
      Self::Valid(layout) => layout.index_id,
      Self::Invalid { index_id, .. } => *index_id,
    }
  }
}

/// Whether two optional datums carry identical persisted representation.
#[inline]
pub(crate) fn opt_datum_same_repr(lhs: Option<&OwnedDatum>, rhs: Option<&OwnedDatum>) -> bool {
  match (lhs, rhs) {
    (Some(lhs), Some(rhs)) => datum_same_repr(lhs, rhs),
    (None, None) => true,
    _ => false,
  }
}

/// Whether two datums share identical representation bytes.
#[inline]
fn datum_same_repr(lhs: &OwnedDatum, rhs: &OwnedDatum) -> bool {
  match (lhs, rhs) {
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => a.to_bits() == b.to_bits(),
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => a.to_bits() == b.to_bits(),
    (OwnedDatum::Vector(a), OwnedDatum::Vector(b)) => {
      a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
    }
    (OwnedDatum::Jsonb(a), OwnedDatum::Jsonb(b)) => a.as_bytes() == b.as_bytes(),
    (OwnedDatum::Array(a), OwnedDatum::Array(b)) => a.as_bytes() == b.as_bytes(),
    (OwnedDatum::Numeric(a), OwnedDatum::Numeric(b)) => decimal_same_repr(a, b),
    _ => lhs == rhs,
  }
}

/// Whether two decimals share identical scale and digits.
#[inline]
fn decimal_same_repr(lhs: &SqlDecimal, rhs: &SqlDecimal) -> bool {
  match (lhs, rhs) {
    (SqlDecimal::NaN, SqlDecimal::NaN)
    | (SqlDecimal::Infinity, SqlDecimal::Infinity)
    | (SqlDecimal::NegInfinity, SqlDecimal::NegInfinity) => true,
    (SqlDecimal::Small(a), SqlDecimal::Small(b)) => a.coef() == b.coef() && a.scale() == b.scale(),
    (SqlDecimal::Big(_), SqlDecimal::Big(_))
    | (SqlDecimal::Small(_), SqlDecimal::Big(_))
    | (SqlDecimal::Big(_), SqlDecimal::Small(_)) => lhs.scale() == rhs.scale() && lhs == rhs,
    _ => false,
  }
}
