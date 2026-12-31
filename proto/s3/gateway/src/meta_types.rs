//! Post-commit storage statistics deltas and orphan blob descriptors for `meta`.

use anydb_spi_obj::ObjKey;
use anydb_spi_tenant::CapMask;

/// Target coordinates and required capability for bucket- or object-scoped authorization.
pub(crate) struct BucketAuthTarget<'a> {
  pub(crate) bucket: &'a str,
  pub(crate) key: Option<&'a str>,
  pub(crate) prefix: Option<&'a str>,
  pub(crate) actions: &'a [&'a str],
  pub(crate) cap: CapMask,
}

/// Primary and optional secondary object action authorization parameters.
pub(crate) struct ObjectActionsReq<'a> {
  pub(crate) bucket: &'a str,
  pub(crate) key: &'a str,
  pub(crate) action: &'a str,
  pub(crate) extra_action: Option<&'a str>,
  pub(crate) cap: CapMask,
}

/// Signed storage stat deltas accumulated in a KV transaction and applied only after commit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ObjStatDelta {
  pub(crate) pack_total_delta: i64,
  pub(crate) pack_live_delta: i64,
  pub(crate) dedup_logical_delta: i64,
  pub(crate) dedup_unique_delta: i64,
}

impl ObjStatDelta {
  pub(crate) const fn is_zero(self) -> bool {
    self.pack_total_delta == 0
      && self.pack_live_delta == 0
      && self.dedup_logical_delta == 0
      && self.dedup_unique_delta == 0
  }

  pub(crate) fn merge(&mut self, rhs: Self) {
    self.pack_total_delta = self.pack_total_delta.saturating_add(rhs.pack_total_delta);
    self.pack_live_delta = self.pack_live_delta.saturating_add(rhs.pack_live_delta);
    self.dedup_logical_delta = self
      .dedup_logical_delta
      .saturating_add(rhs.dedup_logical_delta);
    self.dedup_unique_delta = self
      .dedup_unique_delta
      .saturating_add(rhs.dedup_unique_delta);
  }
}

/// Unreferenced object-store target eligible for post-commit physical deletion.
#[derive(Debug, Clone)]
pub(crate) enum OrphanBlob {
  /// Standalone EC or large object key (`tenant/...`).
  Object(ObjKey),
  /// Sealed pack volume whose `PackCatalogRecord` reached `live_byte == 0`.
  EmptyPack(ObjKey),
}

impl OrphanBlob {
  pub(crate) const fn obj_key(&self) -> &ObjKey {
    match self {
      Self::Object(key) | Self::EmptyPack(key) => key,
    }
  }
}
