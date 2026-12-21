//! Persisted usage scan row models.

use super::*;

/// Row returned when scanning published usage manifests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageManifestRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Manifest payload.
  pub manifest: UsageManifest,
}

/// Row returned when scanning published user usage details.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageDetailRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// User identifier.
  pub user_id: u64,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Detail payload.
  pub detail: UsageDetail,
}
