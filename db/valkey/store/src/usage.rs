//! Billing key projection for the Valkey engine plane.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId};
use anydb_usage::{UsageKey, UsageRollupCfg};

/// Projects a Valkey request onto its per-tenant billing key.
#[inline]
#[must_use]
pub fn usage_key(
  node_id: u64,
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
) -> UsageKey {
  UsageKey::new(EngineKind::Valkey, node_id, tenant_id, db_id, role_id)
}

/// Default rollup configuration for the worker cores of one Valkey instance.
#[inline]
#[must_use]
pub fn usage_cfg() -> UsageRollupCfg {
  UsageRollupCfg::default()
}
