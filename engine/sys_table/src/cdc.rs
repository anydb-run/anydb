//! Tenant-converged change-data-capture invalidation projection.

use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::SysTableId;
use ihash::{HashMap, HashMapExt};

use crate::{Error, Result, decode_tenant_key};

/// Tenant-scoped invalidation kind after CDC convergence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcInvalidation {
  /// Tenant policy gate changed; every descendant gate slot must be refreshed.
  GateChanged(TenantId),
  /// Tenant business/control data changed; cached directory entries refresh.
  DataChanged(TenantId),
}

/// Projects one committed CDC event into a tenant invalidation.
pub fn project_cdc_event(event: &CdcEvent, gate_table: SysTableId) -> Option<CdcInvalidation> {
  if event.op == CdcOp::Delete && event.key.is_empty() {
    return None;
  }
  let decoded = decode_tenant_key(&event.key)?;
  if !decoded.is_index && decoded.table.get() == gate_table.get() {
    Some(CdcInvalidation::GateChanged(decoded.tenant_id))
  } else {
    Some(CdcInvalidation::DataChanged(decoded.tenant_id))
  }
}

/// Coalesces a CDC event page to at most one invalidation per tenant.
///
/// `GateChanged` wins over `DataChanged` for the same tenant so a policy gate
/// update can never be overwritten by an older data invalidation.
pub fn project_cdc_batch(
  event_li: &[CdcEvent],
  gate_table: SysTableId,
) -> Result<Vec<CdcInvalidation>> {
  let mut order = Vec::new();
  let mut gate_flag: HashMap<u64, bool> = HashMap::new();
  for event in event_li {
    let Some(invalidation) = project_cdc_event(event, gate_table) else {
      continue;
    };
    let (tenant_id, is_gate) = match invalidation {
      CdcInvalidation::GateChanged(id) => (id, true),
      CdcInvalidation::DataChanged(id) => (id, false),
    };
    match gate_flag.get_mut(&tenant_id.get()) {
      Some(flag) => *flag |= is_gate,
      None => {
        if tenant_id.get() == 0 {
          return Err(Error::InvalidKey("zero tenant in CDC key"));
        }
        order.push(tenant_id);
        gate_flag.insert(tenant_id.get(), is_gate);
      }
    }
  }
  let out = order
    .into_iter()
    .map(|tenant_id| {
      if gate_flag.get(&tenant_id.get()).copied().unwrap_or(false) {
        CdcInvalidation::GateChanged(tenant_id)
      } else {
        CdcInvalidation::DataChanged(tenant_id)
      }
    })
    .collect();
  Ok(out)
}

/// Returns a zero-cost view of the changed tenant, when the key is a system key.
pub fn cdc_tenant_of(key: &[u8]) -> Option<(TenantId, SysTableId, bool)> {
  let decoded = decode_tenant_key(key)?;
  Some((decoded.tenant_id, decoded.table, decoded.is_index))
}
