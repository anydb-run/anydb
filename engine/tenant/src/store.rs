//! Row-level persistence boundary for a tenant snapshot.
//!
//! The infra core writes the returned `(key, value)` pairs through the shared
//! `<prefix>_sys` keyspace handle and reloads them with [`TenantSnapshot::decode_row_li`].
//! Keeping the layout here lets the CDC and reload paths share one encoder.

use anydb_base::TenantId;

use crate::{
  error::{Error, Result},
  key::{
    TenantRowKind, acl_key, engine_alloc_key, platform_binding_key, row_kind, tenant_id_of,
    tenant_key, tenant_role_key,
  },
  model::{
    AclRecord, EngineAllocation, PlatformRoleBinding, TenantMeta, TenantRole, TenantSnapshot,
  },
};

/// One persisted `<prefix>_sys` row as `(key, value)`.
pub type TenantRow = (Vec<u8>, Vec<u8>);

impl TenantSnapshot {
  /// Encodes every persisted row of this snapshot.
  pub fn encode_row_li(&self) -> Result<Vec<TenantRow>> {
    let cap =
      1 + self.allocation_li.len() + self.role_li.len() + self.acl_li.len() + self.binding_li.len();
    let mut row_li = Vec::with_capacity(cap);
    row_li.push((tenant_key(self.meta.tenant_id), self.meta.encode()?));
    for allocation in &self.allocation_li {
      row_li.push((
        engine_alloc_key(allocation.tenant_id, allocation.engine),
        allocation.encode()?,
      ));
    }
    for role in &self.role_li {
      row_li.push((
        tenant_role_key(role.tenant_id, role.engine, role.role_id.get()),
        role.encode()?,
      ));
    }
    for record in &self.acl_li {
      row_li.push((
        acl_key(
          record.tenant_id,
          record.engine,
          record.role_id.get(),
          record.pattern.as_str(),
        ),
        record.encode()?,
      ));
    }
    for binding in &self.binding_li {
      row_li.push((
        platform_binding_key(binding.tenant_id, binding.role_id.get()),
        binding.encode()?,
      ));
    }
    Ok(row_li)
  }

  /// Decodes a snapshot from its persisted `(key, value)` rows.
  ///
  /// Every row key must name the same tenant as its value, and exactly one
  /// tenant row must be present.
  pub fn decode_row_li(row_li: &[TenantRow]) -> Result<Self> {
    let mut snapshot = Self::default();
    let mut tenant_id: Option<TenantId> = None;
    for (key, value) in row_li {
      let key_tenant = tenant_id_of(key).ok_or(Error::CorruptKey)?;
      match row_kind(key).ok_or(Error::CorruptKey)? {
        TenantRowKind::Tenant => {
          let meta = TenantMeta::decode(value)?;
          if meta.tenant_id != key_tenant {
            return Err(Error::CorruptKey);
          }
          if let Some(existing) = tenant_id
            && existing != meta.tenant_id
          {
            return Err(Error::CorruptKey);
          }
          tenant_id = Some(meta.tenant_id);
          snapshot.meta = meta;
        }
        TenantRowKind::Allocation => {
          let row = EngineAllocation::decode(value)?;
          if row.tenant_id != key_tenant {
            return Err(Error::CorruptKey);
          }
          snapshot.allocation_li.push(row);
        }
        TenantRowKind::Role => {
          let row = TenantRole::decode(value)?;
          if row.tenant_id != key_tenant {
            return Err(Error::CorruptKey);
          }
          snapshot.role_li.push(row);
        }
        TenantRowKind::Acl => {
          let row = AclRecord::decode(value)?;
          if row.tenant_id != key_tenant {
            return Err(Error::CorruptKey);
          }
          snapshot.acl_li.push(row);
        }
        TenantRowKind::Binding => {
          let row = PlatformRoleBinding::decode(value)?;
          if row.tenant_id != key_tenant {
            return Err(Error::CorruptKey);
          }
          snapshot.binding_li.push(row);
        }
      }
    }
    let tenant_id = tenant_id.ok_or(Error::CorruptKey)?;
    // Rows of one snapshot must all belong to the tenant row's identity.
    let foreign = snapshot
      .allocation_li
      .iter()
      .any(|row| row.tenant_id != tenant_id)
      || snapshot
        .role_li
        .iter()
        .any(|row| row.tenant_id != tenant_id)
      || snapshot.acl_li.iter().any(|row| row.tenant_id != tenant_id)
      || snapshot
        .binding_li
        .iter()
        .any(|row| row.tenant_id != tenant_id);
    if foreign {
      return Err(Error::CorruptKey);
    }
    Ok(snapshot)
  }
}
