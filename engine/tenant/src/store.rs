//! Row-level persistence boundary for a tenant snapshot.
//!
//! The infra core writes the returned `(key, value)` pairs through the shared
//! `<prefix>_sys` keyspace handle and reloads them with
//! [`TenantSnapshot::decode_row_li`]. The encoder emits the tenant and role
//! uniqueness index rows in the same transaction as their primary rows, so two
//! stateless compute nodes cannot both commit the same routing name: TiKV
//! rejects the second write with a transaction conflict.

use anydb_base::{EngineKind, RoleId, TenantId, Tso};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{
    TenantRowKind, acl_key, engine_alloc_key, parse_acl_key, parse_alloc_key, parse_binding_key,
    parse_role_key, parse_role_name_key, parse_tenant_key, parse_tenant_name_key,
    platform_binding_key, row_kind, tenant_key, tenant_name_key, tenant_role_key,
    tenant_role_name_key,
  },
  model::{
    AclRecord, EngineAllocation, PlatformRoleBinding, TenantMeta, TenantRole, TenantSnapshot,
  },
};

/// One persisted `<prefix>_sys` row as `(key, value)`.
pub type TenantRow = (Vec<u8>, Vec<u8>);

/// Encoded tenant id of a name index row.
fn id_value(raw: u64) -> Vec<u8> {
  raw.to_be_bytes().to_vec()
}

/// Decodes the eight-byte id of a name index row.
fn decode_id(value: &[u8]) -> Result<u64> {
  let raw: [u8; 8] = value.try_into().map_err(|_| Error::CorruptKey)?;
  Ok(u64::from_be_bytes(raw))
}

impl TenantSnapshot {
  /// Encodes every persisted row of this snapshot.
  ///
  /// Every child row must belong to [`TenantMeta::tenant_id`] and every key
  /// must be unique; a duplicated allocation, role, ACL or binding is rejected
  /// instead of silently overwriting another row.
  pub fn encode_row_li(&self) -> Result<Vec<TenantRow>> {
    let tenant_id = self.meta.tenant_id;
    let cap = 2
      + self.allocation_li.len()
      + self.role_li.len() * 2
      + self.acl_li.len()
      + self.binding_li.len();
    let mut row_li = Vec::with_capacity(cap);
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(cap);
    row_li.push((
      tenant_key(tenant_id),
      encode_meta_row(&self.meta, self.commit_ts)?,
    ));
    row_li.push((
      tenant_name_key(self.meta.name.as_str()),
      id_value(tenant_id.get()),
    ));
    for allocation in &self.allocation_li {
      require_same_tenant(tenant_id, allocation.tenant_id)?;
      push_unique(
        &mut row_li,
        &mut seen,
        engine_alloc_key(allocation.tenant_id, allocation.engine),
        allocation.encode()?,
      )?;
    }
    for role in &self.role_li {
      require_same_tenant(tenant_id, role.tenant_id)?;
      push_unique(
        &mut row_li,
        &mut seen,
        tenant_role_key(role.tenant_id, role.engine, role.role_id),
        role.encode()?,
      )?;
      push_unique(
        &mut row_li,
        &mut seen,
        tenant_role_name_key(role.tenant_id, role.engine, role.name.as_str()),
        id_value(role.role_id.get()),
      )?;
    }
    for record in &self.acl_li {
      require_same_tenant(tenant_id, record.tenant_id)?;
      push_unique(
        &mut row_li,
        &mut seen,
        acl_key(
          record.tenant_id,
          record.engine,
          record.role_id,
          record.pattern.as_str(),
        ),
        record.encode()?,
      )?;
    }
    for binding in &self.binding_li {
      require_same_tenant(tenant_id, binding.tenant_id)?;
      push_unique(
        &mut row_li,
        &mut seen,
        platform_binding_key(binding.tenant_id, binding.engine, binding.role_id),
        binding.encode()?,
      )?;
    }
    Ok(row_li)
  }

  /// Decodes a snapshot from its persisted `(key, value)` rows.
  ///
  /// Every key is parsed exactly once and checked against its value in the same
  /// pass. A foreign tenant, a mismatched key/value pair, a duplicate primary
  /// row or a duplicate child key returns [`Error::CorruptKey`].
  pub fn decode_row_li(row_li: &[TenantRow]) -> Result<Self> {
    let mut snapshot = Self::default();
    let mut tenant_id: Option<TenantId> = None;
    let mut tenant_row_seen = false;
    let mut tenant_name: Option<(String, TenantId)> = None;
    let mut role_name_li: Vec<(TenantId, EngineKind, RoleId, String)> = Vec::new();
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(row_li.len());
    for (key, value) in row_li {
      if !seen.insert(key.clone()) {
        return Err(Error::CorruptKey);
      }
      match row_kind(key).ok_or(Error::CorruptKey)? {
        TenantRowKind::Tenant => {
          let key_tenant = parse_tenant_key(key).ok_or(Error::CorruptKey)?;
          let (meta, commit_ts) = decode_meta_row(value)?;
          if meta.tenant_id != key_tenant || tenant_row_seen {
            return Err(Error::CorruptKey);
          }
          tenant_row_seen = true;
          record_tenant(&mut tenant_id, meta.tenant_id)?;
          snapshot.meta = meta;
          snapshot.commit_ts = commit_ts;
        }
        TenantRowKind::TenantName => {
          let name = parse_tenant_name_key(key).ok_or(Error::CorruptKey)?;
          let owner = TenantId::new(decode_id(value)?);
          if tenant_name.is_some() {
            return Err(Error::CorruptKey);
          }
          tenant_name = Some((name.to_owned(), owner));
        }
        TenantRowKind::Allocation => {
          let (key_tenant, engine) = parse_alloc_key(key).ok_or(Error::CorruptKey)?;
          let row = EngineAllocation::decode(value)?;
          if row.tenant_id != key_tenant || row.engine != engine {
            return Err(Error::CorruptKey);
          }
          record_tenant(&mut tenant_id, row.tenant_id)?;
          snapshot.allocation_li.push(row);
        }
        TenantRowKind::Role => {
          let (key_tenant, engine, role_id) = parse_role_key(key).ok_or(Error::CorruptKey)?;
          let row = TenantRole::decode(value)?;
          if row.tenant_id != key_tenant || row.engine != engine || row.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          record_tenant(&mut tenant_id, row.tenant_id)?;
          snapshot.role_li.push(row);
        }
        TenantRowKind::RoleName => {
          let (key_tenant, engine, name) = parse_role_name_key(key).ok_or(Error::CorruptKey)?;
          let name = name.to_owned();
          let role_id = RoleId::new(decode_id(value)?);
          record_tenant(&mut tenant_id, key_tenant)?;
          role_name_li.push((key_tenant, engine, role_id, name));
        }
        TenantRowKind::Acl => {
          let (key_tenant, engine, role_id, pattern) =
            parse_acl_key(key).ok_or(Error::CorruptKey)?;
          let row = AclRecord::decode(value)?;
          if row.tenant_id != key_tenant
            || row.engine != engine
            || row.role_id != role_id
            || row.pattern.as_str() != pattern
          {
            return Err(Error::CorruptKey);
          }
          record_tenant(&mut tenant_id, row.tenant_id)?;
          snapshot.acl_li.push(row);
        }
        TenantRowKind::Binding => {
          let (key_tenant, engine, role_id) = parse_binding_key(key).ok_or(Error::CorruptKey)?;
          let row = PlatformRoleBinding::decode(value)?;
          if row.tenant_id != key_tenant || row.engine != engine || row.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          record_tenant(&mut tenant_id, row.tenant_id)?;
          snapshot.binding_li.push(row);
        }
      }
    }
    let tenant_id = tenant_id.ok_or(Error::CorruptKey)?;
    if !tenant_row_seen || snapshot.meta.tenant_id != tenant_id {
      return Err(Error::CorruptKey);
    }
    match tenant_name {
      Some((name, owner)) if owner == tenant_id && name == snapshot.meta.name.as_str() => {}
      _ => return Err(Error::CorruptKey),
    }
    for (name_tenant, engine, role_id, name) in role_name_li {
      if name_tenant != tenant_id
        || !snapshot.role_li.iter().any(|role| {
          role.engine == engine && role.role_id == role_id && role.name.as_str() == name
        })
      {
        return Err(Error::CorruptKey);
      }
    }
    Ok(snapshot)
  }
}

/// Rejects a child row of another tenant.
fn require_same_tenant(expected: TenantId, actual: TenantId) -> Result<()> {
  if expected == actual {
    Ok(())
  } else {
    Err(Error::CorruptKey)
  }
}

/// Appends one row, rejecting a duplicate key.
fn push_unique(
  row_li: &mut Vec<TenantRow>,
  seen: &mut HashSet<Vec<u8>>,
  key: Vec<u8>,
  value: Vec<u8>,
) -> Result<()> {
  if !seen.insert(key.clone()) {
    return Err(Error::CorruptKey);
  }
  row_li.push((key, value));
  Ok(())
}

/// Appends the `<prefix>_sys` commit timestamp to one tenant metadata row.
fn encode_meta_row(meta: &TenantMeta, commit_ts: Tso) -> Result<Vec<u8>> {
  let mut value = meta.encode()?;
  value.extend_from_slice(&commit_ts.get().to_be_bytes());
  Ok(value)
}

/// Splits one tenant metadata row into its policy and commit timestamp.
fn decode_meta_row(value: &[u8]) -> Result<(TenantMeta, Tso)> {
  let split = value.len().checked_sub(8).ok_or(Error::CorruptKey)?;
  let (meta_raw, ts_raw) = value.split_at(split);
  let ts_raw: [u8; 8] = ts_raw.try_into().map_err(|_| Error::CorruptKey)?;
  Ok((
    TenantMeta::decode(meta_raw)?,
    Tso::new(u64::from_be_bytes(ts_raw)),
  ))
}

/// Records the first tenant id and rejects a later different one.
fn record_tenant(slot: &mut Option<TenantId>, tenant_id: TenantId) -> Result<()> {
  match slot {
    Some(existing) if *existing != tenant_id => Err(Error::CorruptKey),
    Some(_) => Ok(()),
    None => {
      *slot = Some(tenant_id);
      Ok(())
    }
  }
}
