//! Row-level persistence boundary for a tenant snapshot.
//!
//! The infra core writes the returned `(key, value)` pairs through the shared
//! `<prefix>_sys` keyspace handle and reloads them with
//! [`TenantSnapshot::decode_row_li`]. The encoder emits the tenant and role
//! uniqueness index rows in the same transaction as their primary rows, so two
//! stateless compute nodes cannot both commit the same routing name: TiKV
//! rejects the second write with a transaction conflict.

use anydb_base::{EngineKind, RoleId, TenantId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{
    TenantRowKind, acl_key, decode_u64_be, engine_alloc_key, parse_acl_key, parse_alloc_key,
    parse_binding_key, parse_role_key, parse_role_member_key, parse_role_name_key,
    parse_tenant_key, parse_tenant_name_key, platform_binding_key, row_kind, tenant_key,
    tenant_name_key, tenant_role_key, tenant_role_name_key,
  },
  model::{
    AclRecord, EngineAllocation, PlatformRoleBinding, TenantMetaRow, TenantRole, TenantSnapshot,
  },
};

/// One persisted `<prefix>_sys` row as `(key, value)`.
pub type TenantRow = (Vec<u8>, Vec<u8>);

/// Borrowed identity of one role-name index row.
type RoleNameRow<'a> = (TenantId, EngineKind, RoleId, &'a str);

/// Encoded tenant id of a name index row.
fn id_value(raw: u64) -> Vec<u8> {
  raw.to_be_bytes().to_vec()
}

impl TenantSnapshot {
  /// Encodes every persisted row of this snapshot.
  ///
  /// Every child row must belong to [`crate::TenantMeta::tenant_id`] and every
  /// key must be unique; a duplicated allocation, role, ACL or binding is
  /// rejected instead of silently overwriting another row.
  pub fn encode_row_li(&self) -> Result<Vec<TenantRow>> {
    let tenant_id = self.meta.tenant_id;
    let cap = 2
      + self.allocation_li.len()
      + self.role_li.len() * 2
      + self.acl_li.len()
      + self.binding_li.len();
    let mut row_li = Vec::with_capacity(cap);
    let meta_row = TenantMetaRow {
      meta: self.meta.clone(),
      commit_ts: self.commit_ts,
    };
    row_li.push((tenant_key(tenant_id), meta_row.encode()?));
    row_li.push((
      tenant_name_key(self.meta.name.as_str()),
      id_value(tenant_id.get()),
    ));
    for allocation in &self.allocation_li {
      require_same_tenant(tenant_id, allocation.tenant_id)?;
      row_li.push((
        engine_alloc_key(allocation.tenant_id, allocation.engine),
        allocation.encode()?,
      ));
    }
    for role in &self.role_li {
      require_same_tenant(tenant_id, role.tenant_id)?;
      row_li.push((
        tenant_role_key(role.tenant_id, role.engine, role.role_id),
        role.encode()?,
      ));
      row_li.push((
        tenant_role_name_key(role.tenant_id, role.engine, role.name.as_str()),
        id_value(role.role_id.get()),
      ));
    }
    for record in &self.acl_li {
      require_same_tenant(tenant_id, record.tenant_id)?;
      row_li.push((
        acl_key(
          record.tenant_id,
          record.engine,
          record.role_id,
          record.pattern.as_str(),
        ),
        record.encode()?,
      ));
    }
    for binding in &self.binding_li {
      require_same_tenant(tenant_id, binding.tenant_id)?;
      row_li.push((
        platform_binding_key(binding.tenant_id, binding.engine, binding.role_id),
        binding.encode()?,
      ));
    }
    // One borrowed pass rejects a duplicate key after every row was written,
    // so building the list performs no per-key `Vec<u8>` clone.
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(row_li.len());
    if row_li.iter().any(|(key, _)| !seen.insert(key.as_slice())) {
      return Err(Error::CorruptKey);
    }
    Ok(row_li)
  }

  /// Decodes a snapshot from its persisted `(key, value)` rows.
  ///
  /// Key de-duplication borrows the caller's slices, and role-name rows are
  /// collected as borrowed strings, so the pass allocates nothing per row. The
  /// role index and the `Vec<bool>` pairing validate both directions in O(N):
  /// every name index row must hit exactly one primary role, and every primary
  /// role must own exactly one name index row.
  pub fn decode_row_li(row_li: &[TenantRow]) -> Result<Self> {
    let mut snapshot = Self::default();
    let mut tenant_id: Option<TenantId> = None;
    let mut tenant_row_seen = false;
    let mut tenant_name: Option<(&str, TenantId)> = None;
    let mut role_name_li: Vec<RoleNameRow<'_>> = Vec::new();
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(row_li.len());
    for (key, value) in row_li {
      if !seen.insert(key.as_slice()) {
        return Err(Error::CorruptKey);
      }
      match row_kind(key).ok_or(Error::CorruptKey)? {
        TenantRowKind::Tenant => {
          let key_tenant = parse_tenant_key(key).ok_or(Error::CorruptKey)?;
          let row = TenantMetaRow::decode(value)?;
          if row.meta.tenant_id != key_tenant || tenant_row_seen {
            return Err(Error::CorruptKey);
          }
          tenant_row_seen = true;
          record_tenant(&mut tenant_id, row.meta.tenant_id)?;
          snapshot.meta = row.meta;
          snapshot.commit_ts = row.commit_ts;
        }
        TenantRowKind::TenantName => {
          let name = parse_tenant_name_key(key).ok_or(Error::CorruptKey)?;
          let owner = TenantId::new(decode_u64_be(value)?);
          if tenant_name.is_some() {
            return Err(Error::CorruptKey);
          }
          tenant_name = Some((name, owner));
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
          let role_id = RoleId::new(decode_u64_be(value)?);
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
        // Membership edges belong to the role directory but are not part of the
        // login snapshot. They are still validated so a malformed row never
        // hides behind the snapshot decoder.
        TenantRowKind::RoleMember => {
          let (key_tenant, .., rev) = parse_role_member_key(key).ok_or(Error::CorruptKey)?;
          record_tenant(&mut tenant_id, key_tenant)?;
          if (!rev && value.len() != 3) || (rev && !value.is_empty()) {
            return Err(Error::CorruptValue);
          }
        }
        // Generic ACL documents are loaded on demand and never part of the
        // login snapshot, so a document row here is a corrupt snapshot.
        TenantRowKind::AclDoc => return Err(Error::CorruptKey),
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
    check_role_name_li(&snapshot, tenant_id, &role_name_li)?;
    Ok(snapshot)
  }
}

/// Validates the role-name index rows against the primary roles in O(N).
fn check_role_name_li(
  snapshot: &TenantSnapshot,
  tenant_id: TenantId,
  role_name_li: &[RoleNameRow<'_>],
) -> Result<()> {
  let mut role_slot: HashMap<(EngineKind, RoleId), usize> =
    HashMap::with_capacity(snapshot.role_li.len());
  for (idx, role) in snapshot.role_li.iter().enumerate() {
    if role_slot.insert((role.engine, role.role_id), idx).is_some() {
      return Err(Error::CorruptKey);
    }
  }
  let mut matched = vec![false; snapshot.role_li.len()];
  for (name_tenant, engine, role_id, name) in role_name_li {
    if *name_tenant != tenant_id {
      return Err(Error::CorruptKey);
    }
    let idx = *role_slot
      .get(&(*engine, *role_id))
      .ok_or(Error::CorruptKey)?;
    let Some(slot) = matched.get_mut(idx) else {
      return Err(Error::CorruptKey);
    };
    if *slot {
      return Err(Error::CorruptKey);
    }
    let role = snapshot.role_li.get(idx).ok_or(Error::CorruptKey)?;
    if role.name.as_str() != *name {
      return Err(Error::CorruptKey);
    }
    *slot = true;
  }
  if matched.iter().any(|done| !done) {
    return Err(Error::CorruptKey);
  }
  Ok(())
}

/// Rejects a child row of another tenant.
fn require_same_tenant(expected: TenantId, actual: TenantId) -> Result<()> {
  if expected == actual {
    Ok(())
  } else {
    Err(Error::CorruptKey)
  }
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
