//! Row-level persistence boundary for an org snapshot.
//!
//! The infra core writes the returned `(key, value)` pairs through the shared
//! `<prefix>_sys` keyspace handle and reloads them with
//! [`OrgSnapshot::decode_row_li`]. The encoder emits the org and role
//! uniqueness index rows in the same transaction as their primary rows, so two
//! stateless compute nodes cannot both commit the same routing name: the KV store
//! rejects the second write with a transaction conflict.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UserId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  key::{
    OrgRowKind, acl_key, decode_u64_be, engine_alloc_key, grant_key, grant_rev_key, org_key,
    org_name_key, org_role_key, org_role_name_key, parse_acl_key, parse_alloc_key,
    parse_binding_key, parse_grant_key, parse_grant_rev_key, parse_org_key, parse_org_name_key,
    parse_role_key, parse_role_member_key, parse_role_name_key, parse_user_key,
    parse_user_name_key, platform_binding_key, row_kind, user_key, user_name_key,
  },
  model::{
    AclRecord, DbGrant, EngineAllocation, OrgMetaRow, OrgRole, OrgSnapshot, PlatformRoleBinding,
    UserRecord,
  },
};

/// One persisted `<prefix>_sys` row as `(key, value)`.
pub type OrgRow = (Vec<u8>, Vec<u8>);

/// Borrowed identity of one role-name index row.
type RoleNameRow<'a> = (OrgId, EngineKind, RoleId, &'a str);

/// Encoded org id of a name index row.
fn id_value(raw: u64) -> Vec<u8> {
  raw.to_be_bytes().to_vec()
}

impl OrgSnapshot {
  /// Encodes every persisted row of this snapshot.
  ///
  /// Every child row must belong to [`crate::OrgMeta::org_id`] and every
  /// key must be unique; a duplicated allocation, role, ACL or binding is
  /// rejected instead of silently overwriting another row.
  pub fn encode_row_li(&self) -> Result<Vec<OrgRow>> {
    let org_id = self.meta.org_id;
    let cap = 2
      + self.allocation_li.len()
      + self.role_li.len() * 2
      + self.acl_li.len()
      + self.binding_li.len()
      + self.user_li.len() * 2
      + self.grant_li.len() * 2;
    let mut row_li = Vec::with_capacity(cap);
    let meta_row = OrgMetaRow {
      meta: self.meta.clone(),
      commit_ts: self.commit_ts,
    };
    row_li.push((org_key(org_id), meta_row.encode()?));
    row_li.push((
      org_name_key(self.meta.name.as_str()),
      id_value(org_id.get()),
    ));
    for allocation in &self.allocation_li {
      require_same_org(org_id, allocation.org_id)?;
      row_li.push((
        engine_alloc_key(allocation.org_id, allocation.engine),
        allocation.encode()?,
      ));
    }
    for role in &self.role_li {
      require_same_org(org_id, role.org_id)?;
      row_li.push((
        org_role_key(role.org_id, role.engine, role.role_id),
        role.encode()?,
      ));
      row_li.push((
        org_role_name_key(role.org_id, role.engine, role.name.as_str()),
        id_value(role.role_id.get()),
      ));
    }
    for record in &self.acl_li {
      require_same_org(org_id, record.org_id)?;
      row_li.push((
        acl_key(
          record.org_id,
          record.engine,
          record.role_id,
          record.pattern.as_str(),
        ),
        record.encode()?,
      ));
    }
    for binding in &self.binding_li {
      require_same_org(org_id, binding.org_id)?;
      row_li.push((
        platform_binding_key(binding.org_id, binding.engine, binding.role_id),
        binding.encode()?,
      ));
    }
    for user in &self.user_li {
      require_same_org(org_id, user.org_id)?;
      row_li.push((user_key(user.org_id, user.user_id), user.encode()?));
      row_li.push((
        user_name_key(user.org_id, user.name.as_str()),
        id_value(user.user_id.get()),
      ));
    }
    for grant in &self.grant_li {
      require_same_org(org_id, grant.org_id)?;
      row_li.push((
        grant_key(grant.org_id, grant.db_id, grant.user_id),
        Vec::new(),
      ));
      row_li.push((
        grant_rev_key(grant.org_id, grant.user_id, grant.db_id),
        Vec::new(),
      ));
    }
    // One borrowed pass rejects a duplicate key after every row was written,
    // so building the list performs no per-key `Vec<u8>` clone.
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(row_li.len());
    if row_li.iter().any(|(key, _)| !seen.insert(key.as_slice())) {
      return Err(Error::CorruptKey);
    }
    drop(seen);
    Ok(row_li)
  }

  /// Decodes a snapshot from its persisted `(key, value)` rows.
  ///
  /// Key de-duplication borrows the caller's slices, and role-name rows are
  /// collected as borrowed strings, so the pass allocates nothing per row. The
  /// role index and the `Vec<bool>` pairing validate both directions in O(N):
  /// every name index row must hit exactly one primary role, and every primary
  /// role must own exactly one name index row.
  pub fn decode_row_li(row_li: &[OrgRow]) -> Result<Self> {
    let mut snapshot = Self::default();
    let mut org_id: Option<OrgId> = None;
    let mut org_row_seen = false;
    let mut org_name: Option<(&str, OrgId)> = None;
    let mut role_name_li: Vec<RoleNameRow<'_>> = Vec::new();
    let mut user_name_li: Vec<(OrgId, UserId, &str)> = Vec::new();
    let mut grant_fwd_li: Vec<(DatabaseId, UserId)> = Vec::new();
    let mut grant_rev_li: Vec<(DatabaseId, UserId)> = Vec::new();
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(row_li.len());
    for (key, value) in row_li {
      if !seen.insert(key.as_slice()) {
        return Err(Error::CorruptKey);
      }
      match row_kind(key).ok_or(Error::CorruptKey)? {
        OrgRowKind::Org => {
          let key_org = parse_org_key(key).ok_or(Error::CorruptKey)?;
          let row = OrgMetaRow::decode(value)?;
          if row.meta.org_id != key_org || org_row_seen {
            return Err(Error::CorruptKey);
          }
          org_row_seen = true;
          record_org(&mut org_id, row.meta.org_id)?;
          snapshot.meta = row.meta;
          snapshot.commit_ts = row.commit_ts;
        }
        OrgRowKind::OrgName => {
          let name = parse_org_name_key(key).ok_or(Error::CorruptKey)?;
          let owner = OrgId::new(decode_u64_be(value)?);
          if org_name.is_some() {
            return Err(Error::CorruptKey);
          }
          org_name = Some((name, owner));
        }
        OrgRowKind::User => {
          let (key_org, user_id) = parse_user_key(key).ok_or(Error::CorruptKey)?;
          let row = UserRecord::decode(value)?;
          if row.org_id != key_org || row.user_id != user_id {
            return Err(Error::CorruptKey);
          }
          record_org(&mut org_id, row.org_id)?;
          snapshot.user_li.push(row);
        }
        OrgRowKind::UserName => {
          let (key_org, name) = parse_user_name_key(key).ok_or(Error::CorruptKey)?;
          let user_id = UserId::new(decode_u64_be(value)?);
          record_org(&mut org_id, key_org)?;
          user_name_li.push((key_org, user_id, name));
        }
        OrgRowKind::Grant => {
          let (key_org, db_id, user_id) = parse_grant_key(key).ok_or(Error::CorruptKey)?;
          if !value.is_empty() {
            return Err(Error::CorruptValue);
          }
          record_org(&mut org_id, key_org)?;
          grant_fwd_li.push((db_id, user_id));
          snapshot.grant_li.push(DbGrant {
            org_id: key_org,
            db_id,
            user_id,
          });
        }
        OrgRowKind::GrantRev => {
          let (key_org, user_id, db_id) = parse_grant_rev_key(key).ok_or(Error::CorruptKey)?;
          if !value.is_empty() {
            return Err(Error::CorruptValue);
          }
          record_org(&mut org_id, key_org)?;
          grant_rev_li.push((db_id, user_id));
        }
        OrgRowKind::Allocation => {
          let (key_org, engine) = parse_alloc_key(key).ok_or(Error::CorruptKey)?;
          let row = EngineAllocation::decode(value)?;
          if row.org_id != key_org || row.engine != engine {
            return Err(Error::CorruptKey);
          }
          record_org(&mut org_id, row.org_id)?;
          snapshot.allocation_li.push(row);
        }
        OrgRowKind::Role => {
          let (key_org, engine, role_id) = parse_role_key(key).ok_or(Error::CorruptKey)?;
          let row = OrgRole::decode(value)?;
          if row.org_id != key_org || row.engine != engine || row.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          record_org(&mut org_id, row.org_id)?;
          snapshot.role_li.push(row);
        }
        OrgRowKind::RoleName => {
          let (key_org, engine, name) = parse_role_name_key(key).ok_or(Error::CorruptKey)?;
          let role_id = RoleId::new(decode_u64_be(value)?);
          record_org(&mut org_id, key_org)?;
          role_name_li.push((key_org, engine, role_id, name));
        }
        OrgRowKind::Acl => {
          let (key_org, engine, role_id, pattern) = parse_acl_key(key).ok_or(Error::CorruptKey)?;
          let row = AclRecord::decode(value)?;
          if row.org_id != key_org
            || row.engine != engine
            || row.role_id != role_id
            || row.pattern.as_str() != pattern
          {
            return Err(Error::CorruptKey);
          }
          record_org(&mut org_id, row.org_id)?;
          snapshot.acl_li.push(row);
        }
        OrgRowKind::Binding => {
          let (key_org, engine, role_id) = parse_binding_key(key).ok_or(Error::CorruptKey)?;
          let row = PlatformRoleBinding::decode(value)?;
          if row.org_id != key_org || row.engine != engine || row.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          record_org(&mut org_id, row.org_id)?;
          snapshot.binding_li.push(row);
        }
        // Membership edges belong to the role directory but are not part of the
        // login snapshot. They are still validated so a malformed row never
        // hides behind the snapshot decoder.
        OrgRowKind::RoleMember => {
          let (key_org, .., rev) = parse_role_member_key(key).ok_or(Error::CorruptKey)?;
          record_org(&mut org_id, key_org)?;
          if (!rev && value.len() != 3) || (rev && !value.is_empty()) {
            return Err(Error::CorruptValue);
          }
        }
        // Generic ACL documents are loaded on demand and never part of the
        // login snapshot, so a document row here is a corrupt snapshot.
        OrgRowKind::AclDoc => return Err(Error::CorruptKey),
      }
    }
    let org_id = org_id.ok_or(Error::CorruptKey)?;
    if !org_row_seen || snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    match org_name {
      Some((name, owner)) if owner == org_id && name == snapshot.meta.name.as_str() => {}
      _ => return Err(Error::CorruptKey),
    }
    check_role_name_li(&snapshot, org_id, &role_name_li)?;
    check_user_name_li(&snapshot, org_id, &user_name_li)?;
    grant_fwd_li.sort_unstable();
    grant_rev_li.sort_unstable();
    if grant_fwd_li != grant_rev_li {
      return Err(Error::CorruptKey);
    }
    Ok(snapshot)
  }
}

/// Validates the role-name index rows against the primary roles in O(N).
fn check_role_name_li(
  snapshot: &OrgSnapshot,
  org_id: OrgId,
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
  for (name_org, engine, role_id, name) in role_name_li {
    if *name_org != org_id {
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

/// Validates the user-name index and primary records in O(N).
fn check_user_name_li(
  snapshot: &OrgSnapshot,
  org_id: OrgId,
  user_name_li: &[(OrgId, UserId, &str)],
) -> Result<()> {
  if snapshot.user_li.len() != user_name_li.len() {
    return Err(Error::CorruptKey);
  }
  let mut slot: HashMap<UserId, usize> = HashMap::with_capacity(snapshot.user_li.len());
  for (idx, user) in snapshot.user_li.iter().enumerate() {
    if user.org_id != org_id || slot.insert(user.user_id, idx).is_some() {
      return Err(Error::CorruptKey);
    }
  }
  let mut matched = vec![false; snapshot.user_li.len()];
  for (name_org, user_id, name) in user_name_li {
    if *name_org != org_id {
      return Err(Error::CorruptKey);
    }
    let Some(&idx) = slot.get(user_id) else {
      return Err(Error::CorruptKey);
    };
    let Some(user) = snapshot.user_li.get(idx) else {
      return Err(Error::CorruptKey);
    };
    if matched[idx] || user.name.as_str() != *name {
      return Err(Error::CorruptKey);
    }
    matched[idx] = true;
  }
  if matched.iter().any(|done| !done) {
    return Err(Error::CorruptKey);
  }
  Ok(())
}

/// Rejects a child row of another org.
fn require_same_org(expected: OrgId, actual: OrgId) -> Result<()> {
  if expected == actual {
    Ok(())
  } else {
    Err(Error::CorruptKey)
  }
}

/// Records the first org id and rejects a later different one.
fn record_org(slot: &mut Option<OrgId>, org_id: OrgId) -> Result<()> {
  match slot {
    Some(existing) if *existing != org_id => Err(Error::CorruptKey),
    Some(_) => Ok(()),
    None => {
      *slot = Some(org_id);
      Ok(())
    }
  }
}
