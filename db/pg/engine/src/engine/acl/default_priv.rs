use super::*;

impl PgAclState {
  /// Returns stored default privilege bits for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn default_priv_bits(&self, req: DefaultAclKey) -> u16 {
    self
      .domain(req.org_id, req.db_id)
      .and_then(|domain| {
        domain
          .default_acl
          .get(&(req.owner_id, req.schema_id, req.obj_kind, req.grantee_id))
      })
      .copied()
      .unwrap_or(0)
  }

  /// Grants default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn grant_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    self.bump_epoch();
    let key = (req.owner_id, req.schema_id, req.obj_kind, req.grantee_id);
    let entry = self
      .domain_mut(req.org_id, req.db_id)
      .default_acl
      .entry(key)
      .or_insert(0);
    *entry |= bits;
    *entry
  }

  /// Revokes default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn revoke_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    self.bump_epoch();
    let key = (req.owner_id, req.schema_id, req.obj_kind, req.grantee_id);
    let Some(domain) = self.domain_map.get_mut(&(req.org_id, req.db_id)) else {
      return 0;
    };
    let Some(entry) = domain.default_acl.get_mut(&key) else {
      return 0;
    };
    *entry &= !bits;
    let remaining = *entry;
    if remaining == 0 {
      domain.default_acl.remove(&key);
    }
    remaining
  }

  /// Returns matching default `(grantee_id, bits)` entries for `obj_kind` (`0` = table, `1` = seq).
  pub(crate) fn matching_default_grantee_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
    obj_kind: u8,
  ) -> Vec<(RoleId, u16)> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .default_acl
      .iter()
      .filter(|((owner, schema, kind, _), bits)| {
        *owner == owner_id && *schema == schema_id && *kind == obj_kind && **bits != 0
      })
      .map(|((_, _, _, grantee), bits)| (*grantee, *bits))
      .collect()
  }

  /// Returns matching default table `(grantee_id, bits)` entries for newly created tables.
  pub(crate) fn matching_default_table_grantee_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
  ) -> Vec<(RoleId, u16)> {
    self.matching_default_grantee_li(org_id, db_id, owner_id, schema_id, 0)
  }

  /// Returns every default ACL entry configured inside `db_id`.
  pub(crate) fn default_acl_entry_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Vec<DefaultAclPayload> {
    let Some(domain) = self.domain(org_id, db_id) else {
      return Vec::new();
    };
    domain
      .default_acl
      .iter()
      .filter(|(_, bits)| **bits != 0)
      .map(
        |((owner_id, schema_id, obj_kind, grantee_id), bits)| DefaultAclPayload {
          owner_id: *owner_id,
          schema_id: *schema_id,
          obj_kind: *obj_kind,
          grantee_id: *grantee_id,
          bits: *bits,
        },
      )
      .collect()
  }

  /// Advances the local startup-role generation of `org_id`.
  pub(crate) fn bump_role_default_gen(&mut self, org_id: OrgId) {
    self.bump_epoch();
    let epoch = self.role_default_gen.entry(org_id).or_default();
    *epoch = epoch.saturating_add(1);
  }

  /// Current local startup-role generation of `org_id`.
  pub(crate) fn role_default_gen(&self, org_id: OrgId) -> u64 {
    self.role_default_gen.get(&org_id).copied().unwrap_or(0)
  }

  /// Updates one scope without invalidating unrelated login settings.
  pub(crate) fn sync_role_setting(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
    setting: RoleSetting,
  ) {
    if setting.is_empty() {
      if let Some(map) = self.role_setting.get_mut(&org_id) {
        map.remove(&(role_id, db_id));
      }
    } else {
      self
        .role_setting
        .entry(org_id)
        .or_default()
        .insert((role_id, db_id), setting);
    }
  }

  /// Drops every cached startup `SET role` entry of `org_id`.
  pub(crate) fn clear_org_role_default(&mut self, org_id: OrgId) {
    self.bump_role_default_gen(org_id);
    self.role_setting.remove(&org_id);
  }

  /// Iterates only explicit settings. Inherited database defaults are not catalog rows.
  pub(crate) fn role_setting_iter(
    &self,
    org_id: OrgId,
  ) -> impl Iterator<Item = (RoleId, Option<DatabaseId>, &RoleSetting)> {
    self
      .role_setting
      .get(&org_id)
      .into_iter()
      .flatten()
      .map(|(&(role, db), setting)| (role, db, setting))
  }

  /// Combines the authenticated login's database and role-wide settings.
  pub(crate) fn role_setting(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    db_id: DatabaseId,
  ) -> RoleSetting {
    let Some(map) = self.role_setting.get(&org_id) else {
      return RoleSetting::default();
    };
    let scoped = map
      .get(&(role_id, Some(db_id)))
      .cloned()
      .unwrap_or_default();
    match map.get(&(role_id, None)) {
      Some(global) => scoped.fallback(global),
      None => scoped,
    }
  }

  /// Drops all ACL and default-privilege entries belonging to one database.
  pub(crate) fn clear_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.bump_epoch();
    self.domain_map.remove(&(org_id, db_id));
    if let Some(map) = self.role_setting.get_mut(&org_id) {
      map.retain(|(_, scope_db), _| *scope_db != Some(db_id));
    }
    self.bump_role_default_gen(org_id);
  }
}
