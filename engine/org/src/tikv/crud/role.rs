use super::*;

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Creates one role primary row and its name index atomically.
  pub async fn create_role(&self, role: &OrgRole, budget: TimeoutBudget) -> Result<Tso> {
    if role.user_id.is_some() {
      return Err(Error::RoleNotAuthorized);
    }
    let start_ts = self.backend.tso().await?;
    let org_row_key = org_key(role.org_id);
    let org = self.active_org_at(role.org_id, start_ts, budget).await?;
    validate_role_limit(role, Some(&org))?;
    let role_row_key = org_role_key(role.org_id, role.engine, role.role_id);
    let name_key = org_role_name_key(role.org_id, role.engine, role.name.as_str());
    let mutation_li = vec![
      MutationEntry::lock(&org_row_key).with_assertion(Assertion::Exist),
      MutationEntry::put(&org_rbac_fence_key(role.org_id), &start_ts.to_be_bytes()),
      MutationEntry::put(&role_row_key, &role.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(&name_key, &role.role_id.get().to_be_bytes())
        .with_assertion(Assertion::NotExist),
    ];
    match self
      .mutate(start_ts, mutation_li, &role_row_key, budget)
      .await
    {
      Ok(commit_ts) => Ok(Tso::new(commit_ts)),
      Err(error) => self.map_create_role_conflict(error, role, budget).await,
    }
  }

  /// Replaces one role primary row and moves its name index on rename.
  pub async fn alter_role(&self, role: &OrgRole, budget: TimeoutBudget) -> Result<Tso> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = org_role_key(role.org_id, role.engine, role.role_id);
    let Some(old) = self
      .get_one(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| OrgRole::decode(&raw))
      .transpose()?
    else {
      return Err(Error::RoleNotFound {
        org_id: role.org_id,
        role_id: role.role_id,
      });
    };
    let org_row_key = org_key(role.org_id);
    let org = self.active_org_at(role.org_id, start_ts, budget).await?;
    validate_role_update(&old, role)?;
    validate_role_limit(role, Some(&org))?;
    self
      .ensure_admin_role_remains(&org, &old, Some(role), start_ts, budget)
      .await?;
    let mut mutation_li = vec![
      MutationEntry::lock(&org_row_key).with_assertion(Assertion::Exist),
      MutationEntry::put(&org_rbac_fence_key(role.org_id), &start_ts.to_be_bytes()),
      MutationEntry::put(&role_row_key, &role.encode()?).with_assertion(Assertion::Exist),
    ];
    if old.name.as_str() != role.name.as_str() {
      let old_name_key = org_role_name_key(role.org_id, role.engine, old.name.as_str());
      let old_owner = self
        .get_one(&old_name_key, start_ts, budget)
        .await?
        .map(|raw| decode_u64_be(&raw))
        .transpose()?;
      if old_owner == Some(role.role_id.get()) {
        mutation_li.push(MutationEntry::delete(&old_name_key).with_assertion(Assertion::Exist));
      }
      mutation_li.push(
        MutationEntry::put(
          &org_role_name_key(role.org_id, role.engine, role.name.as_str()),
          &role.role_id.get().to_be_bytes(),
        )
        .with_assertion(Assertion::NotExist),
      );
    }
    match self
      .mutate(start_ts, mutation_li, &role_row_key, budget)
      .await
    {
      Ok(commit_ts) => Ok(Tso::new(commit_ts)),
      Err(error) => self.map_alter_role_conflict(error, role, budget).await,
    }
  }

  /// Drops one role, its name index and every membership edge of its degree.
  ///
  /// The forward prefix covers members granted this role and the reverse prefix
  /// covers grants this role received, so the cost is `O(degree)` instead of one
  /// full-org membership scan.
  pub async fn drop_role(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let start_ts = self.backend.tso().await?;
    let org = self.active_org_at(org_id, start_ts, budget).await?;
    let role_row_key = org_role_key(org_id, engine, role_id);
    let Some(role) = self
      .get_one(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| OrgRole::decode(&raw))
      .transpose()?
    else {
      return Ok(Tso::ZERO);
    };
    if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
      return Err(Error::CorruptValue);
    }
    self
      .ensure_admin_role_remains(&org, &role, None, start_ts, budget)
      .await?;
    let mut mutation_li = vec![
      MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
      MutationEntry::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
    ];
    self
      .append_role_delete_mutations(&role, start_ts, budget, &mut mutation_li)
      .await?;
    let commit_ts = self
      .mutate(start_ts, mutation_li, &role_row_key, budget)
      .await?;
    Ok(Tso::new(commit_ts))
  }

  /// Appends deletions of one role primary row, its name index, ACL rows,
  /// platform binding and both directions of every membership edge.
  ///
  /// Callers add the org lock and RBAC fence so the cleanup serializes with
  /// every other role transition of the same organization.
  pub(crate) async fn append_role_delete_mutations(
    &self,
    role: &OrgRole,
    ts: u64,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let org_id = role.org_id;
    let engine = role.engine;
    let role_id = role.role_id;
    mutation_li.push(MutationEntry::delete(&org_role_key(org_id, engine, role_id)));
    let name_key = org_role_name_key(org_id, engine, role.name.as_str());
    let owns_name = self
      .get_one(&name_key, ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?
      == Some(role_id.get());
    if owns_name {
      mutation_li.push(MutationEntry::delete(&name_key));
    }
    let acl_begin = acl_key(org_id, engine, role_id, "");
    for (key, _) in self.scan_prefix(acl_begin, ts, budget).await? {
      let Some((key_org, key_engine, key_role, _)) = parse_acl_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_engine != engine || key_role != role_id {
        return Err(Error::CorruptKey);
      }
      mutation_li.push(MutationEntry::delete(&key));
    }
    let binding_key = platform_binding_key(org_id, engine, role_id);
    if self.get_one(&binding_key, ts, budget).await?.is_some() {
      mutation_li.push(MutationEntry::delete(&binding_key));
    }
    let mut edge_key = HashSet::with_capacity(16);
    for prefix in [
      org_role_member_prefix(org_id, engine, role_id),
      org_role_member_rev_prefix(org_id, engine, role_id),
    ] {
      let pair_li = self.scan_prefix(prefix, ts, budget).await?;
      for (key, _) in pair_li {
        // Both directions must go: deleting only the scanned side would leave
        // the paired index row pointing at a role that no longer exists.
        let Some((key_org, key_engine, granted, member, _)) = parse_role_member_key(&key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_engine != engine {
          return Err(Error::CorruptKey);
        }
        edge_key.insert(key);
        edge_key.insert(org_role_member_key(org_id, engine, granted, member));
        edge_key.insert(org_role_member_rev_key(org_id, engine, member, granted));
      }
    }
    for key in edge_key {
      mutation_li.push(MutationEntry::delete(&key));
    }
    Ok(())
  }

  /// Loads one role by identifier.
  pub async fn get_role(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgRole>> {
    let read_ts = self.backend.tso().await?;
    self
      .get_one(&org_role_key(org_id, engine, role_id), read_ts, budget)
      .await?
      .map(|raw| OrgRole::decode(&raw))
      .transpose()
  }

  /// Resolves one role name through the unique name index at one snapshot.
  pub async fn get_role_by_name(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgRole>> {
    let read_ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(&org_role_name_key(org_id, engine, name), read_ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let role_id = RoleId::new(decode_u64_be(&raw)?);
    self
      .get_one(&org_role_key(org_id, engine, role_id), read_ts, budget)
      .await?
      .map(|raw| OrgRole::decode(&raw))
      .transpose()
  }

  /// Lists every primary role row of one org across all engines.
  ///
  /// Only the primary-row prefix is scanned, so name indexes and membership
  /// edges never reach the decoder.
  pub async fn list_role_li(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Vec<OrgRole>> {
    let read_ts = self.backend.tso().await?;
    let mut role_li = Vec::new();
    for engine in EngineKind::ALL {
      let pair_li = self
        .scan_prefix(org_role_main_prefix(org_id, engine), read_ts, budget)
        .await?;
      for (_, raw) in pair_li {
        role_li.push(OrgRole::decode(&raw)?);
      }
    }
    Ok(role_li)
  }
}
