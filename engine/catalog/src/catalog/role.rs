//! Tenant-scoped role API.

use super::*;

impl<B: KvClient> Catalog<B> {
  /// Creates one tenant-scoped role and its name index atomically.
  pub async fn create_role(&self, meta: &RoleMeta, budget: TimeoutBudget) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(meta.tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    validate_role_limit(meta, tenant)?;
    let name_value = codec::encode_role_name(meta.role_id);
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(
        &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
        &name_value,
      )
      .with_assertion(Assertion::NotExist),
    ];
    match self
      .mutate_at(start_ts, mutation_li, &role_row_key, budget)
      .await
    {
      Ok(_) => Ok(()),
      Err(err) => self.map_create_role_conflict(err, meta, budget).await,
    }
  }

  /// Replaces one role descriptor and keeps the name index consistent.
  pub async fn alter_role(&self, meta: &RoleMeta, budget: TimeoutBudget) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let old = self
      .get_at(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()?
      .ok_or(Error::RoleNotFound {
        tenant_id: meta.tenant_id,
        role_id: meta.role_id,
      })?;
    let tenant_row_key = tenant_key(meta.tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    validate_role_limit(meta, tenant)?;
    let renamed = old.name.as_str() != meta.name.as_str();
    let mut mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::Exist),
    ];
    if renamed {
      let old_name_key = role_name_key(meta.tenant_id.get(), old.name.as_str());
      let old_owner = self
        .get_at(&old_name_key, start_ts, budget)
        .await?
        .map(|raw| codec::decode_role_name(&raw))
        .transpose()?;
      if old_owner == Some(meta.role_id) {
        // Protecting the old index row keeps a concurrent rename from leaving
        // an orphan alias behind.
        mutation_li.push(MutationEntry::delete(&old_name_key).with_assertion(Assertion::Exist));
      }
      mutation_li.push(
        MutationEntry::put(
          &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
          &codec::encode_role_name(meta.role_id),
        )
        .with_assertion(Assertion::NotExist),
      );
    }
    match self
      .mutate_at(start_ts, mutation_li, &role_row_key, budget)
      .await
    {
      Ok(_) => Ok(()),
      Err(err) => self.map_alter_role_conflict(err, meta, budget).await,
    }
  }

  /// Drops one role, its name index row and every membership row that names it.
  pub async fn drop_role(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = role_key(tenant_id.get(), role_id.get());
    let Some(role) = self
      .get_at(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()?
    else {
      return Ok(());
    };
    let name_key = role_name_key(tenant_id.get(), role.name.as_str());
    let owns_name = self
      .get_at(&name_key, start_ts, budget)
      .await?
      .map(|raw| codec::decode_role_name(&raw))
      .transpose()?
      .is_some_and(|owner| owner == role_id);
    let mut mutation_li = vec![MutationEntry::delete(&role_row_key)];
    if owns_name {
      mutation_li.push(MutationEntry::delete(&name_key));
    }
    let member_begin = role_member_tenant_prefix(tenant_id.get());
    let member_end = strinc(&member_begin).ok_or(Error::CorruptKey)?;
    for (key, _) in self
      .scan_at(&member_begin, &member_end, start_ts, budget)
      .await?
    {
      if let Some((_, member, grant)) = parse_role_member_key(&key)
        && (member == role_id.get() || grant == role_id.get())
      {
        mutation_li.push(MutationEntry::delete(&key));
      }
    }
    self
      .mutate_at(start_ts, mutation_li, &role_row_key, budget)
      .await?;
    Ok(())
  }

  /// Loads one role by identifier.
  pub async fn get_role(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<RoleMeta>> {
    let raw = self
      .get_raw(&role_key(tenant_id.get(), role_id.get()), budget)
      .await?;
    raw.map(|raw| RoleMeta::decode(&raw)).transpose()
  }

  /// Resolves a role name inside one tenant through the name index at one
  /// snapshot.
  pub async fn get_role_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<RoleMeta>> {
    let ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_at(&role_name_key(tenant_id.get(), name), ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let role_id = codec::decode_role_name(&raw)?;
    self
      .get_at(&role_key(tenant_id.get(), role_id.get()), ts, budget)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()
  }

  /// Lists every role of one tenant.
  pub async fn list_role_li(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Vec<RoleMeta>> {
    let begin = role_row_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut role_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      role_li.push(RoleMeta::decode(&raw)?);
    }
    Ok(role_li)
  }

  /// Grants `grant_role_id` to `member_role_id` inside `tenant_id`.
  pub async fn grant_role(
    &self,
    tenant_id: TenantId,
    member_role_id: RoleId,
    grant_role_id: RoleId,
    meta: &RoleMemberMeta,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .put_raw(
        &role_member_key(tenant_id.get(), member_role_id.get(), grant_role_id.get()),
        &meta.encode(),
        budget,
      )
      .await
  }

  /// Revokes `grant_role_id` from `member_role_id` inside `tenant_id`.
  pub async fn revoke_role(
    &self,
    tenant_id: TenantId,
    member_role_id: RoleId,
    grant_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .delete_raw_li(
        &[role_member_key(
          tenant_id.get(),
          member_role_id.get(),
          grant_role_id.get(),
        )],
        budget,
      )
      .await
  }

  /// Lists every `(member_role_id, grant_role_id, meta)` grant of `tenant_id`.
  pub async fn list_role_member_li(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Vec<(RoleId, RoleId, RoleMemberMeta)>> {
    let begin = role_member_tenant_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (_, member_id, grant_id) = parse_role_member_key(&key).ok_or(Error::CorruptKey)?;
      member_li.push((
        RoleId::new(member_id),
        RoleId::new(grant_id),
        RoleMemberMeta::decode(&raw)?,
      ));
    }
    Ok(member_li)
  }

  /// Maps a create-role conflict to the exact role diagnostic.
  async fn map_create_role_conflict(
    &self,
    err: Error,
    meta: &RoleMeta,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Error::Kv(kv) = err else {
      return Err(err);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self
      .get_role_by_name(meta.tenant_id, meta.name.as_str(), budget)
      .await?
      .is_some()
      || self
        .get_role(meta.tenant_id, meta.role_id, budget)
        .await?
        .is_some()
    {
      return Err(Error::RoleExists {
        tenant_id: meta.tenant_id,
        name: meta.name.to_string(),
      });
    }
    Err(Error::Kv(kv))
  }

  /// Maps an alter-role conflict to the exact role diagnostic.
  async fn map_alter_role_conflict(
    &self,
    err: Error,
    meta: &RoleMeta,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Error::Kv(kv) = err else {
      return Err(err);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self
      .get_role(meta.tenant_id, meta.role_id, budget)
      .await?
      .is_none()
    {
      return Err(Error::RoleNotFound {
        tenant_id: meta.tenant_id,
        role_id: meta.role_id,
      });
    }
    match self
      .get_role_by_name(meta.tenant_id, meta.name.as_str(), budget)
      .await?
    {
      Some(other) if other.role_id != meta.role_id => Err(Error::RoleExists {
        tenant_id: meta.tenant_id,
        name: meta.name.to_string(),
      }),
      _ => Err(Error::Kv(kv)),
    }
  }
}
