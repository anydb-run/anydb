//! Principal, PG-extension role, grant, credential, and membership CRUD over `KvRelEngine`.

use anydb_autoid::{KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling, now_ms};
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  ResourceRow, ResourceRowKey, validate_principal_member_row,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  IndexRange, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey, prefix_upper,
  try_encode_spi_key_col,
};
use anydb_spi_tenant::{AllocCategory, CapMask, TenantPlaneSpi};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, Datum, EngineId, IndexId, SchemaId, TenantId,
};
use anydb_store::KvRelTxn;

use super::{org::scan_shard, *};

#[derive(Default)]
struct RoleMemberOpts {
  inherit: Option<bool>,
  set: Option<bool>,
}

/// Scan the (tenant, user) prefix of idx_grant_user_scope, including null resources.
pub(super) async fn role_grant_li(
  txn: &impl RelIndex,
  tenant_id: u64,
  principal_id: u64,
) -> Result<Vec<GrantRow>> {
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Uint8(tenant_id), Datum::Uint8(principal_id)],
    &mut start,
  )?;
  let end = prefix_upper(&start)?;
  let range = IndexRange::forward(ShardKey::from_u64(tenant_id), start, end, usize::MAX);
  let handle_li = txn.range(GrantRow::TABLE, IndexId::new(3), &range).await?;
  let mut grant_li = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    let mut key = GrantRowKey::decode(handle.as_slice())?;
    key.tenant_id = tenant_id;
    if let Some(grant) = GrantRow::get(txn, &key).await? {
      if grant.tenant_id != tenant_id || grant.principal_id != principal_id {
        return Err(Error::config("grant does not match user index"));
      }
      grant_li.push(grant);
    }
  }
  Ok(grant_li)
}

/// Parameters for ensuring one role grant row in `grant`.
struct RoleGrantSpec<'a> {
  meta: &'a PgRoleRecord,
  resource_id: Option<u64>,
  cap_mask: u64,
  now: u64,
  budget: TimeoutBudget,
}

async fn grant_ensure<B: KvStore + Clone>(
  txn: &mut KvRelTxn<B>,
  sys_id: &SysIdAllocator<KvAutoIdStore<B>>,
  spec: RoleGrantSpec<'_>,
) -> Result<()> {
  let RoleGrantSpec {
    meta,
    resource_id,
    cap_mask,
    now,
    budget,
  } = spec;
  let tenant_id = meta.org_id.get();
  let principal_id = meta.role_id.get();
  if let Some(mut grant) = GrantRow::lookup(txn, tenant_id, resource_id, principal_id).await? {
    // Updating a login must not broaden an existing database permission.
    if resource_id.is_none() && grant.cap_mask != cap_mask {
      grant.cap_mask = cap_mask;
      GrantRow::put(txn, &grant).await?;
    }
    return Ok(());
  }
  let grant = GrantRow {
    grant_id: sys_id
      .next_global_id(AllocCategory::Grant.code(), now, budget)
      .await?,
    tenant_id,
    resource_id,
    principal_id,
    cap_mask,
    grantor_id: None,
    created_ms: now,
    expires_ms: None,
  };
  anydb_rel_sys::insert_grant(txn, &grant).await?;
  Ok(())
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Looks up one PG role record by identifier inside `org_id`.
  pub async fn get_role(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.pg_role_of(role_id).cloned())
  }

  /// Looks up one PG role record by case-folded name inside `org_id`.
  pub async fn get_role_by_name(
    &self,
    org_id: OrgId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(
      snap
        .role_li
        .iter()
        .find(|role| role.name.eq_ignore_ascii_case(name))
        .cloned(),
    )
  }

  /// Lists all PG role records belonging to `org_id`.
  pub async fn list_role_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PgRoleRecord>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.role_li.clone())
  }

  /// Lists all role membership edges belonging to `org_id`.
  pub async fn list_role_member_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PgRoleMember>> {
    let snap = self.org_snapshot(org_id, budget).await?;
    Ok(snap.role_member_li.clone())
  }

  /// Creates one PG role row in `db_user`, `db_user_pg`, `grant`, and `credential`.
  pub async fn register_role(&self, meta: &PgRoleRecord) -> Result<()> {
    self
      .register_role_budget(meta, TimeoutBudget::empty())
      .await
  }

  /// Creates one PG role row under an explicit statement budget.
  async fn register_role_budget(&self, meta: &PgRoleRecord, budget: TimeoutBudget) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.org_id.get()) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let now = now_ms();
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalRow::put(&mut txn, &meta.to_principal_row(now)).await?;
    PrincipalPgRow::put(&mut txn, &meta.to_principal_pg_row()).await?;
    if meta.cap_mask.raw() != 0 {
      grant_ensure(
        &mut txn,
        &self.catalog.sys_id,
        RoleGrantSpec {
          meta,
          resource_id: None,
          cap_mask: meta.cap_mask.raw(),
          now,
          budget,
        },
      )
      .await?;
    }
    if let Some(allowed_db_id) = meta.allowed_db_id {
      grant_ensure(
        &mut txn,
        &self.catalog.sys_id,
        RoleGrantSpec {
          meta,
          resource_id: Some(allowed_db_id.get()),
          cap_mask: u64::MAX,
          now,
          budget,
        },
      )
      .await?;
    }
    if let Some(verifier) = &meta.scram_verifier {
      let cred_id = self
        .catalog
        .sys_id
        .next_global_id(AllocCategory::Credential.code(), now, budget)
        .await?;
      CredentialRow::put(
        &mut txn,
        &CredentialRow {
          credential_id: cred_id,
          tenant_id: meta.org_id.get(),
          principal_id: meta.role_id.get(),
          engine_id: EngineId::PG.get(),
          kind: 1,
          cred_key: meta.name.clone(),
          verifier: verifier.clone(),
          created_ms: now,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.cache_role_oid(meta.org_id, meta.role_id, meta.pg_oid);
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Replaces one role row and updates its credential when supplied.
  pub async fn alter_role(&self, meta: &PgRoleRecord) -> Result<()> {
    self.alter_role_budget(meta, TimeoutBudget::empty()).await
  }

  /// Replaces one role under an explicit statement budget.
  pub async fn alter_role_budget(&self, meta: &PgRoleRecord, budget: TimeoutBudget) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.org_id.get()) else {
      return Err(Error::Config(Box::new(String::from(
        "tenant id must not be zero",
      ))));
    };
    let now = now_ms();
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalRow::put(&mut txn, &meta.to_principal_row(now)).await?;
    PrincipalPgRow::put(&mut txn, &meta.to_principal_pg_row()).await?;
    // The role projection represents exactly one database. A missing projection
    // for multiple independent grants must never revoke those grants.
    let grant_li = role_grant_li(&txn, tenant_id.get(), meta.role_id.get()).await?;
    let mut db_grant = grant_li.iter().filter(|grant| grant.resource_id.is_some());
    if let Some(prior) = db_grant.next()
      && db_grant.next().is_none()
      && !meta.superuser
      && prior.resource_id != meta.allowed_db_id.map(|id| id.get())
    {
      GrantRow::remove(&mut txn, &prior.key()).await?;
    }
    if !meta.superuser && meta.cap_mask.raw() == 0 {
      for cap_grant in grant_li.iter().filter(|grant| grant.resource_id.is_none()) {
        GrantRow::remove(&mut txn, &cap_grant.key()).await?;
      }
    } else if meta.cap_mask.raw() != 0 {
      grant_ensure(
        &mut txn,
        &self.catalog.sys_id,
        RoleGrantSpec {
          meta,
          resource_id: None,
          cap_mask: meta.cap_mask.raw(),
          now,
          budget,
        },
      )
      .await?;
    }
    if let Some(allowed_db_id) = meta.allowed_db_id {
      grant_ensure(
        &mut txn,
        &self.catalog.sys_id,
        RoleGrantSpec {
          meta,
          resource_id: Some(allowed_db_id.get()),
          cap_mask: u64::MAX,
          now,
          budget,
        },
      )
      .await?;
    }
    let existing_creds = scan_shard::<CredentialRow, _>(&txn, tenant_id).await?;
    for cred in existing_creds {
      if cred.principal_id == meta.role_id.get() && cred.engine_id == EngineId::PG.get() {
        CredentialRow::remove(
          &mut txn,
          &CredentialRowKey {
            tenant_id: tenant_id.get(),
            credential_id: cred.credential_id,
          },
        )
        .await?;
      }
    }
    if let Some(verifier) = &meta.scram_verifier {
      let cred_id = self
        .catalog
        .sys_id
        .next_global_id(AllocCategory::Credential.code(), now, budget)
        .await?;
      CredentialRow::put(
        &mut txn,
        &CredentialRow {
          credential_id: cred_id,
          tenant_id: meta.org_id.get(),
          principal_id: meta.role_id.get(),
          engine_id: EngineId::PG.get(),
          kind: 1,
          cred_key: meta.name.clone(),
          verifier: verifier.clone(),
          created_ms: now,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(meta.org_id);
    self.cache_role_oid(meta.org_id, meta.role_id, meta.pg_oid);
    self.forward_org_invalidation(meta.org_id);
    Ok(())
  }

  /// Drops one role and its associated PG, grant, credential, and membership rows.
  pub async fn drop_role(&self, org_id: OrgId, role_id: RoleId) -> Result<()> {
    self
      .drop_role_budget(org_id, role_id, TimeoutBudget::empty())
      .await
  }

  /// Drops one role under an explicit statement budget.
  pub async fn drop_role_budget(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(());
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await?;
    PrincipalPgRow::remove(
      &mut txn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await?;
    for member in scan_shard::<PrincipalMemberRow, _>(&txn, tenant_id).await? {
      if member.role_id == role_id.get() || member.member_id == role_id.get() {
        PrincipalMemberRow::remove(
          &mut txn,
          &PrincipalMemberRowKey {
            tenant_id: tenant_id.get(),
            role_id: member.role_id,
            member_id: member.member_id,
          },
        )
        .await?;
      }
    }
    let mut has_cross_engine = false;
    for cred in scan_shard::<CredentialRow, _>(&txn, tenant_id).await? {
      if cred.principal_id == role_id.get() {
        if cred.engine_id == EngineId::PG.get() {
          CredentialRow::remove(
            &mut txn,
            &CredentialRowKey {
              tenant_id: tenant_id.get(),
              credential_id: cred.credential_id,
            },
          )
          .await?;
        } else {
          has_cross_engine = true;
        }
      }
    }
    let mut cap_key = None;
    for grant in role_grant_li(&txn, tenant_id.get(), role_id.get()).await? {
      let Some(resource_id) = grant.resource_id else {
        cap_key = Some(grant.key());
        continue;
      };
      let resource = ResourceRow::get(
        &txn,
        &ResourceRowKey {
          tenant_id: tenant_id.get(),
          resource_id,
        },
      )
      .await?;
      if resource.is_some_and(|res| res.engine_id != EngineId::PG.get()) {
        has_cross_engine = true;
      } else {
        GrantRow::remove(&mut txn, &grant.key()).await?;
      }
    }
    if !has_cross_engine {
      if let Some(key) = cap_key {
        GrantRow::remove(&mut txn, &key).await?;
      }
      PrincipalRow::remove(
        &mut txn,
        &PrincipalRowKey {
          tenant_id: tenant_id.get(),
          principal_id: role_id.get(),
        },
      )
      .await?;
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(org_id);
    self.evict_role_oid(org_id, role_id);
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Grants one role to a member inside `db_user_member`.
  pub async fn grant_role_member(
    &self,
    member: &PgRoleMember,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .apply_role_member(
        member,
        Some(member.inherit_option),
        Some(member.set_option),
        false,
        budget,
      )
      .await
  }

  /// Revokes one role membership edge.
  pub async fn revoke_role_member(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    member_id: RoleId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .change_role_member(org_id, role_id, member_id, None, RoleMemberOpts::default())
      .await
  }

  /// Apply only explicitly specified options. The role default is used on insert.
  pub(crate) async fn apply_role_member(
    &self,
    member: &PgRoleMember,
    inherit: Option<bool>,
    set: Option<bool>,
    revoke: bool,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .change_role_member(
        member.org_id,
        member.role_id,
        member.member_id,
        (!revoke).then_some(member),
        RoleMemberOpts { inherit, set },
      )
      .await
  }

  /// Read and merge membership options in the same transaction as the write.
  async fn change_role_member(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    member_id: RoleId,
    create: Option<&PgRoleMember>,
    opts: RoleMemberOpts,
  ) -> Result<()> {
    let RoleMemberOpts { inherit, set } = opts;
    let tenant_id =
      TenantId::new(org_id.get()).ok_or_else(|| Error::config("tenant id must not be zero"))?;
    let key = PrincipalMemberRowKey {
      tenant_id: tenant_id.get(),
      role_id: role_id.get(),
      member_id: member_id.get(),
    };
    let mut txn = self
      .rel_catalog()
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalMemberRow::TABLE,
      )
      .await?;
    let prior = PrincipalMemberRow::get(&txn, &key).await?;
    match (prior, create) {
      (None, None) => {
        txn.rollback().await?;
        return Ok(());
      }
      (Some(_), None) if inherit.is_none() && set.is_none() => {
        PrincipalMemberRow::remove(&mut txn, &key).await?;
      }
      (Some(mut row), _) => {
        row.inherit_option = inherit.unwrap_or(row.inherit_option);
        row.set_option = set.unwrap_or(row.set_option);
        PrincipalMemberRow::put(&mut txn, &row).await?;
      }
      (None, Some(member)) => {
        let row = PrincipalMemberRow {
          tenant_id: key.tenant_id,
          role_id: key.role_id,
          member_id: key.member_id,
          grantor_id: member.grantor_id.get(),
          inherit_option: inherit.unwrap_or(member.inherit_option),
          set_option: set.unwrap_or(member.set_option),
          created_ms: now_ms(),
        };
        validate_principal_member_row(&row)?;
        PrincipalMemberRow::put(&mut txn, &row).await?;
      }
    }
    txn.commit().await?;
    self.invalidate_sys_org_cache(org_id);
    self.forward_org_invalidation(org_id);
    Ok(())
  }

  /// Creates one login role.
  pub async fn create_role(&self, spec: CreateRoleSpec<'_>) -> Result<PgRoleRecord> {
    self.create_role_budget(spec, TimeoutBudget::empty()).await
  }

  /// Creates one role with a preallocated [`RoleId`].
  pub(crate) async fn create_role_with_id(
    &self,
    spec: CreateRoleSpec<'_>,
    role_id: RoleId,
  ) -> Result<PgRoleRecord> {
    self
      .create_role_budget_inner(spec, Some(role_id), TimeoutBudget::empty())
      .await
  }

  /// Creates one login role under an explicit statement budget.
  pub async fn create_role_budget(
    &self,
    spec: CreateRoleSpec<'_>,
    budget: TimeoutBudget,
  ) -> Result<PgRoleRecord> {
    self.create_role_budget_inner(spec, None, budget).await
  }

  /// Allocates one org-scoped PostgreSQL role OID without colliding with existing roles.
  async fn alloc_role_pg_oid(
    &self,
    org_id: OrgId,
    snap: &OrgSnapshot,
    now: u64,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    loop {
      let oid = self
        .catalog
        .sys_id
        .next_oid(org_id, DatabaseId::new(0), now, budget)
        .await?;
      if !snap.role_li.iter().any(|role| role.pg_oid == oid) {
        return Ok(oid);
      }
    }
  }

  async fn create_role_budget_inner(
    &self,
    spec: CreateRoleSpec<'_>,
    preset_id: Option<RoleId>,
    budget: TimeoutBudget,
  ) -> Result<PgRoleRecord> {
    let CreateRoleSpec {
      org_id,
      allowed_db_id,
      inherit,
      name,
      superuser,
      cap_mask,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      scram_verifier,
    } = spec;
    let now = now_ms();
    let snap = self.org_snapshot(org_id, budget).await?;
    let (role_id, pg_oid) = if let Some(existing) = snap
      .role_li
      .iter()
      .find(|role| role.name.eq_ignore_ascii_case(name))
    {
      (existing.role_id, existing.pg_oid)
    } else {
      let id = match preset_id {
        Some(id) => id,
        None => RoleId::new(
          self
            .catalog
            .sys_id
            .next_global_id(AllocCategory::Principal.code(), now, budget)
            .await?,
        ),
      };
      let oid = match preset_id.and_then(|preset| PrincipalPgRow::allocated_oid(preset.get())) {
        Some(oid) if !snap.role_li.iter().any(|role| role.pg_oid == oid) => oid,
        _ => self.alloc_role_pg_oid(org_id, &snap, now, budget).await?,
      };
      (id, oid)
    };
    let meta = PgRoleRecord {
      role_id,
      org_id,
      pg_oid,
      name: name.to_owned(),
      superuser,
      cap_mask: if superuser { CapMask::ALL } else { cap_mask },
      allowed_db_id,
      inherit,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
      disabled: false,
      frozen: false,
      scram_verifier,
      created_ms: now,
      updated_ms: now,
    };
    self.register_role_budget(&meta, budget).await?;
    Ok(meta)
  }
}
