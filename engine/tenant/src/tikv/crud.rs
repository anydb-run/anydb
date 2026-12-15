//! Incremental tenant, role and membership CRUD.
//!
//! Every operation touches only the rows it owns: the tenant primary row, its
//! unique name index, one role primary row, its name index and the two
//! membership edges. Child ACL, binding and ACL-document tables are never
//! rewritten, so a role rename can no longer erase dynamic ACL state.
//! All reads and writes of one operation share a single `start_ts`, so the
//! transaction kernel detects a concurrent writer instead of silently
//! overwriting it.

use std::time::Instant;

use anydb_base::{
  EngineKind, PrefixRange, RoleId, TenantId, TimeoutBudget, TimeoutCeiling, Tso, UserId, next_key,
};
use anydb_catalog::is_cas_conflict;
use anydb_kv::{MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::{HashSet, HashSetExt};

use super::{REQUEST_SOURCE, TiKvTenantStore};
use crate::{
  error::{Error, Result},
  key::{
    decode_u64_be, engine_alloc_key, parse_role_member_key, parse_tenant_key, tenant_key,
    tenant_name_key, tenant_prefix, tenant_role_key, tenant_role_main_prefix,
    tenant_role_member_key, tenant_role_member_prefix, tenant_role_member_rev_key,
    tenant_role_member_rev_prefix, tenant_role_member_tenant_prefix, tenant_role_name_key,
  },
  model::{EngineAllocation, RoleMember, TenantMeta, TenantMetaRow, TenantRole},
};

/// Rows read by one membership scan round trip.
const MEMBER_SCAN_LIMIT: u32 = 512;

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvTenantStore<B> {
  /// Upserts one tenant primary row and its routing-name index.
  ///
  /// A rename deletes the old index row and inserts the new one with
  /// `Assertion::NotExist`, so two nodes can never claim the same routing name.
  /// Child allocations, roles, ACLs and bindings are left untouched.
  pub async fn upsert_tenant(&self, meta: &TenantMeta, budget: TimeoutBudget) -> Result<Tso> {
    let tenant_id = meta.tenant_id;
    let main_key = tenant_key(tenant_id);
    let name_key = tenant_name_key(meta.name.as_str());
    let name_value = tenant_id.get().to_be_bytes();
    let start_ts = self.backend.tso().await?;
    let previous = self
      .get_one(&main_key, start_ts, budget)
      .await?
      .map(|raw| TenantMetaRow::decode(&raw))
      .transpose()?;
    let row = TenantMetaRow {
      meta: meta.clone(),
      commit_ts: Tso::ZERO,
    };
    let main_assertion = if previous.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let mut mutation_li = vec![
      MutationEntry::lock(&main_key),
      MutationEntry::put(&main_key, &row.encode()?).with_assertion(main_assertion),
    ];
    let renamed = previous
      .as_ref()
      .is_some_and(|old| old.meta.name.as_str() != meta.name.as_str());
    if renamed && let Some(old) = previous.as_ref() {
      mutation_li.push(
        MutationEntry::delete(&tenant_name_key(old.meta.name.as_str()))
          .with_assertion(Assertion::Exist),
      );
    }
    let name_owner = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?;
    if name_owner != Some(tenant_id.get()) {
      // `Assertion::NotExist` makes a name already owned by another tenant fail
      // the commit instead of silently leaving this tenant without an index.
      mutation_li
        .push(MutationEntry::put(&name_key, &name_value).with_assertion(Assertion::NotExist));
    }
    let commit_ts = self
      .mutate(start_ts, mutation_li, &main_key, budget)
      .await?;
    Ok(Tso::new(commit_ts))
  }

  /// Inserts one tenant primary row and its routing-name index only when the
  /// tenant does not exist yet.
  ///
  /// Both rows are read at one snapshot, so a sibling bootstrap that already
  /// created the tenant is returned untouched instead of being overwritten.
  /// Both writes carry `Assertion::NotExist`, so a concurrent claim on either
  /// row fails the commit instead of replacing an operator policy
  /// (`timeout_ceiling`, `max_conn`, `require_tls`, `enabled_engine_set`).
  /// Child allocation, role, ACL and binding prefixes are never scanned.
  pub async fn ensure_tenant(
    &self,
    meta: &TenantMeta,
    budget: TimeoutBudget,
  ) -> Result<TenantMeta> {
    let tenant_id = meta.tenant_id;
    let main_key = tenant_key(tenant_id);
    let name_key = tenant_name_key(meta.name.as_str());
    let start_ts = self.backend.tso().await?;
    let main_raw = self.get_one(&main_key, start_ts, budget).await?;
    let name_owner = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?;
    if let Some(raw) = main_raw {
      let row = TenantMetaRow::decode(&raw)?;
      if row.meta.tenant_id != tenant_id {
        return Err(Error::CorruptKey);
      }
      if let Some(owner) = name_owner
        && owner != tenant_id.get()
      {
        return Err(Error::TenantNameTaken {
          name: meta.name.to_string(),
          owner_id: TenantId::new(owner),
        });
      }
      return Ok(row.meta);
    }
    if let Some(owner) = name_owner {
      return Err(Error::TenantNameTaken {
        name: meta.name.to_string(),
        owner_id: TenantId::new(owner),
      });
    }
    let row = TenantMetaRow {
      meta: meta.clone(),
      commit_ts: Tso::ZERO,
    };
    let mutation_li = vec![
      MutationEntry::put(&main_key, &row.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(&name_key, &tenant_id.get().to_be_bytes())
        .with_assertion(Assertion::NotExist),
    ];
    self
      .mutate(start_ts, mutation_li, &main_key, budget)
      .await?;
    Ok(meta.clone())
  }

  /// Loads one tenant descriptor.
  pub async fn get_tenant(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantMeta>> {
    let read_ts = self.backend.tso().await?;
    self
      .get_one(&tenant_key(tenant_id), read_ts, budget)
      .await?
      .map(|raw| TenantMetaRow::decode(&raw).map(|row| row.meta))
      .transpose()
  }

  /// Lists every tenant primary row, skipping the name index rows.
  pub async fn list_tenant_li(&self, budget: TimeoutBudget) -> Result<Vec<TenantMeta>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self.scan_prefix(tenant_prefix(), read_ts, budget).await?;
    let mut tenant_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      if parse_tenant_key(&key).is_none() {
        continue;
      }
      tenant_li.push(TenantMetaRow::decode(&raw)?.meta);
    }
    Ok(tenant_li)
  }

  /// Inserts one engine allocation only when the row does not exist yet.
  ///
  /// Existing allocations are never overwritten, so seeding a tenant can add
  /// the default PostgreSQL allocation without disturbing an operator-assigned
  /// keyspace or quota.
  pub async fn ensure_allocation(
    &self,
    allocation: &EngineAllocation,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let key = engine_alloc_key(allocation.tenant_id, allocation.engine);
    let start_ts = self.backend.tso().await?;
    if self.get_one(&key, start_ts, budget).await?.is_some() {
      return Ok(None);
    }
    let mutation =
      MutationEntry::put(&key, &allocation.encode()?).with_assertion(Assertion::NotExist);
    let commit_ts = self.mutate(start_ts, vec![mutation], &key, budget).await?;
    Ok(Some(Tso::new(commit_ts)))
  }

  /// Allocate a stable ID for a legacy login or link it to an existing login of this tenant.
  /// Never resolve an owner by name, and never reassign an already bound login.
  /// Publish the returned commit timestamp to invalidate cached login snapshots.
  /// An idempotent retry returns no commit timestamp.
  pub async fn bind_user(
    &self,
    tenant: TenantId,
    login: (EngineKind, RoleId),
    source: Option<(EngineKind, RoleId)>,
    budget: TimeoutBudget,
  ) -> Result<(UserId, Option<Tso>)> {
    let start = self.backend.tso().await?;
    let tenant_row = tenant_key(tenant);
    if self.get_one(&tenant_row, start, budget).await?.is_none() {
      return Err(Error::UnknownTenant);
    }
    let key = tenant_role_key(tenant, login.0, login.1);
    let mut target = self.login_at(tenant, login, start, budget).await?;
    let mut mutation_li = vec![MutationEntry::lock(&tenant_row).with_assertion(Assertion::Exist)];
    let owner = if let Some(other) = source {
      let source_role = self.login_at(tenant, other, start, budget).await?;
      if other != login {
        let source_key = tenant_role_key(tenant, other.0, other.1);
        mutation_li.push(MutationEntry::lock(&source_key).with_assertion(Assertion::Exist));
      }
      source_role.user_id.ok_or(Error::RoleNotAuthorized)?
    } else {
      target.user_id.unwrap_or(UserId::new(start))
    };
    if let Some(existing) = target.user_id {
      return (existing == owner)
        .then_some((existing, None))
        .ok_or(Error::RoleNotAuthorized);
    }
    target.user_id = Some(owner);
    mutation_li.push(MutationEntry::put(&key, &target.encode()?).with_assertion(Assertion::Exist));
    let commit = self.mutate(start, mutation_li, &key, budget).await?;
    Ok((owner, Some(Tso::new(commit))))
  }

  async fn login_at(
    &self,
    tenant: TenantId,
    login: (EngineKind, RoleId),
    start: u64,
    budget: TimeoutBudget,
  ) -> Result<TenantRole> {
    let (engine, role_id) = login;
    let key = tenant_role_key(tenant, engine, role_id);
    let raw = self
      .get_one(&key, start, budget)
      .await?
      .ok_or(Error::RoleNotFound {
        tenant_id: tenant,
        role_id,
      })?;
    let role = TenantRole::decode(&raw)?;
    if role.tenant_id != tenant || role.engine != engine || role.role_id != role_id {
      return Err(Error::CorruptValue);
    }
    if !role.can_login {
      return Err(Error::RoleNotAuthorized);
    }
    Ok(role)
  }

  /// Creates one role primary row and its name index atomically.
  pub async fn create_role(&self, role: &TenantRole, budget: TimeoutBudget) -> Result<Tso> {
    if role.user_id.is_some() {
      return Err(Error::RoleNotAuthorized);
    }
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(role.tenant_id);
    let Some(tenant) = self
      .read_tenant_at(role.tenant_id, start_ts, budget)
      .await?
    else {
      return Err(Error::UnknownTenant);
    };
    validate_role_limit(role, Some(&tenant))?;
    let role_row_key = tenant_role_key(role.tenant_id, role.engine, role.role_id);
    let name_key = tenant_role_name_key(role.tenant_id, role.engine, role.name.as_str());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key).with_assertion(Assertion::Exist),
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
  pub async fn alter_role(&self, role: &TenantRole, budget: TimeoutBudget) -> Result<Tso> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = tenant_role_key(role.tenant_id, role.engine, role.role_id);
    let Some(old) = self
      .get_one(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantRole::decode(&raw))
      .transpose()?
    else {
      return Err(Error::RoleNotFound {
        tenant_id: role.tenant_id,
        role_id: role.role_id,
      });
    };
    let tenant_row_key = tenant_key(role.tenant_id);
    let Some(tenant) = self
      .read_tenant_at(role.tenant_id, start_ts, budget)
      .await?
    else {
      return Err(Error::UnknownTenant);
    };
    if old.user_id != role.user_id {
      return Err(Error::RoleNotAuthorized);
    }
    validate_role_limit(role, Some(&tenant))?;
    let mut mutation_li = vec![
      MutationEntry::lock(&tenant_row_key).with_assertion(Assertion::Exist),
      MutationEntry::put(&role_row_key, &role.encode()?).with_assertion(Assertion::Exist),
    ];
    if old.name.as_str() != role.name.as_str() {
      let old_name_key = tenant_role_name_key(role.tenant_id, role.engine, old.name.as_str());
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
          &tenant_role_name_key(role.tenant_id, role.engine, role.name.as_str()),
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
  /// full-tenant membership scan.
  pub async fn drop_role(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = tenant_role_key(tenant_id, engine, role_id);
    let Some(role) = self
      .get_one(&role_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantRole::decode(&raw))
      .transpose()?
    else {
      return Ok(Tso::ZERO);
    };
    let name_key = tenant_role_name_key(tenant_id, engine, role.name.as_str());
    let owns_name = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?
      == Some(role_id.get());
    let mut mutation_li = vec![MutationEntry::delete(&role_row_key)];
    if owns_name {
      mutation_li.push(MutationEntry::delete(&name_key));
    }
    let mut edge_key = HashSet::with_capacity(16);
    for prefix in [
      tenant_role_member_prefix(tenant_id, engine, role_id),
      tenant_role_member_rev_prefix(tenant_id, engine, role_id),
    ] {
      let pair_li = self.scan_prefix(prefix, start_ts, budget).await?;
      for (key, _) in pair_li {
        // Both directions must go: deleting only the scanned side would leave
        // the paired index row pointing at a role that no longer exists.
        let Some((key_tenant, key_engine, granted, member, _)) = parse_role_member_key(&key) else {
          return Err(Error::CorruptKey);
        };
        if key_tenant != tenant_id || key_engine != engine {
          return Err(Error::CorruptKey);
        }
        edge_key.insert(key);
        edge_key.insert(tenant_role_member_key(tenant_id, engine, granted, member));
        edge_key.insert(tenant_role_member_rev_key(
          tenant_id, engine, member, granted,
        ));
      }
    }
    for key in edge_key {
      mutation_li.push(MutationEntry::delete(&key));
    }
    let commit_ts = self
      .mutate(start_ts, mutation_li, &role_row_key, budget)
      .await?;
    Ok(Tso::new(commit_ts))
  }

  /// Loads one role by identifier.
  pub async fn get_role(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantRole>> {
    let read_ts = self.backend.tso().await?;
    self
      .get_one(
        &tenant_role_key(tenant_id, engine, role_id),
        read_ts,
        budget,
      )
      .await?
      .map(|raw| TenantRole::decode(&raw))
      .transpose()
  }

  /// Resolves one role name through the unique name index at one snapshot.
  pub async fn get_role_by_name(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantRole>> {
    let read_ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(
        &tenant_role_name_key(tenant_id, engine, name),
        read_ts,
        budget,
      )
      .await?
    else {
      return Ok(None);
    };
    let role_id = RoleId::new(decode_u64_be(&raw)?);
    self
      .get_one(
        &tenant_role_key(tenant_id, engine, role_id),
        read_ts,
        budget,
      )
      .await?
      .map(|raw| TenantRole::decode(&raw))
      .transpose()
  }

  /// Lists every primary role row of one tenant across all engines.
  ///
  /// Only the primary-row prefix is scanned, so name indexes and membership
  /// edges never reach the decoder.
  pub async fn list_role_li(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Vec<TenantRole>> {
    let read_ts = self.backend.tso().await?;
    let mut role_li = Vec::new();
    for engine in EngineKind::ALL {
      let pair_li = self
        .scan_prefix(tenant_role_main_prefix(tenant_id, engine), read_ts, budget)
        .await?;
      for (_, raw) in pair_li {
        role_li.push(TenantRole::decode(&raw)?);
      }
    }
    Ok(role_li)
  }

  /// Grants `member.role_id` to `member.member_id` with both edges atomically.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<Tso> {
    let start_ts = self.backend.tso().await?;
    let role_key = tenant_role_key(member.tenant_id, member.engine, member.role_id);
    let member_key = tenant_role_key(member.tenant_id, member.engine, member.member_id);
    if self.get_one(&role_key, start_ts, budget).await?.is_none() {
      return Err(Error::RoleNotFound {
        tenant_id: member.tenant_id,
        role_id: member.role_id,
      });
    }
    if self.get_one(&member_key, start_ts, budget).await?.is_none() {
      return Err(Error::RoleNotFound {
        tenant_id: member.tenant_id,
        role_id: member.member_id,
      });
    }
    if self.creates_cycle(member, start_ts, budget).await? {
      return Err(Error::InvalidRole {
        reason: "role membership cycle",
      });
    }
    let forward = tenant_role_member_key(
      member.tenant_id,
      member.engine,
      member.role_id,
      member.member_id,
    );
    let reverse = tenant_role_member_rev_key(
      member.tenant_id,
      member.engine,
      member.member_id,
      member.role_id,
    );
    let mutation_li = vec![
      MutationEntry::lock(&role_key),
      MutationEntry::lock(&member_key),
      MutationEntry::put(&forward, &member.encode_flag()),
      MutationEntry::put(&reverse, &[]),
    ];
    let commit_ts = self.mutate(start_ts, mutation_li, &forward, budget).await?;
    Ok(Tso::new(commit_ts))
  }

  /// Revokes one membership edge and both of its index directions.
  pub async fn revoke_role_member(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
    member_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let forward = tenant_role_member_key(tenant_id, engine, role_id, member_id);
    let reverse = tenant_role_member_rev_key(tenant_id, engine, member_id, role_id);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![
      MutationEntry::delete(&forward),
      MutationEntry::delete(&reverse),
    ];
    let commit_ts = self.mutate(start_ts, mutation_li, &forward, budget).await?;
    Ok(Tso::new(commit_ts))
  }

  /// Lists every membership edge of one tenant.
  pub async fn list_role_member_li(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Vec<RoleMember>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_prefix(tenant_role_member_tenant_prefix(tenant_id), read_ts, budget)
      .await?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_tenant, engine, role_id, member_id, rev)) = parse_role_member_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_tenant != tenant_id || rev {
        return Err(Error::CorruptKey);
      }
      member_li.push(RoleMember::decode_flag(
        key_tenant, engine, role_id, member_id, &raw,
      )?);
    }
    Ok(member_li)
  }

  /// Reads one tenant row at an existing snapshot.
  async fn read_tenant_at(
    &self,
    tenant_id: TenantId,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantMeta>> {
    self
      .get_one(&tenant_key(tenant_id), read_ts, budget)
      .await?
      .map(|raw| TenantMetaRow::decode(&raw).map(|row| row.meta))
      .transpose()
  }

  /// Walks the forward edges of `member_id` to reject a cycle.
  async fn creates_cycle(
    &self,
    member: &RoleMember,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if member.role_id == member.member_id {
      return Ok(true);
    }
    let mut visited = HashSet::with_capacity(16);
    let mut pending = vec![member.member_id];
    while let Some(current) = pending.pop() {
      if !visited.insert(current) {
        continue;
      }
      let prefix = tenant_role_member_prefix(member.tenant_id, member.engine, current);
      let mut begin = prefix.clone();
      let end = PrefixRange::new(&prefix)
        .end()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      loop {
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: begin.clone(),
            end: end.clone(),
            limit: MEMBER_SCAN_LIMIT,
            ts: read_ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: REQUEST_SOURCE.into(),
            budget,
            now: Instant::now(),
          })
          .await?;
        let cnt = pair_li.len();
        for (key, _) in &pair_li {
          let Some((_, _, _, granted, rev)) = parse_role_member_key(key) else {
            return Err(Error::CorruptKey);
          };
          if rev {
            continue;
          }
          if granted == member.role_id {
            return Ok(true);
          }
          pending.push(granted);
        }
        let Some((last, _)) = pair_li.last() else {
          break;
        };
        begin = next_key(last);
        if cnt < MEMBER_SCAN_LIMIT as usize {
          break;
        }
      }
    }
    Ok(false)
  }

  /// Maps a create-role conflict to the exact role diagnostic.
  async fn map_create_role_conflict(
    &self,
    error: Error,
    role: &TenantRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let Error::Kv(kv) = error else {
      return Err(error);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self
      .get_role_by_name(role.tenant_id, role.engine, role.name.as_str(), budget)
      .await?
      .is_some()
      || self
        .get_role(role.tenant_id, role.engine, role.role_id, budget)
        .await?
        .is_some()
    {
      return Err(Error::RoleExists {
        tenant_id: role.tenant_id,
        name: role.name.to_string(),
      });
    }
    Err(Error::Kv(kv))
  }

  /// Maps an alter-role conflict to the exact role diagnostic.
  async fn map_alter_role_conflict(
    &self,
    error: Error,
    role: &TenantRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let Error::Kv(kv) = error else {
      return Err(error);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self
      .get_role(role.tenant_id, role.engine, role.role_id, budget)
      .await?
      .is_none()
    {
      return Err(Error::RoleNotFound {
        tenant_id: role.tenant_id,
        role_id: role.role_id,
      });
    }
    match self
      .get_role_by_name(role.tenant_id, role.engine, role.name.as_str(), budget)
      .await?
    {
      Some(other) if other.role_id != role.role_id => Err(Error::RoleExists {
        tenant_id: role.tenant_id,
        name: role.name.to_string(),
      }),
      _ => Err(Error::Kv(kv)),
    }
  }
}

/// Rejects a role whose limits are wider than its tenant policy.
fn validate_role_limit(role: &TenantRole, tenant: Option<&TenantMeta>) -> Result<()> {
  let ceiling = tenant.map_or(TimeoutCeiling::default(), |meta| meta.timeout_ceiling);
  role
    .timeout_ceiling
    .validate_child(ceiling)
    .map_err(|kind| Error::LimitExceedsTenant {
      kind,
      requested_ms: role.timeout_ceiling.limit(kind),
      tenant_max_ms: ceiling.limit(kind),
    })?;
  if role.conn_limit < -1 {
    return Err(Error::InvalidRole {
      reason: "role connection limit must be -1 or non-negative",
    });
  }
  let requested = if role.conn_limit == -1 {
    0
  } else {
    role.conn_limit.unsigned_abs()
  };
  let tenant_max = tenant.map_or(0, |meta| meta.max_conn);
  if tenant_max > 0 && requested > tenant_max {
    return Err(Error::ConnLimitExceedsTenant {
      requested,
      tenant_max,
    });
  }
  Ok(())
}
