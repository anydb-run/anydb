use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, Tso, UserId,
  cas_backoff_wait, tso_physical_ms,
};
use anydb_catalog::is_cas_conflict;
use anydb_kv::MutationEntry;
use anydb_kv_proto::kvrpcpb::Assertion;

use super::*;
use crate::{
  error::{Error, Result},
  key::{
    db_resource_key, decode_u64_be, grant_db_prefix, grant_key, grant_org_prefix, grant_rev_key,
    grant_user_prefix, org_rbac_fence_key, org_role_key, org_role_main_prefix, org_role_prefix,
    parse_binding_key, parse_grant_key, parse_grant_rev_key, parse_role_key, parse_user_key,
    platform_binding_prefix, user_key, user_name_key, user_org_index_key, user_org_prefix,
  },
  model::{DbGrant, DbResource, OrgMeta, OrgRole, PlatformRoleBinding, UserRecord},
  tikv::MAX_CAS_ROUND,
};

/// Largest user display name accepted by the directory.
const USER_NAME_MAX_BYTE: usize = 128;

async fn retry_cas(attempt: &mut u32, err: Error, budget: TimeoutBudget) -> Result<()> {
  match err {
    Error::Kv(kv) if is_cas_conflict(&kv) && *attempt < MAX_CAS_ROUND => {
      cas_backoff_wait(*attempt, budget).await?;
      *attempt += 1;
      Ok(())
    }
    Error::Kv(kv) if is_cas_conflict(&kv) => Err(Error::Conflict { attempt: *attempt }),
    other => Err(other),
  }
}

fn role_live_at(role: &OrgRole, meta: &OrgMeta, now_us: u64) -> bool {
  !meta.suspended
    && meta.enabled_engine_set.contains(role.engine)
    && role.can_login
    && role.conn_limit != 0
    && role.valid_until_us.is_none_or(|until| until > now_us)
}

fn effective_scope(role: &OrgRole, binding_li: &[PlatformRoleBinding]) -> RoleScope {
  binding_li
    .iter()
    .find(|binding| {
      binding.enabled && binding.engine == role.engine && binding.role_id == role.role_id
    })
    .map_or(role.scope, |binding| binding.scope.min(role.scope))
}

fn validate_user_name(name: &str) -> Result<()> {
  if name.is_empty()
    || name.len() > USER_NAME_MAX_BYTE
    || name.trim() != name
    || name.contains('@')
    || name.chars().any(char::is_control)
  {
    return Err(Error::InvalidUser {
      reason: "invalid user name",
    });
  }
  Ok(())
}

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
  async fn list_roles_at(
    &self,
    org_id: OrgId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<OrgRole>> {
    let mut role_li = Vec::new();
    for engine in EngineKind::ALL {
      let pair_li = self
        .scan_prefix(org_role_main_prefix(org_id, engine), ts, budget)
        .await?;
      for (_, raw) in pair_li {
        role_li.push(OrgRole::decode(&raw)?);
      }
    }
    Ok(role_li)
  }

  async fn list_users_at(
    &self,
    org_id: OrgId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserRecord>> {
    let pair_li = self
      .scan_prefix(user_org_prefix(org_id), ts, budget)
      .await?;
    let mut user_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, user_id)) = parse_user_key(&key) else {
        return Err(Error::CorruptKey);
      };
      let user = UserRecord::decode(&raw)?;
      if key_org != org_id || user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptKey);
      }
      user_li.push(user);
    }
    user_li.sort_unstable_by_key(|user| user.user_id.get());
    Ok(user_li)
  }

  async fn list_bindings_at(
    &self,
    org_id: OrgId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<PlatformRoleBinding>> {
    let pair_li = self
      .scan_prefix(platform_binding_prefix(org_id), ts, budget)
      .await?;
    let mut binding_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, engine, role_id)) = parse_binding_key(&key) else {
        return Err(Error::CorruptKey);
      };
      let binding = PlatformRoleBinding::decode(&raw)?;
      if key_org != org_id
        || binding.org_id != org_id
        || binding.engine != engine
        || binding.role_id != role_id
      {
        return Err(Error::CorruptKey);
      }
      binding_li.push(binding);
    }
    Ok(binding_li)
  }

  /// Rejects an alter or drop that would leave the org without any active admin.
  ///
  /// `replacement` is the post-change role row for an alter and `None` for a
  /// drop, so a rename or credential rotation of the last admin stays allowed
  /// while a downgrade or deletion is refused.
  pub(super) async fn ensure_admin_role_remains(
    &self,
    meta: &OrgMeta,
    target: &OrgRole,
    replacement: Option<&OrgRole>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let org_id = target.org_id;
    let role_li = self.list_roles_at(org_id, ts, budget).await?;
    let user_li = self.list_users_at(org_id, ts, budget).await?;
    let binding_li = self.list_bindings_at(org_id, ts, budget).await?;
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    let is_admin = |role: &OrgRole| {
      role_live_at(role, meta, now_us)
        && effective_scope(role, &binding_li) <= RoleScope::OrgAdmin
        && match role.user_id {
          None => true,
          Some(owner) => user_li
            .iter()
            .any(|user| user.user_id == owner && !user.disabled),
        }
    };
    let is_target = |role: &OrgRole| {
      role.engine == target.engine && role.role_id == target.role_id
    };
    if !role_li.iter().any(|role| is_target(role) && is_admin(role)) {
      return Ok(());
    }
    if replacement.is_some_and(is_admin) {
      return Ok(());
    }
    if role_li
      .iter()
      .any(|role| !is_target(role) && is_admin(role))
    {
      return Ok(());
    }
    Err(Error::LastAdmin)
  }

  async fn ensure_admin_remains(
    &self,
    org_id: OrgId,
    meta: &OrgMeta,
    disabling: UserId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let role_li = self.list_roles_at(org_id, ts, budget).await?;
    let user_li = self.list_users_at(org_id, ts, budget).await?;
    let binding_li = self.list_bindings_at(org_id, ts, budget).await?;
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    let is_admin = |role: &OrgRole| {
      role_live_at(role, meta, now_us) && effective_scope(role, &binding_li) <= RoleScope::OrgAdmin
    };
    if !role_li
      .iter()
      .any(|role| role.user_id == Some(disabling) && is_admin(role))
    {
      return Ok(());
    }
    let survivor = role_li.iter().any(|role| {
      if !is_admin(role) {
        return false;
      }
      match role.user_id {
        None => true,
        Some(owner) if owner != disabling => {
          user_li.iter().any(|u| u.user_id == owner && !u.disabled)
        }
        Some(_) => false,
      }
    });
    if !survivor {
      return Err(Error::LastAdmin);
    }
    Ok(())
  }

  /// Creates one user master record and its organization-scoped name index.
  ///
  /// Replaying the same name and dedicated database returns the original
  /// record without a new commit; reusing the name with different attributes
  /// is an explicit conflict.
  pub async fn create_user(
    &self,
    org_id: OrgId,
    name: &str,
    dedicated_db_id: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> Result<(UserRecord, Option<Tso>)> {
    validate_user_name(name)?;
    if dedicated_db_id.is_some_and(|db_id| db_id.get() == 0) {
      return Err(Error::InvalidUser {
        reason: "dedicated database id must be positive",
      });
    }
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      self.active_org_at(org_id, start, budget).await?;
      let name_key = user_name_key(org_id, name);
      if let Some(raw) = self.get_one(&name_key, start, budget).await? {
        let user_id = UserId::new(decode_u64_be(&raw)?);
        let Some(raw) = self
          .get_one(&user_key(org_id, user_id), start, budget)
          .await?
        else {
          return Err(Error::CorruptKey);
        };
        let user = UserRecord::decode(&raw)?;
        if user.org_id == org_id
          && user.user_id == user_id
          && user.name.as_str() == name
          && user.dedicated_db_id == dedicated_db_id
        {
          return Ok((user, None));
        }
        return Err(Error::UserExists {
          org_id,
          name: name.to_owned(),
        });
      }
      let user_id = UserId::new(start);
      if user_id.get() == 0 {
        return Err(Error::Conflict { attempt });
      }
      let user = UserRecord {
        org_id,
        user_id,
        name: name.to_owned().into(),
        disabled: false,
        dedicated_db_id,
      };
      let key = user_key(org_id, user_id);
      let org_bytes = org_id.get().to_be_bytes();
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&key, &user.encode()?).with_assertion(Assertion::NotExist),
        MutationEntry::put(&user_org_index_key(user_id), &org_bytes)
          .with_assertion(Assertion::NotExist),
        MutationEntry::put(&name_key, &user_id.get().to_be_bytes())
          .with_assertion(Assertion::NotExist),
      ];
      match self.mutate(start, mutation_li, &key, budget).await {
        Ok(commit_ts) => return Ok((user, Some(Tso::new(commit_ts)))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Resolves the owning organization of `user_id` in O(1).
  pub async fn org_of_user(&self, user_id: UserId, budget: TimeoutBudget) -> Result<Option<OrgId>> {
    if user_id.get() == 0 {
      return Ok(None);
    }
    let ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(&user_org_index_key(user_id), ts, budget)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(OrgId::new(decode_u64_be(&raw)?)))
  }

  /// Loads one user record by identifier.
  pub async fn get_user(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<UserRecord>> {
    let ts = self.backend.tso().await?;
    let Some(raw) = self.get_one(&user_key(org_id, user_id), ts, budget).await? else {
      return Ok(None);
    };
    let user = UserRecord::decode(&raw)?;
    if user.org_id != org_id || user.user_id != user_id {
      return Err(Error::CorruptValue);
    }
    Ok(Some(user))
  }

  /// Resolves one user record through the unique organization name index.
  pub async fn get_user_by_name(
    &self,
    org_id: OrgId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<UserRecord>> {
    let ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(&user_name_key(org_id, name), ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let user_id = UserId::new(decode_u64_be(&raw)?);
    self.get_user(org_id, user_id, budget).await
  }

  /// Lists every user primary record of one org ordered by user id.
  pub async fn list_user_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserRecord>> {
    let read_ts = self.backend.tso().await?;
    self.list_users_at(org_id, read_ts, budget).await
  }

  /// Lists one cursor page of org users and the org's roles from one snapshot.
  ///
  /// The page scan advances strictly by the sorted `(org, user_id)` primary
  /// key, so both key reads and returned rows stay O(page_size) while the
  /// role list is decoded once for all users on the page.
  pub async fn user_page_with_role(
    &self,
    org_id: OrgId,
    after: Option<UserId>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Option<OrgMeta>, Vec<UserRecord>, Vec<OrgRole>, Option<UserId>)> {
    let limit = usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
    let ts = self.backend.tso().await?;
    let prefix = user_org_prefix(org_id);
    let begin = after.map_or_else(|| prefix.clone(), |uid| next_key(&user_key(org_id, uid)));
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((None, Vec::new(), Vec::new(), None));
    }
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit: u32::try_from(limit + 1).unwrap_or(u32::MAX),
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let has_more = pair_li.len() > limit;
    let mut user_li = Vec::with_capacity(limit.min(pair_li.len()));
    for (key, raw) in pair_li.into_iter().take(limit) {
      let Some((key_org, user_id)) = parse_user_key(&key) else {
        return Err(Error::CorruptKey);
      };
      let user = UserRecord::decode(&raw)?;
      if key_org != org_id || user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptKey);
      }
      user_li.push(user);
    }
    if user_li.is_empty() {
      return Ok((None, user_li, Vec::new(), None));
    }
    let meta = self.org_at(org_id, ts, budget).await?;
    let role_li = self.list_roles_at(org_id, ts, budget).await?;
    let next = if has_more {
      user_li.last().map(|user| user.user_id)
    } else {
      None
    };
    Ok((meta, user_li, role_li, next))
  }

  /// Binds one login role to an existing user of the same organization.
  ///
  /// The user id must come from the trusted directory; binding never infers an
  /// identity from a role name or role id. A replay binding the same pair is
  /// idempotent, while a different existing binding is a conflict.
  pub async fn bind_login(
    &self,
    org_id: OrgId,
    user_id: UserId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    if user_id.get() == 0 {
      return Err(Error::RoleNotAuthorized);
    }
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      let meta = self.active_org_at(org_id, start, budget).await?;
      meta.check_engine(engine)?;
      let Some(user_raw) = self
        .get_one(&user_key(org_id, user_id), start, budget)
        .await?
      else {
        return Err(Error::UserNotFound { org_id, user_id });
      };
      let user = UserRecord::decode(&user_raw)?;
      if user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      let role_key = org_role_key(org_id, engine, role_id);
      let Some(role_raw) = self.get_one(&role_key, start, budget).await? else {
        return Err(Error::RoleNotFound { org_id, role_id });
      };
      let mut role = OrgRole::decode(&role_raw)?;
      if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
        return Err(Error::CorruptValue);
      }
      if !role.can_login {
        return Err(Error::RoleNotAuthorized);
      }
      if let Some(existing) = role.user_id {
        return if existing == user_id {
          Ok(None)
        } else {
          Err(Error::BindConflict { org_id, role_id })
        };
      }
      role.user_id = Some(user_id);
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::lock(&user_key(org_id, user_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &start.to_be_bytes()),
        MutationEntry::put(&role_key, &role.encode()?).with_assertion(Assertion::Exist),
      ];
      match self.mutate(start, mutation_li, &role_key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Rotates the verifier of one login role without touching its identity.
  pub async fn rotate_credential(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    credential: AuthCredential,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      self.active_org_at(org_id, start, budget).await?;
      let role_key = org_role_key(org_id, engine, role_id);
      let Some(role_raw) = self.get_one(&role_key, start, budget).await? else {
        return Err(Error::RoleNotFound { org_id, role_id });
      };
      let mut role = OrgRole::decode(&role_raw)?;
      if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
        return Err(Error::CorruptValue);
      }
      if role.credential == credential {
        return Ok(None);
      }
      role.credential = credential.clone();
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&role_key, &role.encode()?).with_assertion(Assertion::Exist),
      ];
      match self.mutate(start, mutation_li, &role_key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Disables or restores one user while preserving at least one active admin.
  pub async fn set_user_disabled(
    &self,
    org_id: OrgId,
    user_id: UserId,
    disabled: bool,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      let meta = self.active_org_at(org_id, start, budget).await?;
      let key = user_key(org_id, user_id);
      let Some(raw) = self.get_one(&key, start, budget).await? else {
        return Err(Error::UserNotFound { org_id, user_id });
      };
      let mut user = UserRecord::decode(&raw)?;
      if user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      if user.disabled == disabled {
        return Ok(None);
      }
      if disabled {
        self
          .ensure_admin_remains(org_id, &meta, user_id, start, budget)
          .await?;
      }
      user.disabled = disabled;
      let fence_key = org_rbac_fence_key(org_id);
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&fence_key, &start.to_be_bytes()),
        MutationEntry::put(&key, &user.encode()?).with_assertion(Assertion::Exist),
      ];
      match self.mutate(start, mutation_li, &fence_key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Grants one user admission to one database inside the same organization.
  ///
  /// Forward and reverse index rows are written in one transaction.
  pub async fn grant_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    if db_id.get() == 0 || user_id.get() == 0 {
      return Err(Error::InvalidUser {
        reason: "database and user ids must be positive",
      });
    }
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      self.active_org_at(org_id, start, budget).await?;
      let user_raw = self
        .get_one(&user_key(org_id, user_id), start, budget)
        .await?
        .ok_or(Error::UserNotFound { org_id, user_id })?;
      let user = UserRecord::decode(&user_raw)?;
      if user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      let resource_key = db_resource_key(org_id, db_id);
      let resource_raw = self
        .get_one(&resource_key, start, budget)
        .await?
        .ok_or(Error::DatabaseNotFound { org_id, db_id })?;
      let resource = DbResource::decode(&resource_raw)?;
      if resource.org_id != org_id || resource.db_id != db_id {
        return Err(Error::CorruptValue);
      }
      if resource.is_retired() {
        return Err(Error::Retired);
      }
      let fwd_key = grant_key(org_id, db_id, user_id);
      let rev_key = grant_rev_key(org_id, user_id, db_id);
      if self.get_one(&fwd_key, start, budget).await?.is_some() {
        if self.get_one(&rev_key, start, budget).await?.is_none() {
          return Err(Error::CorruptKey);
        }
        return Ok(None);
      }
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::lock(&user_key(org_id, user_id)).with_assertion(Assertion::Exist),
        MutationEntry::lock(&resource_key).with_assertion(Assertion::Exist),
        MutationEntry::put(&fwd_key, &[]).with_assertion(Assertion::NotExist),
        MutationEntry::put(&rev_key, &[]).with_assertion(Assertion::NotExist),
      ];
      match self.mutate(start, mutation_li, &fwd_key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Revokes one database grant and both index directions in one transaction.
  pub async fn revoke_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    if db_id.get() == 0 || user_id.get() == 0 {
      return Err(Error::InvalidUser {
        reason: "database and user ids must be positive",
      });
    }
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      self.active_org_at(org_id, start, budget).await?;
      let fwd_key = grant_key(org_id, db_id, user_id);
      let rev_key = grant_rev_key(org_id, user_id, db_id);
      let has_fwd = self.get_one(&fwd_key, start, budget).await?.is_some();
      let has_rev = self.get_one(&rev_key, start, budget).await?.is_some();
      if !has_fwd && !has_rev {
        return Ok(None);
      }
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::delete(&fwd_key),
        MutationEntry::delete(&rev_key),
      ];
      match self.mutate(start, mutation_li, &fwd_key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Lists database ids granted to one user, ordered and deduplicated.
  pub async fn list_user_grant_li(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Vec<DatabaseId>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_prefix(grant_user_prefix(org_id, user_id), read_ts, budget)
      .await?;
    let mut db_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_user != user_id || !raw.is_empty() {
        return Err(Error::CorruptKey);
      }
      db_li.push(db_id);
    }
    db_li.sort_unstable();
    db_li.dedup();
    Ok(db_li)
  }

  /// Lists every platform-role binding of one org.
  pub async fn list_binding_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PlatformRoleBinding>> {
    let read_ts = self.backend.tso().await?;
    self.list_bindings_at(org_id, read_ts, budget).await
  }

  /// Lists every database grant of one org ordered by database and user id.
  pub async fn list_grant_li(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Vec<DbGrant>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_prefix(grant_org_prefix(org_id), read_ts, budget)
      .await?;
    let mut grant_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, db_id, user_id)) = parse_grant_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || !raw.is_empty() {
        return Err(Error::CorruptKey);
      }
      grant_li.push(DbGrant {
        org_id,
        db_id,
        user_id,
      });
    }
    grant_li.sort_unstable();
    grant_li.dedup();
    Ok(grant_li)
  }

  /// Lists users granted access to one database, ordered and deduplicated.
  pub async fn list_db_grant_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserId>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_prefix(grant_db_prefix(org_id, db_id), read_ts, budget)
      .await?;
    let mut user_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, key_db, user_id)) = parse_grant_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_db != db_id || !raw.is_empty() {
        return Err(Error::CorruptKey);
      }
      user_li.push(user_id);
    }
    user_li.sort_unstable_by_key(|id| id.get());
    user_li.dedup();
    Ok(user_li)
  }

  /// Deletes one user record after its owned resources have been transferred.
  ///
  /// Historical usage rows are intentionally untouched and the user id is
  /// never reused because ids are allocated from the control-plane TSO.
  pub async fn delete_user(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let mut attempt = 1;
    loop {
      let start = self.backend.tso().await?;
      self.active_org_at(org_id, start, budget).await?;
      let key = user_key(org_id, user_id);
      let Some(raw) = self.get_one(&key, start, budget).await? else {
        return Ok(None);
      };
      let user = UserRecord::decode(&raw)?;
      if user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      if user.dedicated_db_id.is_some() {
        return Err(Error::UserOwnsResource { org_id, user_id });
      }
      let mut mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &start.to_be_bytes()),
        MutationEntry::delete(&key),
        MutationEntry::delete(&user_org_index_key(user_id)),
      ];
      let name_key = user_name_key(org_id, user.name.as_str());
      if let Some(raw) = self.get_one(&name_key, start, budget).await?
        && decode_u64_be(&raw)? == user_id.get()
      {
        mutation_li.push(MutationEntry::delete(&name_key));
      }
      let role_pair = self
        .scan_prefix(org_role_prefix(org_id), start, budget)
        .await?;
      for (role_key, role_raw) in role_pair {
        let Some((..)) = parse_role_key(&role_key) else {
          continue;
        };
        let role = OrgRole::decode(&role_raw)?;
        if role.user_id == Some(user_id) {
          return Err(Error::UserOwnsResource { org_id, user_id });
        }
      }
      for (rev_key, _) in self
        .scan_prefix(grant_user_prefix(org_id, user_id), start, budget)
        .await?
      {
        let Some((_, _, db_id)) = parse_grant_rev_key(&rev_key) else {
          return Err(Error::CorruptKey);
        };
        mutation_li.push(MutationEntry::delete(&rev_key));
        mutation_li.push(MutationEntry::delete(&grant_key(org_id, db_id, user_id)));
      }
      match self.mutate(start, mutation_li, &key, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
