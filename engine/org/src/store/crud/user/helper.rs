//! User validation, role effective-scope helpers and bounded page queries.

use anydb_base::{RoleScope, tso_physical_ms};

use super::{*, super::role::parse_role_user_index_key};
use crate::{
  key::{
    grant_db_prefix, grant_org_prefix, grant_user_prefix, org_role_main_prefix, parse_binding_key,
    parse_grant_key, parse_grant_rev_key, parse_role_key, platform_binding_prefix,
  },
  model::{DbGrant, PlatformRoleBinding},
};

/// Largest user display name accepted by the directory.
const USER_NAME_MAX_BYTE: usize = 128;

pub(crate) fn role_holds_admin(role: &OrgRole, meta: &OrgMeta, now_us: u64) -> bool {
  // `conn_limit = 0` denies new logins but does not remove the role's admin
  // capability; PostgreSQL allows setting the last administrator to zero
  // without deleting the role or downgrading its scope.
  !meta.suspended
    && meta.enabled_engine_set.contains(role.engine)
    && role.can_login
    && role.valid_until_us.is_none_or(|until| until > now_us)
}

pub(super) fn validate_user_name(name: &str) -> Result<()> {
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

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  pub(in crate::store::crud) async fn list_roles_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<OrgRole>> {
    let ((pg, maria), (oracle, valkey)) = hio::try_join(
      hio::try_join(
        self.scan_all_txn(txn, org_role_main_prefix(org_id, EngineKind::Pg), budget),
        self.scan_all_txn(
          txn,
          org_role_main_prefix(org_id, EngineKind::MariaDb),
          budget,
        ),
      ),
      hio::try_join(
        self.scan_all_txn(txn, org_role_main_prefix(org_id, EngineKind::Oracle), budget),
        self.scan_all_txn(txn, org_role_main_prefix(org_id, EngineKind::Valkey), budget),
      ),
    )
    .await?;
    let total = pg.len() + maria.len() + oracle.len() + valkey.len();
    let mut role_li = Vec::with_capacity(total);
    for pair_li in [pg, maria, oracle, valkey] {
      for (_, raw) in pair_li {
        role_li.push(OrgRole::decode(&raw)?);
      }
    }
    Ok(role_li)
  }

  pub(super) async fn list_users_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserRecord>> {
    let pair_li = self.scan_all_txn(txn, user_org_prefix(org_id), budget).await?;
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

  async fn list_bindings_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<PlatformRoleBinding>> {
    let pair_li = self
      .scan_all_txn(txn, platform_binding_prefix(org_id), budget)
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

  /// Returns the enabled platform binding scope of one role, when present.
  async fn role_binding_scope_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Option<RoleScope>> {
    let Some(raw) = self
      .get_one_txn(txn, &platform_binding_key(org_id, engine, role_id), budget)
      .await?
    else {
      return Ok(None);
    };
    let binding = PlatformRoleBinding::decode(&raw)?;
    if binding.org_id != org_id || binding.engine != engine || binding.role_id != role_id {
      return Err(Error::CorruptKey);
    }
    Ok(binding.enabled.then_some(binding.scope))
  }

  /// Whether one role's owner user still exists and is enabled.
  async fn role_owner_active_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(raw) = self
      .get_one_txn(txn, &user_key(org_id, user_id), budget)
      .await?
    else {
      return Ok(false);
    };
    let user = UserRecord::decode(&raw)?;
    if user.org_id != org_id || user.user_id != user_id {
      return Err(Error::CorruptKey);
    }
    Ok(!user.disabled)
  }

  /// Whether one role carries admin capability including binding and owner.
  async fn role_is_admin_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let now_us = txn.start_ts().physical_ms.saturating_mul(1_000);
    if !role_holds_admin(role, meta, now_us) {
      return Ok(false);
    }
    let effective = self
      .role_binding_scope_txn(txn, role.org_id, role.engine, role.role_id, budget)
      .await?
      .map_or(role.scope, |scope| scope.min(role.scope));
    if effective > RoleScope::OrgAdmin {
      return Ok(false);
    }
    match role.user_id {
      None => Ok(true),
      Some(user_id) => {
        self
          .role_owner_active_txn(txn, role.org_id, user_id, budget)
          .await
      }
    }
  }

  /// Whether one admin-capable role ignores its owner activity.
  async fn role_is_admin_capable_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let now_us = txn.start_ts().physical_ms.saturating_mul(1_000);
    if !role_holds_admin(role, meta, now_us) {
      return Ok(false);
    }
    let effective = self
      .role_binding_scope_txn(txn, role.org_id, role.engine, role.role_id, budget)
      .await?
      .map_or(role.scope, |scope| scope.min(role.scope));
    Ok(effective <= RoleScope::OrgAdmin)
  }

  /// Scans primary role rows and stops at the first active admin survivor.
  async fn has_other_admin_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    skip_role: Option<(EngineKind, RoleId)>,
    skip_user: Option<UserId>,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let org_id = meta.org_id;
    for engine in EngineKind::ALL {
      let prefix = org_role_main_prefix(org_id, engine);
      let end = PrefixRange::new(&prefix)
        .end()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      let mut cursor = prefix;
      loop {
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(cursor.clone(), end.clone(), 64);
        let pair_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        let Some(last) = pair_li.last() else {
          break;
        };
        let full = pair_li.len() == 64;
        cursor = next_key(&last.key);
        for pair in pair_li {
          let Some((key_org, key_engine, role_id)) = parse_role_key(&pair.key) else {
            return Err(Error::CorruptKey);
          };
          if key_org != org_id || key_engine != engine {
            return Err(Error::CorruptKey);
          }
          if skip_role == Some((engine, role_id)) {
            continue;
          }
          let role = OrgRole::decode(&pair.val)?;
          if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          if skip_user.is_some_and(|user| role.user_id == Some(user)) {
            continue;
          }
          if self.role_is_admin_txn(txn, meta, &role, budget).await? {
            return Ok(true);
          }
        }
        if !full {
          break;
        }
      }
    }
    Ok(false)
  }

  /// Rejects an alter or drop that would leave the org without any active admin.
  ///
  /// A non-admin target returns after one point read of its platform binding, so
  /// ordinary role changes never scan the org role directory.
  pub(in crate::store::crud) async fn ensure_admin_role_remains_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    target: &OrgRole,
    replacement: Option<&OrgRole>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.role_is_admin_txn(txn, meta, target, budget).await? {
      return Ok(());
    }
    if let Some(replacement) = replacement
      && self
        .role_is_admin_txn(txn, meta, replacement, budget)
        .await?
    {
      return Ok(());
    }
    if self
      .has_other_admin_txn(
        txn,
        meta,
        Some((target.engine, target.role_id)),
        None,
        budget,
      )
      .await?
    {
      return Ok(());
    }
    Err(Error::LastAdmin)
  }

  /// Rejects disabling one user when it owns or leaves no active admin.
  pub(super) async fn ensure_admin_remains_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    disabling: UserId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let org_id = meta.org_id;
    // The reverse (user, role) index limits the owning-role check to this user.
    let role_row_li = self
      .scan_all_txn(txn, role_user_index_prefix(org_id, disabling), budget)
      .await?;
    let mut owns_admin = false;
    for (key, _) in role_row_li {
      let Some((key_org, key_user, engine, role_id)) = parse_role_user_index_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_user != disabling {
        return Err(Error::CorruptKey);
      }
      let Some(raw) = self
        .get_one_txn(txn, &org_role_key(org_id, engine, role_id), budget)
        .await?
      else {
        continue;
      };
      let role = OrgRole::decode(&raw)?;
      if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
        return Err(Error::CorruptKey);
      }
      if self
        .role_is_admin_capable_txn(txn, meta, &role, budget)
        .await?
      {
        owns_admin = true;
        break;
      }
    }
    if !owns_admin {
      return Ok(());
    }
    if self
      .has_other_admin_txn(txn, meta, None, Some(disabling), budget)
      .await?
    {
      return Ok(());
    }
    Err(Error::LastAdmin)
  }

  /// Lists database ids granted to one user, ordered and deduplicated.
  pub async fn list_user_grant_li(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Vec<DatabaseId>> {
    let txn = self.begin_txn(budget).await?;
    let pair_li = self
      .scan_all_txn(&txn, grant_user_prefix(org_id, user_id), budget)
      .await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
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
    let txn = self.begin_txn(budget).await?;
    let res = self.list_bindings_txn(&txn, org_id, budget).await;
    let _ = txn.rollback().await;
    res
  }

  /// Lists every database grant of one org ordered by database and user id.
  pub async fn list_grant_li(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Vec<DbGrant>> {
    let txn = self.begin_txn(budget).await?;
    let pair_li = self
      .scan_all_txn(&txn, grant_org_prefix(org_id), budget)
      .await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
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
    let txn = self.begin_txn(budget).await?;
    let pair_li = self
      .scan_all_txn(&txn, grant_db_prefix(org_id, db_id), budget)
      .await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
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

  /// Loads one cursor page of user ids granted access to `db_id`.
  pub async fn db_grant_page(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    after: Option<UserId>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Vec<UserId>, bool)> {
    let limit = usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
    let prefix = grant_db_prefix(org_id, db_id);
    let begin = after.map_or_else(
      || prefix.clone(),
      |uid| next_key(&grant_key(org_id, db_id, uid)),
    );
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((Vec::new(), false));
    }
    let deadline = budget_deadline(budget)?;
    let range = KeyRange::forward(begin, end, limit.saturating_add(1));
    let pair_li = self
      .backend
      .scan(&range, None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let has_more = pair_li.len() > limit;
    let mut user_li = Vec::with_capacity(limit.min(pair_li.len()));
    for pair in pair_li.into_iter().take(limit) {
      let Some((key_org, key_db, user_id)) = parse_grant_key(&pair.key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_db != db_id || !pair.val.is_empty() {
        return Err(Error::CorruptKey);
      }
      user_li.push(user_id);
    }
    Ok((user_li, has_more))
  }

  /// Loads one cursor page of database ids granted to `user_id`.
  pub async fn user_grant_page(
    &self,
    org_id: OrgId,
    user_id: UserId,
    after: Option<DatabaseId>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Vec<DatabaseId>, bool)> {
    let limit = usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
    let prefix = grant_user_prefix(org_id, user_id);
    let begin = after.map_or_else(
      || prefix.clone(),
      |db_id| next_key(&grant_rev_key(org_id, user_id, db_id)),
    );
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((Vec::new(), false));
    }
    let deadline = budget_deadline(budget)?;
    let range = KeyRange::forward(begin, end, limit.saturating_add(1));
    let pair_li = self
      .backend
      .scan(&range, None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let has_more = pair_li.len() > limit;
    let mut db_li = Vec::with_capacity(limit.min(pair_li.len()));
    for pair in pair_li.into_iter().take(limit) {
      let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&pair.key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_user != user_id || !pair.val.is_empty() {
        return Err(Error::CorruptKey);
      }
      db_li.push(db_id);
    }
    Ok((db_li, has_more))
  }

  /// Fetches a batch of users, the org metadata and roles from one snapshot.
  pub async fn user_view_ctx(
    &self,
    org_id: OrgId,
    user_id_li: &[UserId],
    budget: TimeoutBudget,
  ) -> Result<(Option<OrgMeta>, Vec<UserRecord>, Vec<OrgRole>, u64)> {
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let now_us = tso_physical_ms(ts).saturating_mul(1_000);
      let mut key_li = Vec::with_capacity(1 + user_id_li.len());
      key_li.push(org_key(org_id));
      for &user_id in user_id_li {
        key_li.push(user_key(org_id, user_id));
      }
      let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      let (raw_li, role_li) = hio::try_join(
        self.get_many_txn(&txn, &key_refs, budget),
        self.list_roles_txn(&txn, org_id, budget),
      )
      .await?;
      let mut iter = raw_li.into_iter();
      let meta = match iter.next().flatten() {
        Some(raw) => {
          let meta = OrgMetaRow::decode(&raw)?.meta;
          if meta.org_id != org_id {
            return Err(Error::CorruptKey);
          }
          Some(meta)
        }
        None => None,
      };
      let mut user_li = Vec::with_capacity(user_id_li.len());
      for (&user_id, raw) in user_id_li.iter().zip(iter) {
        let Some(raw) = raw else {
          continue;
        };
        let user = UserRecord::decode(&raw)?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptValue);
        }
        user_li.push(user);
      }
      Ok((meta, user_li, role_li, now_us))
    }
    .await;
    let _ = txn.rollback().await;
    res
  }
}
