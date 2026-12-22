use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, Tso, UserId,
};
use anydb_catalog::CatalogMutation;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};

use super::*;
use crate::{
  error::{Error, Result, budget_deadline, map_kv_err},
  key::{
    db_resource_key, decode_u64_be, grant_key, grant_rev_key, org_rbac_fence_key, org_role_key,
    parse_user_key, user_key, user_name_key, user_org_index_key, user_org_prefix,
  },
  model::{DbResource, OrgMeta, OrgRole, UserRecord},
};

pub(super) mod helper;
use helper::validate_user_name;

use super::role::{role_user_index_key, role_user_index_prefix};

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {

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
      let txn = self.begin_txn(budget).await?;
      let start = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        self.active_org_txn(&txn, org_id, budget).await?;
        let name_key = user_name_key(org_id, name);
        if let Some(raw) = self.get_one_txn(&txn, &name_key, budget).await? {
          let user_id = UserId::new(decode_u64_be(&raw)?);
          let Some(raw) = self
            .get_one_txn(&txn, &user_key(org_id, user_id), budget)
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
            return Ok(Ok(user));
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
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&key, &user.encode()?).with_cond(WriteCond::IfAbsent),
          CatalogMutation::put(&user_org_index_key(user_id), &org_bytes)
            .with_cond(WriteCond::IfAbsent),
          CatalogMutation::put(&name_key, &user_id.get().to_be_bytes())
            .with_cond(WriteCond::IfAbsent),
        ];
        Ok(Err((user, mutation_li)))
      }
      .await;
      let (user, mutation_li) = match prepare {
        Ok(Ok(existing)) => {
          let _ = txn.rollback().await;
          return Ok((existing, None));
        }
        Ok(Err(write)) => write,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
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
    let Some(raw) = self
      .get_one(&user_org_index_key(user_id), budget)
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
    let Some(raw) = self.get_one(&user_key(org_id, user_id), budget).await? else {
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
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(raw) = self
        .get_one_txn(&txn, &user_name_key(org_id, name), budget)
        .await?
      else {
        return Ok(None);
      };
      let user_id = UserId::new(decode_u64_be(&raw)?);
      let Some(raw) = self
        .get_one_txn(&txn, &user_key(org_id, user_id), budget)
        .await?
      else {
        return Ok(None);
      };
      let user = UserRecord::decode(&raw)?;
      if user.org_id != org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      Ok(Some(user))
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Lists every user primary record of one org ordered by user id.
  pub async fn list_user_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserRecord>> {
    let txn = self.begin_txn(budget).await?;
    let res = self.list_users_txn(&txn, org_id, budget).await;
    let _ = txn.rollback().await;
    res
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
  ) -> Result<(
    Option<OrgMeta>,
    Vec<UserRecord>,
    Vec<OrgRole>,
    Option<UserId>,
  )> {
    let limit = usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
    let prefix = user_org_prefix(org_id);
    let begin = after.map_or_else(|| prefix.clone(), |uid| next_key(&user_key(org_id, uid)));
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((None, Vec::new(), Vec::new(), None));
    }
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let deadline = budget_deadline(budget)?;
      let range = KeyRange::forward(begin, end, limit.saturating_add(1));
      let pair_li = txn
        .scan(&range, deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let has_more = pair_li.len() > limit;
      let mut user_li = Vec::with_capacity(limit.min(pair_li.len()));
      for pair in pair_li.into_iter().take(limit) {
        let Some((key_org, user_id)) = parse_user_key(&pair.key) else {
          return Err(Error::CorruptKey);
        };
        let user = UserRecord::decode(&pair.val)?;
        if key_org != org_id || user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptKey);
        }
        user_li.push(user);
      }
      if user_li.is_empty() {
        return Ok((None, user_li, Vec::new(), None));
      }
      let meta = self.org_txn(&txn, org_id, budget).await?;
      let role_li = self.roles_for_users_txn(&txn, org_id, &user_li, budget).await?;
      let next = if has_more {
        user_li.last().map(|user| user.user_id)
      } else {
        None
      };
      Ok((meta, user_li, role_li, next))
    }
    .await;
    let _ = txn.rollback().await;
    res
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
      let txn = self.begin_txn(budget).await?;
      let start = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        let meta = self.active_org_txn(&txn, org_id, budget).await?;
        meta.check_engine(engine)?;
        let Some(user_raw) = self
          .get_one_txn(&txn, &user_key(org_id, user_id), budget)
          .await?
        else {
          return Err(Error::UserNotFound { org_id, user_id });
        };
        let user = UserRecord::decode(&user_raw)?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptValue);
        }
        let role_key = org_role_key(org_id, engine, role_id);
        let Some(role_raw) = self.get_one_txn(&txn, &role_key, budget).await? else {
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
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::lock(&user_key(org_id, user_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&org_rbac_fence_key(org_id), &start.to_be_bytes()),
          CatalogMutation::put(&role_key, &role.encode()?).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&role_user_index_key(org_id, user_id, engine, role_id), &[]),
        ];
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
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
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        self.active_org_txn(&txn, org_id, budget).await?;
        let role_key = org_role_key(org_id, engine, role_id);
        let Some(role_raw) = self.get_one_txn(&txn, &role_key, budget).await? else {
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
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&role_key, &role.encode()?).with_cond(WriteCond::IfPresent),
        ];
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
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
      let txn = self.begin_txn(budget).await?;
      let start = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        let meta = self.active_org_txn(&txn, org_id, budget).await?;
        let key = user_key(org_id, user_id);
        let Some(raw) = self.get_one_txn(&txn, &key, budget).await? else {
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
            .ensure_admin_remains_txn(&txn, &meta, user_id, budget)
            .await?;
        }
        user.disabled = disabled;
        let fence_key = org_rbac_fence_key(org_id);
        let mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&fence_key, &start.to_be_bytes()),
          CatalogMutation::put(&key, &user.encode()?).with_cond(WriteCond::IfPresent),
        ];
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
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
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        self.active_org_txn(&txn, org_id, budget).await?;
        let user_raw = self
          .get_one_txn(&txn, &user_key(org_id, user_id), budget)
          .await?
          .ok_or(Error::UserNotFound { org_id, user_id })?;
        let user = UserRecord::decode(&user_raw)?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptValue);
        }
        let resource_key = db_resource_key(org_id, db_id);
        let resource_raw = self
          .get_one_txn(&txn, &resource_key, budget)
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
        if self.get_one_txn(&txn, &fwd_key, budget).await?.is_some() {
          if self.get_one_txn(&txn, &rev_key, budget).await?.is_none() {
            return Err(Error::CorruptKey);
          }
          return Ok(None);
        }
        let mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::lock(&user_key(org_id, user_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::lock(&resource_key).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&fwd_key, &[]).with_cond(WriteCond::IfAbsent),
          CatalogMutation::put(&rev_key, &[]).with_cond(WriteCond::IfAbsent),
        ];
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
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
      let txn = self.begin_txn(budget).await?;
      let prepare = async {
        self.active_org_txn(&txn, org_id, budget).await?;
        let fwd_key = grant_key(org_id, db_id, user_id);
        let rev_key = grant_rev_key(org_id, user_id, db_id);
        let has_fwd = self.get_one_txn(&txn, &fwd_key, budget).await?.is_some();
        let has_rev = self.get_one_txn(&txn, &rev_key, budget).await?.is_some();
        if !has_fwd && !has_rev {
          return Ok(None);
        }
        let mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::delete(&fwd_key),
          CatalogMutation::delete(&rev_key),
        ];
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(commit_ts) => return Ok(Some(Tso::new(commit_ts))),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Deletes one user record after its owned resources have been transferred.
  ///
  /// The user row and its unique indexes are removed first to freeze the
  /// identity, then database grants are deleted in bounded 64-row batches so a
  /// high-degree user never exceeds one storage transaction size.
  pub async fn delete_user(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      let start = hlc_to_tso_u64(txn.start_ts())?;
      let prepare = async {
        self.active_org_txn(&txn, org_id, budget).await?;
        let key = user_key(org_id, user_id);
        let Some(raw) = self.get_one_txn(&txn, &key, budget).await? else {
          return Ok(None);
        };
        let user = UserRecord::decode(&raw)?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptValue);
        }
        if user.dedicated_db_id.is_some() {
          return Err(Error::UserOwnsResource { org_id, user_id });
        }
        let role_prefix = role_user_index_prefix(org_id, user_id);
        let role_end = PrefixRange::new(&role_prefix)
          .end()
          .map(<[u8]>::to_vec)
          .unwrap_or_default();
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(role_prefix, role_end, 1);
        let owned_role_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        if !owned_role_li.is_empty() {
          return Err(Error::UserOwnsResource { org_id, user_id });
        }
        let mut mutation_li = vec![
          CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&org_rbac_fence_key(org_id), &start.to_be_bytes()),
          CatalogMutation::delete(&key),
          CatalogMutation::delete(&user_org_index_key(user_id)),
        ];
        let name_key = user_name_key(org_id, user.name.as_str());
        if let Some(raw) = self.get_one_txn(&txn, &name_key, budget).await?
          && decode_u64_be(&raw)? == user_id.get()
        {
          mutation_li.push(CatalogMutation::delete(&name_key));
        }
        Ok(Some(mutation_li))
      }
      .await;
      let Some(mutation_li) = (match prepare {
        Ok(opt) => opt,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      }) else {
        let _ = txn.rollback().await;
        return Ok(None);
      };
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(commit_ts) => {
          self.purge_user_grants(org_id, user_id, budget).await?;
          return Ok(Some(Tso::new(commit_ts)));
        }
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
