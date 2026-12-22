use anydb_base::{EngineKind, OrgId, RoleId, TimeoutBudget, Tso, UserId};
use anydb_catalog::{CatalogMutation, table_id_of, table_prefix_with};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::*;
use crate::{
  error::map_kv_err,
  key::{grant_key, grant_user_prefix, parse_grant_rev_key, parse_role_key},
  model::UserRecord,
};

/// Dedicated metadata window slot for org RBAC secondary indexes.
///
/// Slot `15` sits inside the reserved metadata window but outside the org
/// control-plane table range, so snapshots never scan index rows as primary
/// directory state while cleanup stages still own them explicitly.
pub(crate) const ORG_RBAC_INDEX_TABLE: i64 = 15;

/// Prefix covering every role binding row of one user inside an org.
pub(crate) fn role_user_index_prefix(org_id: OrgId, user_id: UserId) -> Vec<u8> {
  let mut out = table_prefix_with(ORG_RBAC_INDEX_TABLE, ID_LEN * 2);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out
}

/// Key of the unique reverse `(user, role)` binding index row.
pub(crate) fn role_user_index_key(
  org_id: OrgId,
  user_id: UserId,
  engine: EngineKind,
  role_id: RoleId,
) -> Vec<u8> {
  let mut out = role_user_index_prefix(org_id, user_id);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Decodes one reverse `(user, role)` index key into `(org, user, engine, role)`.
pub(super) fn parse_role_user_index_key(key: &[u8]) -> Option<(OrgId, UserId, EngineKind, RoleId)> {
  if table_id_of(key) != Some(ORG_RBAC_INDEX_TABLE)
    || key.len() != PREFIX_LEN + ID_LEN * 2 + 1 + ID_LEN
  {
    return None;
  }
  let tail = key.get(PREFIX_LEN..)?;
  let org = u64::from_be_bytes(tail.get(..ID_LEN)?.try_into().ok()?);
  let user = u64::from_be_bytes(tail.get(ID_LEN..ID_LEN * 2)?.try_into().ok()?);
  let engine = EngineKind::from_tag(*tail.get(ID_LEN * 2)?)?;
  let role = u64::from_be_bytes(tail.get(ID_LEN * 2 + 1..)?.try_into().ok()?);
  Some((
    OrgId::new(org),
    UserId::new(user),
    engine,
    RoleId::new(role),
  ))
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Creates one role primary row and its name index atomically.
  pub async fn create_role(&self, role: &OrgRole, budget: TimeoutBudget) -> Result<Tso> {
    if role.user_id.is_some() {
      return Err(Error::RoleNotAuthorized);
    }
    let txn = self.begin_txn(budget).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts())?;
    let org_row_key = org_key(role.org_id);
    let org = match self.active_org_txn(&txn, role.org_id, budget).await {
      Ok(org) => org,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if let Err(err) = validate_role_limit(role, Some(&org)) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    let role_row_key = org_role_key(role.org_id, role.engine, role.role_id);
    let name_key = org_role_name_key(role.org_id, role.engine, role.name.as_str());
    let encoded = match role.encode() {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mutation_li = vec![
      CatalogMutation::lock(&org_row_key).with_cond(WriteCond::IfPresent),
      CatalogMutation::put(&org_rbac_fence_key(role.org_id), &start_ts.to_be_bytes()),
      CatalogMutation::put(&role_row_key, &encoded).with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&name_key, &role.role_id.get().to_be_bytes())
        .with_cond(WriteCond::IfAbsent),
    ];
    match self.mutate_meta_txn(txn, mutation_li, budget).await {
      Ok(commit_ts) => Ok(Tso::new(commit_ts)),
      Err(error) => self.map_create_role_conflict(error, role, budget).await,
    }
  }

  /// Replaces one role primary row and moves its name index on rename.
  pub async fn alter_role(&self, role: &OrgRole, budget: TimeoutBudget) -> Result<Tso> {
    let txn = self.begin_txn(budget).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts())?;
    let role_row_key = org_role_key(role.org_id, role.engine, role.role_id);
    let prepare = async {
      let Some(old) = self
        .get_one_txn(&txn, &role_row_key, budget)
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
      let org = self.active_org_txn(&txn, role.org_id, budget).await?;
      validate_role_update(&old, role)?;
      validate_role_limit(role, Some(&org))?;
      self
        .ensure_admin_role_remains_txn(&txn, &org, &old, Some(role), budget)
        .await?;
      let mut mutation_li = vec![
        CatalogMutation::lock(&org_row_key).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(role.org_id), &start_ts.to_be_bytes()),
        CatalogMutation::put(&role_row_key, &role.encode()?).with_cond(WriteCond::IfPresent),
      ];
      if old.name.as_str() != role.name.as_str() {
        let old_name_key = org_role_name_key(role.org_id, role.engine, old.name.as_str());
        let old_owner = self
          .get_one_txn(&txn, &old_name_key, budget)
          .await?
          .map(|raw| decode_u64_be(&raw))
          .transpose()?;
        if old_owner == Some(role.role_id.get()) {
          mutation_li.push(CatalogMutation::delete(&old_name_key).with_cond(WriteCond::IfPresent));
        }
        mutation_li.push(
          CatalogMutation::put(
            &org_role_name_key(role.org_id, role.engine, role.name.as_str()),
            &role.role_id.get().to_be_bytes(),
          )
          .with_cond(WriteCond::IfAbsent),
        );
      }
      if old.user_id != role.user_id {
        if let Some(old_user) = old.user_id {
          mutation_li.push(CatalogMutation::delete(&role_user_index_key(
            role.org_id,
            old_user,
            role.engine,
            role.role_id,
          )));
        }
        if let Some(new_user) = role.user_id {
          mutation_li.push(CatalogMutation::put(
            &role_user_index_key(role.org_id, new_user, role.engine, role.role_id),
            &[],
          ));
        }
      }
      Ok(mutation_li)
    }
    .await;
    let mutation_li = match prepare {
      Ok(list) => list,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    match self.mutate_meta_txn(txn, mutation_li, budget).await {
      Ok(commit_ts) => Ok(Tso::new(commit_ts)),
      Err(error) => self.map_alter_role_conflict(error, role, budget).await,
    }
  }

  /// Drops one role, its name index and every membership edge of its degree.
  ///
  /// The primary role row and its unique indexes are removed first, freezing
  /// the role from every reader. ACL rows and membership edges are then removed
  /// in bounded 64-row transactions, so a high-degree role never exceeds one
  /// storage transaction size.
  pub async fn drop_role(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let txn = self.begin_txn(budget).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts())?;
    let prepare = async {
      let org = self.active_org_txn(&txn, org_id, budget).await?;
      let role_row_key = org_role_key(org_id, engine, role_id);
      let Some(role) = self
        .get_one_txn(&txn, &role_row_key, budget)
        .await?
        .map(|raw| OrgRole::decode(&raw))
        .transpose()?
      else {
        return Ok(None);
      };
      if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
        return Err(Error::CorruptValue);
      }
      self
        .ensure_admin_role_remains_txn(&txn, &org, &role, None, budget)
        .await?;
      let name_key = org_role_name_key(org_id, engine, role.name.as_str());
      let owns_name = self
        .get_one_txn(&txn, &name_key, budget)
        .await?
        .map(|raw| decode_u64_be(&raw))
        .transpose()?
        == Some(role_id.get());
      let binding_key = platform_binding_key(org_id, engine, role_id);
      let has_binding = self.get_one_txn(&txn, &binding_key, budget).await?.is_some();
      let mut mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
        CatalogMutation::delete(&role_row_key),
      ];
      if owns_name {
        mutation_li.push(CatalogMutation::delete(&name_key));
      }
      if has_binding {
        mutation_li.push(CatalogMutation::delete(&binding_key));
      }
      if let Some(user_id) = role.user_id {
        mutation_li.push(CatalogMutation::delete(&role_user_index_key(
          org_id, user_id, engine, role_id,
        )));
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
      return Ok(Tso::ZERO);
    };
    let commit_ts = self.mutate_meta_txn(txn, mutation_li, budget).await?;
    let acl_begin = acl_key(org_id, engine, role_id, "");
    self.purge_role_acl(org_id, acl_begin, budget).await?;
    self
      .purge_role_edges(org_id, engine, role_id, budget)
      .await?;
    Ok(Tso::new(commit_ts))
  }

  /// Deletes the ACL rows of one dropped role in bounded batches.
  async fn purge_role_acl(
    &self,
    org_id: OrgId,
    begin: Vec<u8>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let end = PrefixRange::new(&begin)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    loop {
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let deadline = budget_deadline(budget)?;
      let range = KeyRange::forward(begin.clone(), end.clone(), 32);
      let pair_li = match txn
        .scan(&range, deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))
      {
        Ok(list) => list,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if pair_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(());
      }
      let mut mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for pair in &pair_li {
        let Some((key_org, ..)) = parse_acl_key(&pair.key) else {
          let _ = txn.rollback().await;
          return Err(Error::CorruptKey);
        };
        if key_org != org_id {
          let _ = txn.rollback().await;
          return Err(Error::CorruptKey);
        }
        mutation_li.push(CatalogMutation::delete(&pair.key));
      }
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => {}
        Err(err) if is_conflict(&err) => continue,
        Err(err) => return Err(err),
      }
    }
  }

  /// Deletes both directions of every membership edge of one dropped role.
  async fn purge_role_edges(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let fwd = org_role_member_prefix(org_id, engine, role_id);
    let rev = org_role_member_rev_prefix(org_id, engine, role_id);
    loop {
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let mut key_li = Vec::with_capacity(64);
      let mut seen = HashSet::with_capacity(64);
      for prefix in [&fwd, &rev] {
        if key_li.len() >= 64 {
          break;
        }
        let end = PrefixRange::new(prefix)
          .end()
          .map(<[u8]>::to_vec)
          .unwrap_or_default();
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(prefix.clone(), end, 32);
        let pair_li = match txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))
        {
          Ok(list) => list,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        for pair in pair_li {
          let Some((key_org, key_engine, granted, member, _)) = parse_role_member_key(&pair.key)
          else {
            let _ = txn.rollback().await;
            return Err(Error::CorruptKey);
          };
          if key_org != org_id || key_engine != engine {
            let _ = txn.rollback().await;
            return Err(Error::CorruptKey);
          }
          for edge in [
            pair.key,
            org_role_member_key(org_id, engine, granted, member),
            org_role_member_rev_key(org_id, engine, member, granted),
          ] {
            if seen.insert(edge.clone()) && key_li.len() < 64 {
              key_li.push(edge);
            }
          }
          if key_li.len() >= 64 {
            break;
          }
        }
      }
      if key_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(());
      }
      let mut mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for key in &key_li {
        mutation_li.push(CatalogMutation::delete(key));
      }
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => {}
        Err(err) if is_conflict(&err) => continue,
        Err(err) => return Err(err),
      }
    }
  }

  /// Scans the role identifiers of one engine inside a bounded id window.
  ///
  /// Used by bootstrap to pick a free default role id with one range scan.
  pub(crate) async fn role_id_in_window(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    first: RoleId,
    count: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<RoleId>> {
    let deadline = budget_deadline(budget)?;
    let begin = org_role_key(org_id, engine, first);
    let last = RoleId::new(first.get().saturating_add(count));
    let end = org_role_key(org_id, engine, last);
    let limit = usize::try_from(count).unwrap_or(usize::MAX);
    let range = KeyRange::forward(begin, end, limit);
    let pair_li = self
      .backend
      .scan(&range, None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let mut id_li = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let Some((key_org, key_engine, role_id)) = parse_role_key(&pair.key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_engine != engine {
        return Err(Error::CorruptKey);
      }
      id_li.push(role_id);
    }
    Ok(id_li)
  }

  /// Appends deletions of one role primary row, its name index, ACL rows,
  /// platform binding and both directions of every membership edge.
  ///
  /// Callers add the org lock and RBAC fence so the cleanup serializes with
  /// every other role transition of the same organization.
  pub(crate) async fn append_role_delete_mutations_txn(
    &self,
    txn: &B::Txn,
    role: &OrgRole,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<()> {
    let org_id = role.org_id;
    let engine = role.engine;
    let role_id = role.role_id;
    mutation_li.push(CatalogMutation::delete(&org_role_key(
      org_id, engine, role_id,
    )));
    let name_key = org_role_name_key(org_id, engine, role.name.as_str());
    let owns_name = self
      .get_one_txn(txn, &name_key, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?
      == Some(role_id.get());
    if owns_name {
      mutation_li.push(CatalogMutation::delete(&name_key));
    }
    let acl_begin = acl_key(org_id, engine, role_id, "");
    for (key, _) in self.scan_all_txn(txn, acl_begin, budget).await? {
      let Some((key_org, key_engine, key_role, _)) = parse_acl_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_engine != engine || key_role != role_id {
        return Err(Error::CorruptKey);
      }
      mutation_li.push(CatalogMutation::delete(&key));
    }
    let binding_key = platform_binding_key(org_id, engine, role_id);
    if self.get_one_txn(txn, &binding_key, budget).await?.is_some() {
      mutation_li.push(CatalogMutation::delete(&binding_key));
    }
    let mut edge_key = HashSet::with_capacity(16);
    for prefix in [
      org_role_member_prefix(org_id, engine, role_id),
      org_role_member_rev_prefix(org_id, engine, role_id),
    ] {
      let pair_li = self.scan_all_txn(txn, prefix, budget).await?;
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
      mutation_li.push(CatalogMutation::delete(&key));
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
    self
      .get_one(&org_role_key(org_id, engine, role_id), budget)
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
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(raw) = self
        .get_one_txn(&txn, &org_role_name_key(org_id, engine, name), budget)
        .await?
      else {
        return Ok(None);
      };
      let role_id = RoleId::new(decode_u64_be(&raw)?);
      self
        .get_one_txn(&txn, &org_role_key(org_id, engine, role_id), budget)
        .await?
        .map(|raw| OrgRole::decode(&raw))
        .transpose()
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Lists every primary role row of one org across all engines.
  ///
  /// Only the primary-row prefix is scanned, so name indexes and membership
  /// edges never reach the decoder.
  pub async fn list_role_li(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Vec<OrgRole>> {
    let txn = self.begin_txn(budget).await?;
    let res = self.list_roles_txn(&txn, org_id, budget).await;
    let _ = txn.rollback().await;
    res
  }

  /// Loads only the roles attached to the page's users through the reverse index.
  pub(super) async fn roles_for_users_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    user_li: &[UserRecord],
    budget: TimeoutBudget,
  ) -> Result<Vec<OrgRole>> {
    let mut seen = HashSet::with_capacity(user_li.len());
    let mut key_li = Vec::new();
    for user in user_li {
      for (key, _) in self
        .scan_all_txn(txn, role_user_index_prefix(org_id, user.user_id), budget)
        .await?
      {
        let Some((key_org, key_user, engine, role_id)) = parse_role_user_index_key(&key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user.user_id {
          return Err(Error::CorruptKey);
        }
        if seen.insert((engine, role_id)) {
          key_li.push(org_role_key(org_id, engine, role_id));
        }
      }
    }
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let raw_li = self.get_many_txn(txn, &key_refs, budget).await?;
    let mut role_li = Vec::with_capacity(raw_li.len());
    for raw in raw_li.into_iter().flatten() {
      let role = OrgRole::decode(&raw)?;
      if role.org_id != org_id {
        return Err(Error::CorruptValue);
      }
      role_li.push(role);
    }
    Ok(role_li)
  }

  /// Deletes every database grant of one removed user in bounded batches.
  pub(super) async fn purge_user_grants(
    &self,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let begin = grant_user_prefix(org_id, user_id);
    let end = PrefixRange::new(&begin)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    loop {
      let txn = self.begin_txn(budget).await?;
      let ts = hlc_to_tso_u64(txn.start_ts())?;
      let deadline = budget_deadline(budget)?;
      let range = KeyRange::forward(begin.clone(), end.clone(), 32);
      let pair_li = match txn
        .scan(&range, deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))
      {
        Ok(list) => list,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if pair_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(());
      }
      let mut mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for pair in &pair_li {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&pair.key) else {
          let _ = txn.rollback().await;
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user_id {
          let _ = txn.rollback().await;
          return Err(Error::CorruptKey);
        }
        mutation_li.push(CatalogMutation::delete(&pair.key));
        mutation_li.push(CatalogMutation::delete(&grant_key(org_id, db_id, user_id)));
      }
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(_) => {}
        Err(err) if is_conflict(&err) => continue,
        Err(err) => return Err(err),
      }
    }
  }
}
