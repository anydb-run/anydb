use anydb_base::{
  EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, Tso, UserId, tso_physical_ms,
};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{user::helper::role_holds_admin, *};
use crate::{
  key::{
    grant_key, grant_user_prefix, org_role_main_prefix, parse_grant_rev_key, parse_role_key,
    user_key,
  },
  model::{PlatformRoleBinding, UserRecord},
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
  if anydb_catalog::table_id_of(key) != Some(ORG_RBAC_INDEX_TABLE)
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

impl<B: anydb_kv::KvClient + Clone + 'static, R: OrgMetaRecorder> TiKvOrgStore<B, R> {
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
      .mutate_meta(start_ts, mutation_li, &role_row_key, budget)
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
    if old.user_id != role.user_id {
      if let Some(old_user) = old.user_id {
        mutation_li.push(MutationEntry::delete(&role_user_index_key(
          role.org_id,
          old_user,
          role.engine,
          role.role_id,
        )));
      }
      if let Some(new_user) = role.user_id {
        mutation_li.push(MutationEntry::put(
          &role_user_index_key(role.org_id, new_user, role.engine, role.role_id),
          &[],
        ));
      }
    }
    match self
      .mutate_meta(start_ts, mutation_li, &role_row_key, budget)
      .await
    {
      Ok(commit_ts) => Ok(Tso::new(commit_ts)),
      Err(error) => self.map_alter_role_conflict(error, role, budget).await,
    }
  }

  /// Drops one role, its name index and every membership edge of its degree.
  ///
  /// The primary role row and its unique indexes are removed first, freezing
  /// the role from every reader. ACL rows and membership edges are then removed
  /// in bounded 64-row transactions, so a high-degree role never exceeds one
  /// TiKV transaction size.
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
    let name_key = org_role_name_key(org_id, engine, role.name.as_str());
    let owns_name = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?
      == Some(role_id.get());
    let binding_key = platform_binding_key(org_id, engine, role_id);
    let has_binding = self
      .get_one(&binding_key, start_ts, budget)
      .await?
      .is_some();
    let mut mutation_li = vec![
      MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
      MutationEntry::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
      MutationEntry::delete(&role_row_key),
    ];
    if owns_name {
      mutation_li.push(MutationEntry::delete(&name_key));
    }
    if has_binding {
      mutation_li.push(MutationEntry::delete(&binding_key));
    }
    if let Some(user_id) = role.user_id {
      mutation_li.push(MutationEntry::delete(&role_user_index_key(
        org_id, user_id, engine, role_id,
      )));
    }
    let commit_ts = self
      .mutate_meta(start_ts, mutation_li, &role_row_key, budget)
      .await?;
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
      let ts = self.backend.tso().await?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: 32,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let mut mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for (key, _) in &pair_li {
        let Some((key_org, ..)) = parse_acl_key(key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id {
          return Err(Error::CorruptKey);
        }
        mutation_li.push(MutationEntry::delete(key));
      }
      let primary = pair_li[0].0.clone();
      match self.mutate_meta(ts, mutation_li, &primary, budget).await {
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
      let ts = self.backend.tso().await?;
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
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: prefix.clone(),
            end,
            limit: 32,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: REQUEST_SOURCE.into(),
            budget,
            now: Instant::now(),
          })
          .await?;
        for (key, _) in pair_li {
          let Some((key_org, key_engine, granted, member, _)) = parse_role_member_key(&key) else {
            return Err(Error::CorruptKey);
          };
          if key_org != org_id || key_engine != engine {
            return Err(Error::CorruptKey);
          }
          for edge in [
            key,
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
        return Ok(());
      }
      let mut mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for key in &key_li {
        mutation_li.push(MutationEntry::delete(key));
      }
      let primary = key_li[0].clone();
      match self.mutate_meta(ts, mutation_li, &primary, budget).await {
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
    let ts = self.backend.tso().await?;
    let begin = org_role_key(org_id, engine, first);
    let last = RoleId::new(first.get().saturating_add(count));
    let end = org_role_key(org_id, engine, last);
    let limit = u32::try_from(count).unwrap_or(u32::MAX);
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let mut id_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let Some((key_org, key_engine, role_id)) = parse_role_key(&key) else {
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
    mutation_li.push(MutationEntry::delete(&org_role_key(
      org_id, engine, role_id,
    )));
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
    for (key, _) in self.scan_all(acl_begin, ts, budget).await? {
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
      let pair_li = self.scan_all(prefix, ts, budget).await?;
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
    self.list_roles_at(org_id, read_ts, budget).await
  }

  /// Returns the enabled platform binding scope of one role, when present.
  pub(super) async fn role_binding_scope_at(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<RoleScope>> {
    let Some(raw) = self
      .get_one(&platform_binding_key(org_id, engine, role_id), ts, budget)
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
  pub(super) async fn role_owner_active_at(
    &self,
    org_id: OrgId,
    user_id: UserId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(raw) = self.get_one(&user_key(org_id, user_id), ts, budget).await? else {
      return Ok(false);
    };
    let user = UserRecord::decode(&raw)?;
    if user.org_id != org_id || user.user_id != user_id {
      return Err(Error::CorruptKey);
    }
    Ok(!user.disabled)
  }

  /// Whether one role carries admin capability including binding and owner.
  pub(super) async fn role_is_admin_at(
    &self,
    meta: &OrgMeta,
    role: &OrgRole,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    if !role_holds_admin(role, meta, now_us) {
      return Ok(false);
    }
    let effective = self
      .role_binding_scope_at(role.org_id, role.engine, role.role_id, ts, budget)
      .await?
      .map_or(role.scope, |scope| scope.min(role.scope));
    if effective > RoleScope::OrgAdmin {
      return Ok(false);
    }
    match role.user_id {
      None => Ok(true),
      Some(user_id) => {
        self
          .role_owner_active_at(role.org_id, user_id, ts, budget)
          .await
      }
    }
  }

  /// Whether one admin-capable role ignores its owner activity.
  pub(super) async fn role_is_admin_capable_at(
    &self,
    meta: &OrgMeta,
    role: &OrgRole,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    if !role_holds_admin(role, meta, now_us) {
      return Ok(false);
    }
    let effective = self
      .role_binding_scope_at(role.org_id, role.engine, role.role_id, ts, budget)
      .await?
      .map_or(role.scope, |scope| scope.min(role.scope));
    Ok(effective <= RoleScope::OrgAdmin)
  }

  /// Scans primary role rows and stops at the first active admin survivor.
  pub(super) async fn has_other_admin_at(
    &self,
    meta: &OrgMeta,
    skip_role: Option<(EngineKind, RoleId)>,
    skip_user: Option<UserId>,
    ts: u64,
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
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: cursor.clone(),
            end: end.clone(),
            limit: 64,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: REQUEST_SOURCE.into(),
            budget,
            now: Instant::now(),
          })
          .await?;
        let Some(last) = pair_li.last() else {
          break;
        };
        let full = pair_li.len() == 64;
        cursor = next_key(&last.0);
        for (key, raw) in pair_li {
          let Some((key_org, key_engine, role_id)) = parse_role_key(&key) else {
            return Err(Error::CorruptKey);
          };
          if key_org != org_id || key_engine != engine {
            return Err(Error::CorruptKey);
          }
          if skip_role == Some((engine, role_id)) {
            continue;
          }
          let role = OrgRole::decode(&raw)?;
          if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
            return Err(Error::CorruptKey);
          }
          if skip_user.is_some_and(|user| role.user_id == Some(user)) {
            continue;
          }
          if self.role_is_admin_at(meta, &role, ts, budget).await? {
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

  /// Loads only the roles attached to the page's users through the reverse index.
  pub(super) async fn roles_for_users_at(
    &self,
    org_id: OrgId,
    user_li: &[UserRecord],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<OrgRole>> {
    let mut seen = HashSet::with_capacity(user_li.len());
    let mut key_li = Vec::new();
    for user in user_li {
      for (key, _) in self
        .scan_all(role_user_index_prefix(org_id, user.user_id), ts, budget)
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
    let raw_li = self.get_many(&key_li, ts, budget).await?;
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
      let ts = self.backend.tso().await?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: 32,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let mut mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &ts.to_be_bytes()),
      ];
      for (rev_key, _) in &pair_li {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(rev_key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user_id {
          return Err(Error::CorruptKey);
        }
        mutation_li.push(MutationEntry::delete(rev_key));
        mutation_li.push(MutationEntry::delete(&grant_key(org_id, db_id, user_id)));
      }
      let primary = pair_li[0].0.clone();
      match self.mutate_meta(ts, mutation_li, &primary, budget).await {
        Ok(_) => {}
        Err(err) if is_conflict(&err) => continue,
        Err(err) => return Err(err),
      }
    }
  }
}
