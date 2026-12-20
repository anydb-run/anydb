//! User validation, role effective-scope helpers and bounded page queries.

use super::*;

/// Largest user display name accepted by the directory.
const USER_NAME_MAX_BYTE: usize = 128;

pub(super) fn role_holds_admin(role: &OrgRole, meta: &OrgMeta, now_us: u64) -> bool {
  // `conn_limit = 0` denies new logins but does not remove the role's admin
  // capability; PostgreSQL allows setting the last administrator to zero
  // without deleting the role or downgrading its scope.
  !meta.suspended
    && meta.enabled_engine_set.contains(role.engine)
    && role.can_login
    && role.valid_until_us.is_none_or(|until| until > now_us)
}

pub(super) fn binding_scope_map(
  binding_li: &[PlatformRoleBinding],
) -> HashMap<(EngineKind, RoleId), RoleScope> {
  let mut map = HashMap::with_capacity(binding_li.len());
  for binding in binding_li {
    if binding.enabled {
      map.insert((binding.engine, binding.role_id), binding.scope);
    }
  }
  map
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

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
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
    let ts = self.backend.tso().await?;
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
      let Some((key_org, key_db, user_id)) = parse_grant_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_db != db_id || !raw.is_empty() {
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
    let ts = self.backend.tso().await?;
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
    let mut db_li = Vec::with_capacity(limit.min(pair_li.len()));
    for (key, raw) in pair_li.into_iter().take(limit) {
      let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || key_user != user_id || !raw.is_empty() {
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
    let ts = self.backend.tso().await?;
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    let mut key_li = Vec::with_capacity(1 + user_id_li.len());
    key_li.push(org_key(org_id));
    for &user_id in user_id_li {
      key_li.push(user_key(org_id, user_id));
    }
    let (raw_li, role_li) = hio::try_join(
      self.get_many(&key_li, ts, budget),
      self.list_roles_at(org_id, ts, budget),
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
}

