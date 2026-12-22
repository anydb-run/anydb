//! Incremental org, role and membership CRUD.
//!
//! Every operation touches only the rows it owns: the org primary row, its
//! unique name index, one role primary row, its name index and the two
//! membership edges. Child ACL, binding and ACL-document tables are never
//! rewritten, so a role rename can no longer erase dynamic ACL state.
//! All reads and writes of one operation share a single transaction snapshot,
//! so the transaction kernel detects a concurrent writer instead of silently
//! overwriting it.

use anydb_base::{EngineKind, OrgId, PrefixRange, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::next_key;

use super::{OrgMetaRecorder, OrgStore, hlc_to_tso_u64, is_conflict, retry_cas};

mod member;
mod meta;
mod role;
mod user;

pub(crate) use role::ORG_RBAC_INDEX_TABLE;
mod validate;

use validate::{validate_role_limit, validate_role_update};

use crate::{
  error::{Error, Result, budget_deadline, map_kv_err},
  key::{
    acl_key, decode_u64_be, engine_alloc_key, org_binding_key, org_binding_org_key,
    org_binding_org_prefix, org_destroy_key, org_key, org_main_prefix, org_name_key,
    org_rbac_fence_key, org_role_key, org_role_member_key, org_role_member_org_prefix,
    org_role_member_prefix, org_role_member_rev_key, org_role_member_rev_prefix, org_role_name_key,
    parse_acl_key, parse_org_binding_org_key, parse_org_key, parse_role_member_key,
    platform_binding_key,
  },
  model::{EnabledEngineSet, EngineAllocation, OrgMeta, OrgMetaRow, OrgRole},
};

fn insert_org(meta: &OrgMeta, main_key: &[u8], name_key: &[u8]) -> Result<Vec<CatalogMutation>> {
  let row = OrgMetaRow {
    meta: meta.clone(),
    commit_ts: Tso::ZERO,
  };
  Ok(vec![
    CatalogMutation::put(main_key, &row.encode()?).with_cond(WriteCond::IfAbsent),
    CatalogMutation::put(name_key, &meta.org_id.get().to_be_bytes())
      .with_cond(WriteCond::IfAbsent),
  ])
}

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Upserts one org primary row and its routing-name index.
  ///
  /// A rename deletes the old index row and inserts the new one with
  /// `WriteCond::IfAbsent`, so two nodes can never claim the same routing name.
  /// Child allocations, roles, ACLs and bindings are left untouched.
  pub async fn upsert_org(&self, meta: &OrgMeta, budget: TimeoutBudget) -> Result<Tso> {
    let org_id = meta.org_id;
    let main_key = org_key(org_id);
    let name_key = org_name_key(meta.name.as_str());
    let name_value = org_id.get().to_be_bytes();
    let txn = self.begin_txn(budget).await?;
    let previous = match self.get_one_txn(&txn, &main_key, budget).await {
      Ok(raw) => raw.map(|bytes| OrgMetaRow::decode(&bytes)).transpose()?,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if self.pending_org_destroy(org_id, budget).await? {
      let _ = txn.rollback().await;
      return Err(Error::OrgDestroyPending { org_id });
    }
    // A stale policy editor must never resume a suspended organization.
    if previous
      .as_ref()
      .is_some_and(|row| row.meta.suspended != meta.suspended)
    {
      let _ = txn.rollback().await;
      return Err(Error::RequestConflict);
    }
    let row = OrgMetaRow {
      meta: meta.clone(),
      commit_ts: Tso::ZERO,
    };
    let main_cond = if previous.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    let mut mutation_li = vec![
      CatalogMutation::lock(&main_key),
      CatalogMutation::put(&main_key, &row.encode()?).with_cond(main_cond),
    ];
    let renamed = previous
      .as_ref()
      .is_some_and(|old| old.meta.name.as_str() != meta.name.as_str());
    if renamed && let Some(old) = previous.as_ref() {
      mutation_li.push(
        CatalogMutation::delete(&org_name_key(old.meta.name.as_str()))
          .with_cond(WriteCond::IfPresent),
      );
    }
    let name_owner = match self.get_one_txn(&txn, &name_key, budget).await {
      Ok(raw) => raw.map(|bytes| decode_u64_be(&bytes)).transpose()?,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if name_owner != Some(org_id.get()) {
      // `WriteCond::IfAbsent` makes a name already owned by another org fail
      // the commit instead of silently leaving this org without an index.
      mutation_li
        .push(CatalogMutation::put(&name_key, &name_value).with_cond(WriteCond::IfAbsent));
    }
    let commit_ts = self.mutate_meta_txn(txn, mutation_li, budget).await?;
    Ok(Tso::new(commit_ts))
  }

  /// Inserts one org primary row and its routing-name index only when the
  /// org does not exist yet.
  ///
  /// Both rows are read at one snapshot, so a sibling bootstrap that already
  /// created the org is returned untouched instead of being overwritten.
  /// Both writes carry `WriteCond::IfAbsent`, so a concurrent claim on either
  /// row fails the commit instead of replacing an operator policy
  /// (`timeout_ceiling`, `max_conn`, `require_tls`, `enabled_engine_set`).
  /// Child allocation, role, ACL and binding prefixes are never scanned.
  pub async fn ensure_org(&self, meta: &OrgMeta, budget: TimeoutBudget) -> Result<OrgMeta> {
    let org_id = meta.org_id;
    let main_key = org_key(org_id);
    let name_key = org_name_key(meta.name.as_str());
    let txn = self.begin_txn(budget).await?;
    let main_raw = self.get_one_txn(&txn, &main_key, budget).await?;
    let name_owner = self
      .get_one_txn(&txn, &name_key, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?;
    if let Some(raw) = main_raw {
      let _ = txn.rollback().await;
      let row = OrgMetaRow::decode(&raw)?;
      if row.meta.org_id != org_id {
        return Err(Error::CorruptKey);
      }
      if let Some(owner) = name_owner
        && owner != org_id.get()
      {
        return Err(Error::OrgNameTaken {
          name: meta.name.to_string(),
          owner_id: OrgId::new(owner),
        });
      }
      return Ok(row.meta);
    }
    if let Some(owner) = name_owner {
      let _ = txn.rollback().await;
      return Err(Error::OrgNameTaken {
        name: meta.name.to_string(),
        owner_id: OrgId::new(owner),
      });
    }
    if self.pending_org_destroy(org_id, budget).await? {
      let _ = txn.rollback().await;
      return Err(Error::OrgDestroyPending { org_id });
    }
    let mutation_li = insert_org(meta, &main_key, &name_key)?;
    self.mutate_meta_txn(txn, mutation_li, budget).await?;
    Ok(meta.clone())
  }

  /// Loads one org that still accepts directory writes.
  ///
  /// A pending destroy intent wins over the suspended bit so callers get the
  /// more precise diagnostic while both still reject every RBAC mutation.
  pub(super) async fn active_org_txn(
    &self,
    txn: &B::Txn,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<OrgMeta> {
    let Some(meta) = self.org_txn(txn, org_id, budget).await? else {
      return Err(Error::UnknownOrg);
    };
    if self
      .get_one_txn(txn, &org_destroy_key(org_id), budget)
      .await?
      .is_some()
    {
      return Err(Error::OrgDestroyPending { org_id });
    }
    if meta.suspended {
      return Err(Error::OrgSuspended);
    }
    Ok(meta)
  }

  /// Resolve an external reference at one snapshot. A dangling binding must
  /// never recreate a deleted organization or silently charge a new owner.
  pub(super) async fn bound_org_txn(
    &self,
    txn: &B::Txn,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> Result<Option<OrgMeta>> {
    let Some(raw) = self.get_one_txn(txn, key, budget).await? else {
      return Ok(None);
    };
    let id = OrgId::new(decode_u64_be(&raw)?);
    self
      .org_txn(txn, id, budget)
      .await?
      .map(Some)
      .ok_or(Error::CorruptKey)
  }

  pub(super) async fn org_txn(
    &self,
    txn: &B::Txn,
    id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgMeta>> {
    let Some(row) = self.get_one_txn(txn, &org_key(id), budget).await? else {
      return Ok(None);
    };
    let meta = OrgMetaRow::decode(&row)?.meta;
    if meta.org_id != id {
      return Err(Error::CorruptKey);
    }
    Ok(Some(meta))
  }

  /// Look up a site-local organization without creating it.
  pub async fn lookup_bound_org(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgId>> {
    let txn = self.begin_txn(budget).await?;
    let res = self
      .bound_org_txn(&txn, &org_binding_key(source, binding), budget)
      .await
      .map(|found| found.map(|meta| meta.org_id));
    let _ = txn.rollback().await;
    res
  }

  /// Look up the trusted `(source, binding)` pair owned by `org_id`.
  pub async fn lookup_org_binding(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<(u64, u64)>> {
    let prefix = org_binding_org_prefix(org_id);
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptKey)?;
    let deadline = budget_deadline(budget)?;
    let page = self
      .backend
      .scan(&KeyRange::forward(prefix, end, 2), None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let mut found = None;
    for pair in page {
      let Some((owner, source, binding)) = parse_org_binding_org_key(&pair.key) else {
        return Err(Error::CorruptKey);
      };
      if owner != org_id
        || source == 0
        || binding == 0
        || found.replace((source, binding)).is_some()
      {
        return Err(Error::CorruptKey);
      }
    }
    Ok(found)
  }

  /// Change only the organization gate and return its org id and snapshot/commit TSO.
  pub async fn set_org_suspended(
    &self,
    source: u64,
    binding: u64,
    suspended: bool,
    budget: TimeoutBudget,
  ) -> Result<(OrgId, Tso)> {
    if source == 0 || binding == 0 {
      return Err(Error::UnknownOrg);
    }
    let key = org_binding_key(source, binding);
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let mut meta = match self.bound_org_txn(&txn, &key, budget).await {
      Ok(Some(meta)) => meta,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Err(Error::UnknownOrg);
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let org = meta.org_id;
    if !suspended && self.pending_org_destroy(org, budget).await? {
      let _ = txn.rollback().await;
      return Err(Error::OrgDestroyPending { org_id: org });
    }
    if meta.suspended == suspended {
      let _ = txn.rollback().await;
      return Ok((org, Tso::new(ts)));
    }
    meta.suspended = suspended;
    let main = org_key(org);
    let row = OrgMetaRow {
      meta,
      commit_ts: Tso::ZERO,
    };
    let writes = vec![
      CatalogMutation::lock(&key).with_cond(WriteCond::IfPresent),
      CatalogMutation::put(&org_rbac_fence_key(org), &ts.to_be_bytes()),
      CatalogMutation::put(&main, &row.encode()?).with_cond(WriteCond::IfPresent),
    ];
    let commit_ts = self.mutate_meta_txn(txn, writes, budget).await?;
    Ok((org, Tso::new(commit_ts)))
  }

  /// Allocate the identity, routing name and binding in one storage transaction.
  /// A retry observes the winner without reapplying defaults or granting logins.
  pub async fn ensure_bound_org(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<OrgId> {
    let key = org_binding_key(source, binding);
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    if let Some(meta) = self.bound_org_txn(&txn, &key, budget).await? {
      let _ = txn.rollback().await;
      return Ok(meta.org_id);
    }
    let org_id = OrgId::new(ts);
    let mut enabled_engine_set = EnabledEngineSet::NONE;
    enabled_engine_set.insert(EngineKind::Pg);
    enabled_engine_set.insert(EngineKind::Valkey);
    let meta = OrgMeta {
      org_id,
      name: format!("org-{ts}").into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set,
    };
    let mut mutation_li = insert_org(&meta, &org_key(org_id), &org_name_key(&meta.name))?;
    mutation_li
      .push(CatalogMutation::put(&key, &ts.to_be_bytes()).with_cond(WriteCond::IfAbsent));
    mutation_li.push(
      CatalogMutation::put(&org_binding_org_key(org_id, source, binding), &[])
        .with_cond(WriteCond::IfAbsent),
    );
    match self.mutate_meta_txn(txn, mutation_li, budget).await {
      Ok(_) => Ok(org_id),
      Err(err) if is_conflict(&err) => self
        .lookup_bound_org(source, binding, budget)
        .await?
        .ok_or(err),
      Err(err) => Err(err),
    }
  }

  /// Loads one org descriptor.
  pub async fn get_org(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Option<OrgMeta>> {
    Ok(self.org_snapshot_at_read(org_id, budget).await?.0)
  }

  /// Return the read watermark for rejecting delayed revocations on newer sessions.
  pub async fn org_snapshot_at_read(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<(Option<OrgMeta>, Tso)> {
    let txn = self.begin_txn(budget).await?;
    let ts = hlc_to_tso_u64(txn.start_ts())?;
    let meta = self.org_txn(&txn, org_id, budget).await;
    let _ = txn.rollback().await;
    Ok((meta?, Tso::new(ts)))
  }

  /// Lists every org primary row, skipping the name index rows.
  pub async fn list_org_li(&self, budget: TimeoutBudget) -> Result<Vec<OrgMeta>> {
    let txn = self.begin_txn(budget).await?;
    let pair_li = self.scan_all_txn(&txn, org_main_prefix(), budget).await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
    let mut org_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let meta = OrgMetaRow::decode(&raw)?.meta;
      if parse_org_key(&key) != Some(meta.org_id) {
        return Err(Error::CorruptKey);
      }
      org_li.push(meta);
    }
    Ok(org_li)
  }

  /// Lists one cursor page of org primary rows together with each org's
  /// source binding, read from one snapshot in O(page) scan rows.
  ///
  /// The binding rows are sorted by org id inside their tag prefix, so one
  /// bounded range scan starting at the first org of the page covers every
  /// binding of the returned page without per-org round trips.
  pub async fn org_page(
    &self,
    after: Option<OrgId>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Vec<(OrgMeta, Option<(u64, u64)>)>, Option<OrgId>)> {
    let limit = usize::try_from(limit.max(1)).unwrap_or(usize::MAX);
    let prefix = org_main_prefix();
    let begin = after.map_or_else(|| prefix.clone(), |id| next_key(&org_key(id)));
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((Vec::new(), None));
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
      let mut meta_li = Vec::with_capacity(limit.min(pair_li.len()));
      for pair in pair_li.into_iter().take(limit) {
        let meta = OrgMetaRow::decode(&pair.val)?.meta;
        if parse_org_key(&pair.key) != Some(meta.org_id) {
          return Err(Error::CorruptKey);
        }
        meta_li.push(meta);
      }
      let Some(last_org) = meta_li.last().map(|meta| meta.org_id) else {
        return Ok((Vec::new(), None));
      };
      let next = has_more.then_some(last_org);
      let mut binding_map: HashMap<OrgId, (u64, u64)> = HashMap::with_capacity(meta_li.len());
      let bind_begin = org_binding_org_prefix(meta_li[0].org_id);
      let bind_end = PrefixRange::new(&org_binding_org_prefix(last_org))
        .end()
        .map(<[u8]>::to_vec);
      if let Some(bind_end) = bind_end
        && bind_begin < bind_end
      {
        let bind_deadline = budget_deadline(budget)?;
        let bind_range = KeyRange::forward(
          bind_begin,
          bind_end,
          meta_li.len().saturating_add(1),
        );
        let bind_pair_li = txn
          .scan(&bind_range, bind_deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        for pair in bind_pair_li {
          let Some((owner, source, binding)) = parse_org_binding_org_key(&pair.key) else {
            return Err(Error::CorruptKey);
          };
          if source == 0 || binding == 0 {
            return Err(Error::CorruptKey);
          }
          if owner > last_org {
            break;
          }
          if meta_li
            .binary_search_by_key(&owner, |meta| meta.org_id)
            .is_ok()
            && binding_map.insert(owner, (source, binding)).is_some()
          {
            return Err(Error::CorruptKey);
          }
        }
      }
      let out = meta_li
        .into_iter()
        .map(|meta| {
          let binding = binding_map.get(&meta.org_id).copied();
          (meta, binding)
        })
        .collect();
      Ok((out, next))
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Inserts one engine allocation only when the row does not exist yet.
  ///
  /// Existing allocations are never overwritten, so seeding an org can add
  /// the default PostgreSQL allocation without disturbing an operator-assigned
  /// keyspace or quota.
  pub async fn ensure_allocation(
    &self,
    allocation: &EngineAllocation,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let key = engine_alloc_key(allocation.org_id, allocation.engine);
    let txn = self.begin_txn(budget).await?;
    if self.get_one_txn(&txn, &key, budget).await?.is_some() {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    let mutation =
      CatalogMutation::put(&key, &allocation.encode()?).with_cond(WriteCond::IfAbsent);
    let commit_ts = self.mutate_meta_txn(txn, vec![mutation], budget).await?;
    Ok(Some(Tso::new(commit_ts)))
  }
}
