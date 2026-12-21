//! Incremental org, role and membership CRUD.
//!
//! Every operation touches only the rows it owns: the org primary row, its
//! unique name index, one role primary row, its name index and the two
//! membership edges. Child ACL, binding and ACL-document tables are never
//! rewritten, so a role rename can no longer erase dynamic ACL state.
//! All reads and writes of one operation share a single `start_ts`, so the
//! transaction kernel detects a concurrent writer instead of silently
//! overwriting it.

use std::time::Instant;

use anydb_base::{
  DatabaseId, EngineKind, MetaUsageDelta, OrgId, PrefixRange, RoleId, TimeoutBudget,
  TimeoutCeiling, Tso, next_key, record_meta_usage_delta,
};
use anydb_catalog::table_id_of;
use anydb_kv::{GetReq, MutOp, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{REQUEST_SOURCE, TiKvOrgStore, is_conflict, retry_cas};

mod role;
mod user;

pub(crate) use role::ORG_RBAC_INDEX_TABLE;
mod validate;

use validate::{validate_role_limit, validate_role_update};

use crate::{
  error::{Error, Result},
  key::{
    SYS_ORG, SYS_ORG_ACL, SYS_ORG_ACL_DOC, SYS_ORG_ALLOC, SYS_ORG_BINDING, SYS_ORG_DB,
    SYS_ORG_ROLE, acl_key, decode_u64_be, engine_alloc_key, org_binding_key, org_binding_org_key,
    org_binding_org_prefix, org_destroy_key, org_id_of, org_key, org_main_prefix, org_name_key,
    org_rbac_fence_key, org_role_key, org_role_member_key, org_role_member_org_prefix,
    org_role_member_prefix, org_role_member_rev_key, org_role_member_rev_prefix, org_role_name_key,
    parse_acl_key, parse_org_binding_org_key, parse_org_key, parse_role_member_key,
    platform_binding_key,
  },
  model::{EnabledEngineSet, EngineAllocation, OrgMeta, OrgMetaRow, OrgRole, RoleMember},
};

/// Rows read by one membership scan round trip.
const MEMBER_SCAN_LIMIT: u32 = 512;

fn insert_org(meta: &OrgMeta, main_key: &[u8], name_key: &[u8]) -> Result<Vec<MutationEntry>> {
  let row = OrgMetaRow {
    meta: meta.clone(),
    commit_ts: Tso::ZERO,
  };
  Ok(vec![
    MutationEntry::put(main_key, &row.encode()?).with_assertion(Assertion::NotExist),
    MutationEntry::put(name_key, &meta.org_id.get().to_be_bytes())
      .with_assertion(Assertion::NotExist),
  ])
}

/// Whether an org key belongs to a billed control-plane metadata table.
fn org_meta_table(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  matches!(
    table_id,
    SYS_ORG
      | SYS_ORG_ALLOC
      | SYS_ORG_ROLE
      | SYS_ORG_ACL
      | SYS_ORG_BINDING
      | SYS_ORG_ACL_DOC
      | SYS_ORG_DB
  )
}

/// Converts one byte count to a non-negative `i64` with saturation.
fn clamp_org_meta_byte(byte: usize) -> i64 {
  i64::try_from(byte).unwrap_or(i64::MAX)
}

/// Builds one org control-plane delta from tracked mutations and old values.
fn org_meta_delta(
  mutation_li: &[MutationEntry],
  tracked_li: &[(usize, &[u8])],
  old_li: &[Option<Vec<u8>>],
) -> Option<(OrgId, MetaUsageDelta)> {
  let org_id = tracked_li
    .iter()
    .find_map(|(_, key)| org_id_of(key))
    .or_else(|| mutation_li.iter().find_map(|entry| org_id_of(&entry.key)))?;
  let mut total = MetaUsageDelta::default();
  for ((index, _key), old) in tracked_li.iter().zip(old_li) {
    let Some(entry) = mutation_li.get(*index) else {
      continue;
    };
    let old_len = old.as_ref().map_or(0, Vec::len);
    let (byte_delta, exist_delta) = match entry.op {
      MutOp::Put => {
        let new_len = entry.key.len().saturating_add(entry.value.len());
        (
          clamp_org_meta_byte(new_len).saturating_sub(clamp_org_meta_byte(old_len)),
          i64::from(old.is_none()),
        )
      }
      MutOp::Delete if old.is_some() => {
        let old_byte = entry.key.len().saturating_add(old_len);
        (clamp_org_meta_byte(old_byte).saturating_neg(), -1)
      }
      _ => continue,
    };
    if byte_delta == 0 && exist_delta == 0 {
      continue;
    }
    total.meta_byte_delta = total.meta_byte_delta.saturating_add(byte_delta);
    total.obj_cnt_delta = total.obj_cnt_delta.saturating_add(exist_delta);
  }
  (!total.is_zero()).then_some((org_id, total))
}

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Commits one mutation list and reports its committed metadata delta.
  pub(crate) async fn mutate_meta(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let tracked_li: Vec<(usize, &[u8])> = mutation_li
      .iter()
      .enumerate()
      .filter(|(_, entry)| {
        matches!(entry.op, MutOp::Put | MutOp::Delete) && org_meta_table(entry.key.as_slice())
      })
      .map(|(index, entry)| (index, entry.key.as_slice()))
      .collect();
    let old_li = if tracked_li.is_empty() {
      Vec::new()
    } else {
      let key_li = tracked_li.iter().map(|(_, key)| (*key).to_vec()).collect();
      self
        .backend
        .get(GetReq {
          key_li,
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
        .await?
    };
    let delta = org_meta_delta(&mutation_li, &tracked_li, &old_li);
    let commit_ts = self.mutate(start_ts, mutation_li, primary, budget).await?;
    if let Some((org_id, delta)) = delta {
      record_meta_usage_delta(org_id, DatabaseId::new(0), delta);
    }
    Ok(commit_ts)
  }

  /// Upserts one org primary row and its routing-name index.
  ///
  /// A rename deletes the old index row and inserts the new one with
  /// `Assertion::NotExist`, so two nodes can never claim the same routing name.
  /// Child allocations, roles, ACLs and bindings are left untouched.
  pub async fn upsert_org(&self, meta: &OrgMeta, budget: TimeoutBudget) -> Result<Tso> {
    let org_id = meta.org_id;
    let main_key = org_key(org_id);
    let name_key = org_name_key(meta.name.as_str());
    let name_value = org_id.get().to_be_bytes();
    let start_ts = self.backend.tso().await?;
    let previous = self
      .get_one(&main_key, start_ts, budget)
      .await?
      .map(|raw| OrgMetaRow::decode(&raw))
      .transpose()?;
    if self.pending_org_destroy(org_id, budget).await? {
      return Err(Error::OrgDestroyPending { org_id });
    }
    // A stale policy editor must never resume a suspended organization.
    if previous
      .as_ref()
      .is_some_and(|row| row.meta.suspended != meta.suspended)
    {
      return Err(Error::RequestConflict);
    }
    let row = OrgMetaRow {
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
        MutationEntry::delete(&org_name_key(old.meta.name.as_str()))
          .with_assertion(Assertion::Exist),
      );
    }
    let name_owner = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?;
    if name_owner != Some(org_id.get()) {
      // `Assertion::NotExist` makes a name already owned by another org fail
      // the commit instead of silently leaving this org without an index.
      mutation_li
        .push(MutationEntry::put(&name_key, &name_value).with_assertion(Assertion::NotExist));
    }
    let commit_ts = self
      .mutate_meta(start_ts, mutation_li, &main_key, budget)
      .await?;
    Ok(Tso::new(commit_ts))
  }

  /// Inserts one org primary row and its routing-name index only when the
  /// org does not exist yet.
  ///
  /// Both rows are read at one snapshot, so a sibling bootstrap that already
  /// created the org is returned untouched instead of being overwritten.
  /// Both writes carry `Assertion::NotExist`, so a concurrent claim on either
  /// row fails the commit instead of replacing an operator policy
  /// (`timeout_ceiling`, `max_conn`, `require_tls`, `enabled_engine_set`).
  /// Child allocation, role, ACL and binding prefixes are never scanned.
  pub async fn ensure_org(&self, meta: &OrgMeta, budget: TimeoutBudget) -> Result<OrgMeta> {
    let org_id = meta.org_id;
    let main_key = org_key(org_id);
    let name_key = org_name_key(meta.name.as_str());
    let start_ts = self.backend.tso().await?;
    let main_raw = self.get_one(&main_key, start_ts, budget).await?;
    let name_owner = self
      .get_one(&name_key, start_ts, budget)
      .await?
      .map(|raw| decode_u64_be(&raw))
      .transpose()?;
    if let Some(raw) = main_raw {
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
      return Err(Error::OrgNameTaken {
        name: meta.name.to_string(),
        owner_id: OrgId::new(owner),
      });
    }
    if self.pending_org_destroy(org_id, budget).await? {
      return Err(Error::OrgDestroyPending { org_id });
    }
    let mutation_li = insert_org(meta, &main_key, &name_key)?;
    self
      .mutate_meta(start_ts, mutation_li, &main_key, budget)
      .await?;
    Ok(meta.clone())
  }

  /// Loads one org that still accepts directory writes.
  ///
  /// A pending destroy intent wins over the suspended bit so callers get the
  /// more precise diagnostic while both still reject every RBAC mutation.
  pub(super) async fn active_org_at(
    &self,
    org_id: OrgId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<OrgMeta> {
    let Some(meta) = self.org_at(org_id, ts, budget).await? else {
      return Err(Error::UnknownOrg);
    };
    if self
      .get_one(&org_destroy_key(org_id), ts, budget)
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
  pub(super) async fn bound_org_at(
    &self,
    key: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgMeta>> {
    let Some(raw) = self.get_one(key, ts, budget).await? else {
      return Ok(None);
    };
    let id = OrgId::new(decode_u64_be(&raw)?);
    self
      .org_at(id, ts, budget)
      .await?
      .map(Some)
      .ok_or(Error::CorruptKey)
  }

  pub(super) async fn org_at(
    &self,
    id: OrgId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgMeta>> {
    let Some(row) = self.get_one(&org_key(id), ts, budget).await? else {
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
    let ts = self.backend.tso().await?;
    Ok(
      self
        .bound_org_at(&org_binding_key(source, binding), ts, budget)
        .await?
        .map(|meta| meta.org_id),
    )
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
    let ts = self.backend.tso().await?;
    let page = self
      .backend
      .scan(ScanReq {
        begin: prefix,
        end,
        limit: 2,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let mut found = None;
    for (key, _) in page {
      let Some((owner, source, binding)) = parse_org_binding_org_key(&key) else {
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
    let ts = self.backend.tso().await?;
    let mut meta = self
      .bound_org_at(&key, ts, budget)
      .await?
      .ok_or(Error::UnknownOrg)?;
    let org = meta.org_id;
    if !suspended && self.pending_org_destroy(org, budget).await? {
      return Err(Error::OrgDestroyPending { org_id: org });
    }
    if meta.suspended == suspended {
      return Ok((org, Tso::new(ts)));
    }
    meta.suspended = suspended;
    let main = org_key(org);
    let row = OrgMetaRow {
      meta,
      commit_ts: Tso::ZERO,
    };
    let writes = vec![
      MutationEntry::lock(&key).with_assertion(Assertion::Exist),
      MutationEntry::put(&org_rbac_fence_key(org), &ts.to_be_bytes()),
      MutationEntry::put(&main, &row.encode()?).with_assertion(Assertion::Exist),
    ];
    let commit_ts = self.mutate_meta(ts, writes, &main, budget).await?;
    Ok((org, Tso::new(commit_ts)))
  }

  /// Allocate the identity, routing name and binding in one TiKV transaction.
  /// A retry observes the winner without reapplying defaults or granting logins.
  pub async fn ensure_bound_org(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<OrgId> {
    let key = org_binding_key(source, binding);
    let ts = self.backend.tso().await?;
    if let Some(meta) = self.bound_org_at(&key, ts, budget).await? {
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
      .push(MutationEntry::put(&key, &ts.to_be_bytes()).with_assertion(Assertion::NotExist));
    mutation_li.push(
      MutationEntry::put(&org_binding_org_key(org_id, source, binding), &[])
        .with_assertion(Assertion::NotExist),
    );
    match self.mutate_meta(ts, mutation_li, &key, budget).await {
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
    let ts = self.backend.tso().await?;
    Ok((self.org_at(org_id, ts, budget).await?, Tso::new(ts)))
  }

  /// Lists every org primary row, skipping the name index rows.
  pub async fn list_org_li(&self, budget: TimeoutBudget) -> Result<Vec<OrgMeta>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self.scan_all(org_main_prefix(), read_ts, budget).await?;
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
    let ts = self.backend.tso().await?;
    let prefix = org_main_prefix();
    let begin = after.map_or_else(|| prefix.clone(), |id| next_key(&org_key(id)));
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok((Vec::new(), None));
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
    let mut meta_li = Vec::with_capacity(limit.min(pair_li.len()));
    for (key, raw) in pair_li.into_iter().take(limit) {
      let meta = OrgMetaRow::decode(&raw)?.meta;
      if parse_org_key(&key) != Some(meta.org_id) {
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
      let bind_pair_li = self
        .backend
        .scan(ScanReq {
          begin: bind_begin,
          end: bind_end,
          limit: u32::try_from(meta_li.len() + 1).unwrap_or(u32::MAX),
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      for (key, _) in bind_pair_li {
        let Some((owner, source, binding)) = parse_org_binding_org_key(&key) else {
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
    let start_ts = self.backend.tso().await?;
    if self.get_one(&key, start_ts, budget).await?.is_some() {
      return Ok(None);
    }
    let mutation =
      MutationEntry::put(&key, &allocation.encode()?).with_assertion(Assertion::NotExist);
    let commit_ts = self
      .mutate_meta(start_ts, vec![mutation], &key, budget)
      .await?;
    Ok(Some(Tso::new(commit_ts)))
  }

  /// Grants `member.role_id` to `member.member_id` with both edges atomically.
  ///
  /// The org RBAC fence row is written in the same transaction, so concurrent
  /// inheritance writers conflict and retry instead of forming a write-skew
  /// cycle from disjoint edge locks.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let start_ts = self.backend.tso().await?;
      self.active_org_at(member.org_id, start_ts, budget).await?;
      let role_key = org_role_key(member.org_id, member.engine, member.role_id);
      let member_key = org_role_key(member.org_id, member.engine, member.member_id);
      if self.get_one(&role_key, start_ts, budget).await?.is_none() {
        return Err(Error::RoleNotFound {
          org_id: member.org_id,
          role_id: member.role_id,
        });
      }
      if self.get_one(&member_key, start_ts, budget).await?.is_none() {
        return Err(Error::RoleNotFound {
          org_id: member.org_id,
          role_id: member.member_id,
        });
      }
      if self.creates_cycle(member, start_ts, budget).await? {
        return Err(Error::InvalidRole {
          reason: "role membership cycle",
        });
      }
      let forward = org_role_member_key(
        member.org_id,
        member.engine,
        member.role_id,
        member.member_id,
      );
      let reverse = org_role_member_rev_key(
        member.org_id,
        member.engine,
        member.member_id,
        member.role_id,
      );
      let mutation_li = vec![
        MutationEntry::lock(&org_key(member.org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(member.org_id), &start_ts.to_be_bytes()),
        MutationEntry::lock(&role_key),
        MutationEntry::lock(&member_key),
        MutationEntry::put(&forward, &member.encode_flag()),
        MutationEntry::put(&reverse, &[]),
      ];
      match self
        .mutate_meta(start_ts, mutation_li, &forward, budget)
        .await
      {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Revokes one membership edge and both of its index directions.
  pub async fn revoke_role_member(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    member_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let start_ts = self.backend.tso().await?;
      self.active_org_at(org_id, start_ts, budget).await?;
      let forward = org_role_member_key(org_id, engine, role_id, member_id);
      let reverse = org_role_member_rev_key(org_id, engine, member_id, role_id);
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
        MutationEntry::delete(&forward),
        MutationEntry::delete(&reverse),
      ];
      match self
        .mutate_meta(start_ts, mutation_li, &forward, budget)
        .await
      {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Lists every membership edge of one org.
  pub async fn list_role_member_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<RoleMember>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(org_role_member_org_prefix(org_id), read_ts, budget)
      .await?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, engine, role_id, member_id, rev)) = parse_role_member_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || rev {
        return Err(Error::CorruptKey);
      }
      member_li.push(RoleMember::decode_flag(
        key_org, engine, role_id, member_id, &raw,
      )?);
    }
    Ok(member_li)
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
      let prefix = org_role_member_prefix(member.org_id, member.engine, current);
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
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    if !is_conflict(&error) {
      return Err(error);
    }
    if self
      .get_role_by_name(role.org_id, role.engine, role.name.as_str(), budget)
      .await?
      .is_some()
      || self
        .get_role(role.org_id, role.engine, role.role_id, budget)
        .await?
        .is_some()
    {
      return Err(Error::RoleExists {
        org_id: role.org_id,
        name: role.name.to_string(),
      });
    }
    Err(error)
  }

  /// Maps an alter-role conflict to the exact role diagnostic.
  async fn map_alter_role_conflict(
    &self,
    error: Error,
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    if !is_conflict(&error) {
      return Err(error);
    }
    if self
      .get_role(role.org_id, role.engine, role.role_id, budget)
      .await?
      .is_none()
    {
      return Err(Error::RoleNotFound {
        org_id: role.org_id,
        role_id: role.role_id,
      });
    }
    match self
      .get_role_by_name(role.org_id, role.engine, role.name.as_str(), budget)
      .await?
    {
      Some(other) if other.role_id != role.role_id => Err(Error::RoleExists {
        org_id: role.org_id,
        name: role.name.to_string(),
      }),
      _ => Err(error),
    }
  }
}
