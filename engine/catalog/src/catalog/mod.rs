//! Point-lookup API over the reserved metadata tables.
//!
//! The catalog is a thin transactional wrapper: it never enumerates the whole
//! namespace, so a deployment with billions of objects still performs O(1)
//! point reads for a cold table and serves hot tables from [`CatalogCache`].
//! Every compound write validates and mutates at one `start_ts`, so TiKV
//! optimistic conflict detection covers the keys it read.

use core::result::Result as CoreResult;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, Error as AnydbBaseError, LeaseOwnerId, MetaUsageCtx, MetaUsageDelta, OrgId, SchemaId,
  TableId, TimeoutBudget, TimeoutCeiling, Tso, cold_stack, next_key, strinc, tso_physical_ms,
};
use anydb_kv::{GetReq, KvClient, KvError, MutOp, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::{ID_LEN, PREFIX_LEN};
use hipstr::LocalHipStr;

use crate::{
  cache::{CachedTable, CatalogCache, CatalogInvalidation},
  error::{Error, Result},
  key::{
    CatalogNameKind, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, META_OBJECT_TABLE_END, SYS_META_DB,
    SYS_META_EXT, SYS_META_NAME, SYS_META_OBJ, SYS_META_OID, SYS_META_SCHEMA, SYS_META_VIEW,
    SYS_SCHEMA_VER, SYS_STATS, advisory_lock_table_prefix, cancel_signal_key, cancel_signal_prefix,
    db_key, db_name_key, db_norm_key, db_org_prefix, gc_lease_key, is_user_oid,
    meta_name_db_prefix, meta_name_key, meta_name_schema_prefix, meta_object_db_prefix,
    meta_object_key, meta_object_schema_prefix, node_lease_key, node_lease_prefix, obj_db_prefix,
    obj_key, oid_db_prefix, oid_key, oid_value, parse_cancel_signal_key, parse_db_key,
    parse_db_name_key, parse_meta_object_key, parse_schema_key, parse_table_lock_holder_key,
    repl_slot_prefix, repl_snapshot_prefix, schema_db_prefix, schema_diff_db_prefix,
    schema_diff_prefix, schema_key, schema_ver_key, sub_lease_key, table_id_of,
    table_lock_guard_key, table_lock_holder_key, table_lock_holder_prefix, table_scoped_name,
  },
  lease::{
    AdvisoryLock, AdvisoryLockId, CancelSignal, GcLease, LeaseOwnerKind, NodeLease, SubLease,
    decode_node_owner,
  },
  model::{
    DatabaseMeta, MetaKind, MetaObject, MetaObjectKey, OrgPolicy, SchemaDiff, SchemaVer,
    TableExtList, TableKey, TableMeta,
  },
  txn::{REQUEST_SOURCE, commit_mutation_li_at, is_cas_conflict},
};

/// Default number of tables kept resident by one core.
pub const DEFAULT_CACHE_CAP: usize = 8192;
/// Largest row count of one catalog range scan page.
pub const CATALOG_SCAN_PAGE_ROW_MAX: u32 = 1_024;
/// Key and value byte budget of one catalog range scan page.
pub const CATALOG_SCAN_PAGE_BYTE_MAX: usize = 256 * 1_024;
/// Bounded retries when a concurrent writer wins the single-key CAS.
const UPDATE_CONFLICT_RETRY_MAX: u32 = 16;

/// One logical key/value pair committed by the catalog.
pub type RawPair = (Vec<u8>, Vec<u8>);

/// Scans one bounded page of a logical range at a fixed snapshot timestamp.
///
/// Both row count and payload bytes are bounded independently of the caller's
/// logical result size. Because the byte budget may stop a page before its row
/// cap, a non-empty page always carries the successor of its last key; only an
/// empty follow-up page ends the stream.
pub async fn scan_range_page<B: KvClient>(
  backend: &B,
  begin: Vec<u8>,
  end: Vec<u8>,
  ts: u64,
  limit: u32,
  budget: TimeoutBudget,
) -> Result<(Vec<RawPair>, Option<Vec<u8>>)> {
  scan_range_page_req(
    backend,
    ScanReq {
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
    },
  )
  .await
}

/// Scans one bounded page from a prepared request.
///
/// The row and byte bounds override the caller's logical limit while keeping
/// the request's snapshot and routing fixed.
pub async fn scan_range_page_req<B: KvClient>(
  backend: &B,
  mut req: ScanReq,
) -> Result<(Vec<RawPair>, Option<Vec<u8>>)> {
  req.limit = req.limit.clamp(1, CATALOG_SCAN_PAGE_ROW_MAX);
  let pair_li = backend.scan_byte(req, CATALOG_SCAN_PAGE_BYTE_MAX).await?;
  let next = pair_li.last().map(|(key, _)| next_key(key));
  Ok((pair_li, next))
}

/// Transactional catalog handle bound to one TiKV backend.
pub struct Catalog<B: KvClient> {
  backend: B,
  cache: CatalogCache,
  /// Per-instance scopes verified to have neither guard nor holder rows.
  table_lock_empty: table_lock::TableLockEmptyCache,
  /// Optional explicit metadata usage destination of committed catalog mutations.
  meta_usage: Option<MetaUsageCtx>,
}

/// Whether a catalog key belongs to a billed metadata table.
fn catalog_meta_table(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  matches!(
    table_id,
    SYS_META_DB | SYS_META_SCHEMA | SYS_META_OBJ | SYS_META_OID | SYS_META_NAME | SYS_META_VIEW
      ..=SYS_META_EXT | SYS_SCHEMA_VER | SYS_STATS
  )
}

/// Reads one big-endian `u64` from `raw` without allocating.
fn read_key_u64(raw: &[u8], offset: usize) -> Option<u64> {
  let bytes: [u8; ID_LEN] = raw
    .get(offset..offset.saturating_add(ID_LEN))?
    .try_into()
    .ok()?;
  Some(u64::from_be_bytes(bytes))
}

/// Resolves the `(org, database)` owner encoded in one metadata key.
fn catalog_meta_owner(key: &[u8]) -> Option<(OrgId, DatabaseId)> {
  let table_id = table_id_of(key)?;
  let raw = key.get(PREFIX_LEN..)?;
  let (org_id, db_id) = match table_id {
    SYS_META_DB => {
      if let Some((org_id, db_id)) = parse_db_key(key) {
        (org_id, db_id)
      } else if let Some((org_id, _)) = parse_db_name_key(key) {
        (org_id, 0)
      } else {
        (
          read_key_u64(raw, 1)?,
          read_key_u64(raw, 1 + ID_LEN).unwrap_or(0),
        )
      }
    }
    SYS_META_SCHEMA
    | SYS_META_OBJ
    | SYS_META_OID
    | SYS_META_NAME
    | SYS_META_VIEW..=SYS_META_EXT
    | SYS_SCHEMA_VER
    | SYS_STATS => (
      read_key_u64(raw, 0)?,
      read_key_u64(raw, ID_LEN).unwrap_or(0),
    ),
    _ => return None,
  };
  Some((OrgId::new(org_id), DatabaseId::new(db_id)))
}

/// Converts one byte count to a non-negative `i64` with saturation.
fn clamp_meta_byte(byte: usize) -> i64 {
  i64::try_from(byte).unwrap_or(i64::MAX)
}

/// Builds grouped metadata deltas from tracked mutations and their old values.
fn catalog_meta_delta_li(
  mutation_li: &[MutationEntry],
  tracked_li: &[(usize, &[u8])],
  old_li: &[Option<Vec<u8>>],
) -> Vec<(OrgId, DatabaseId, MetaUsageDelta)> {
  let mut out: Vec<(OrgId, DatabaseId, MetaUsageDelta)> = Vec::new();
  for ((index, key), old) in tracked_li.iter().zip(old_li) {
    let Some(entry) = mutation_li.get(*index) else {
      continue;
    };
    let Some((org_id, db_id)) = catalog_meta_owner(key) else {
      continue;
    };
    let old_len = old.as_ref().map_or(0, Vec::len);
    let old_byte = if old.is_some() {
      entry.key.len().saturating_add(old_len)
    } else {
      0
    };
    let (byte_delta, exist_delta) = match entry.op {
      MutOp::Put => {
        let new_len = entry.key.len().saturating_add(entry.value.len());
        (
          clamp_meta_byte(new_len).saturating_sub(clamp_meta_byte(old_byte)),
          i64::from(old.is_none()),
        )
      }
      MutOp::Delete if old.is_some() => (clamp_meta_byte(old_byte).saturating_neg(), -1),
      _ => continue,
    };
    if byte_delta == 0 && exist_delta == 0 {
      continue;
    }
    let table_id = table_id_of(key);
    let mut delta = MetaUsageDelta::new(byte_delta, 0, 0, 0);
    if exist_delta != 0 {
      if table_id == Some(SYS_META_OBJ) {
        delta.table_cnt_delta = exist_delta;
      } else if matches!(table_id, Some(SYS_META_VIEW..=SYS_META_EXT)) {
        delta.obj_cnt_delta = exist_delta;
      }
    }
    if let Some((_, _, total)) = out
      .iter_mut()
      .find(|(org, db, _)| *org == org_id && *db == db_id)
    {
      total.add(delta);
    } else {
      out.push((org_id, db_id, delta));
    }
  }
  out
}

pub use database::{DatabasePhysTableAlloc, RenameDatabaseReq};
mod cancel;
mod coordination;
mod database;
mod meta;
mod table;
mod table_lock;
mod table_lock_cache;
pub use table_lock_cache::decode_table_lock_guard_mask;

impl<B: KvClient> Catalog<B> {
  /// Creates an unmetered catalog over `backend` with the default cache capacity.
  ///
  /// Prefer [`Self::with_meta_usage`] for production writers or the explicit
  /// [`Self::without_metering`] constructor when metadata accounting is known
  /// to be unnecessary.
  pub fn new(backend: B) -> Result<Self> {
    Self::without_metering(backend)
  }

  /// Creates an unmetered catalog over `backend` with an explicit cache capacity.
  ///
  /// Prefer [`Self::with_capacity_and_meta_usage`] for production writers.
  pub fn with_capacity(backend: B, cap: usize) -> Result<Self> {
    Self::without_metering_with_capacity(backend, cap)
  }

  /// Creates a catalog over `backend` with an explicit metadata usage context.
  pub fn with_meta_usage(backend: B, meta_usage: MetaUsageCtx) -> Result<Self> {
    Self::with_capacity_and_meta_usage(backend, DEFAULT_CACHE_CAP, meta_usage)
  }

  /// Creates a catalog with an explicit cache capacity and metadata context.
  pub fn with_capacity_and_meta_usage(
    backend: B,
    cap: usize,
    meta_usage: MetaUsageCtx,
  ) -> Result<Self> {
    Self::with_optional_meta_usage(backend, cap, Some(meta_usage))
  }

  /// Creates a catalog explicitly opting out of metadata usage recording.
  pub fn without_metering(backend: B) -> Result<Self> {
    Self::without_metering_with_capacity(backend, DEFAULT_CACHE_CAP)
  }

  /// Creates a catalog with explicit cache capacity and no metadata recording.
  pub fn without_metering_with_capacity(backend: B, cap: usize) -> Result<Self> {
    Self::with_optional_meta_usage(backend, cap, None)
  }

  fn with_optional_meta_usage(
    backend: B,
    cap: usize,
    meta_usage: Option<MetaUsageCtx>,
  ) -> Result<Self> {
    Ok(Self {
      backend,
      cache: CatalogCache::new(cap)?,
      table_lock_empty: table_lock::TableLockEmptyCache::default(),
      meta_usage,
    })
  }

  /// Borrows the metadata usage context receiving committed catalog deltas.
  #[inline]
  pub fn meta_usage(&self) -> Option<&MetaUsageCtx> {
    self.meta_usage.as_ref()
  }

  /// Borrows the storage backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Borrows the per-core cache.
  #[inline]
  pub fn cache(&self) -> &CatalogCache {
    &self.cache
  }

  /// Reads one logical key at a fresh snapshot.
  pub async fn get_raw(&self, key: &[u8], budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let ts = self.backend.tso().await?;
    self.get_at(key, ts, budget).await
  }

  /// Reads one logical key at an existing snapshot.
  async fn get_at(&self, key: &[u8], ts: u64, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let got = self.get_li_at(&[key], ts, budget).await?;
    Ok(got.into_iter().next().flatten())
  }

  /// Batch-reads a slice of logical keys at one existing snapshot.
  async fn get_li_at(
    &self,
    key_li: &[&[u8]],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let raw_key_li = key_li.iter().map(|key| (*key).to_vec()).collect();
    Ok(
      self
        .backend
        .get(GetReq {
          key_li: raw_key_li,
          ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
        .await?,
    )
  }

  /// Writes one logical key through a one-key TiKV transaction.
  pub async fn put_raw(&self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> Result<()> {
    self
      .put_raw_li(&[(key.to_vec(), value.to_vec())], budget)
      .await
  }

  /// Writes a batch of logical keys in one TiKV transaction.
  pub async fn put_raw_li(&self, pair_li: &[RawPair], budget: TimeoutBudget) -> Result<()> {
    let Some((primary, _)) = pair_li.first() else {
      return Ok(());
    };
    let mutation_li = pair_li
      .iter()
      .map(|(key, value)| MutationEntry::put(key, value))
      .collect();
    self.mutate(mutation_li, primary, budget).await.map(|_| ())
  }

  /// Deletes a batch of logical keys in one TiKV transaction.
  pub async fn delete_raw_li(&self, key_li: &[Vec<u8>], budget: TimeoutBudget) -> Result<()> {
    let Some(primary) = key_li.first() else {
      return Ok(());
    };
    let mutation_li = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    self.mutate(mutation_li, primary, budget).await.map(|_| ())
  }

  /// Atomically applies one read-modify-write to a single logical key.
  ///
  /// The read and the conditional write share one `start_ts`, so TiKV
  /// optimistic conflict detection fences a concurrent writer instead of
  /// letting this caller overwrite a newer value. `update` maps the observed
  /// value to the next one (`None` deletes the key); a bounded retry loop
  /// replays it after an optimistic conflict.
  pub async fn update_raw_with_retry<E, F>(
    &self,
    key: &[u8],
    budget: TimeoutBudget,
    mut update: F,
  ) -> CoreResult<(), E>
  where
    E: From<Error>,
    F: FnMut(Option<&[u8]>) -> CoreResult<Option<Vec<u8>>, E>,
  {
    let mut attempt = 0_u32;
    loop {
      // A conflict retry must consume the caller's deadline instead of
      // issuing another round trip after the statement already expired.
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(E::from(Error::Kv(KvError::Base(AnydbBaseError::Timeout(
          kind,
        )))));
      }
      let start_ts = self
        .backend
        .tso()
        .await
        .map_err(Error::from)
        .map_err(E::from)?;
      let current = self.get_at(key, start_ts, budget).await.map_err(E::from)?;
      let next = update(current.as_deref())?;
      if next.as_deref() == current.as_deref() {
        return Ok(());
      }
      let entry = match &next {
        Some(value) => MutationEntry::put(key, value),
        None => MutationEntry::delete(key),
      };
      let entry = if current.is_some() {
        entry.with_assertion(Assertion::Exist)
      } else {
        entry.with_assertion(Assertion::NotExist)
      };
      match self.mutate_at(start_ts, vec![entry], key, budget).await {
        Ok(_) => return Ok(()),
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt < UPDATE_CONFLICT_RETRY_MAX => {
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
        }
        Err(err) => return Err(E::from(err)),
      }
    }
  }

  /// Commits one buffered mutation batch through the shared commit kernel.
  async fn mutate(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let start_ts = self.backend.tso().await?;
    self.mutate_at(start_ts, mutation_li, primary, budget).await
  }

  /// Commits mutations read at `start_ts`.
  async fn mutate_at(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let delta_li = if self.meta_usage.is_some() {
      let tracked_li: Vec<(usize, &[u8])> = mutation_li
        .iter()
        .enumerate()
        .filter(|(_, entry)| {
          matches!(entry.op, MutOp::Put | MutOp::Delete) && catalog_meta_table(entry.key.as_slice())
        })
        .map(|(index, entry)| (index, entry.key.as_slice()))
        .collect();
      let mut read_key_li: Vec<&[u8]> = Vec::new();
      let mut read_slot_li: Vec<usize> = Vec::new();
      for (slot, (index, key)) in tracked_li.iter().enumerate() {
        let entry = mutation_li.get(*index);
        if entry.is_some_and(|entry| {
          entry.op == MutOp::Put && entry.assertion == Some(Assertion::NotExist)
        }) {
          continue;
        }
        read_key_li.push(*key);
        read_slot_li.push(slot);
      }
      let read_li = if read_key_li.is_empty() {
        Vec::new()
      } else {
        self.get_li_at(&read_key_li, start_ts, budget).await?
      };
      let mut old_li = vec![None; tracked_li.len()];
      for (slot, value) in read_slot_li.into_iter().zip(read_li) {
        if let Some(old) = old_li.get_mut(slot) {
          *old = value;
        }
      }
      catalog_meta_delta_li(&mutation_li, &tracked_li, &old_li)
    } else {
      Vec::new()
    };
    let fut = commit_mutation_li_at(
      &self.backend,
      start_ts,
      mutation_li,
      primary,
      budget,
      REQUEST_SOURCE,
    );
    let commit_ts = cold_stack(fut).await?;
    if let Some(meta_usage) = &self.meta_usage {
      for (org_id, db_id, delta) in delta_li {
        meta_usage.record(org_id, db_id, delta);
      }
    }
    Ok(commit_ts)
  }

  /// Scans one logical range at a fresh snapshot.
  async fn scan_raw(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    budget: TimeoutBudget,
  ) -> Result<Vec<RawPair>> {
    let ts = self.backend.tso().await?;
    self.scan_at(&begin, &end, ts, budget).await
  }

  /// Scans one logical range at an existing snapshot, paging by a bounded
  /// batch so a large directory is never silently truncated.
  async fn scan_at(
    &self,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<RawPair>> {
    let mut out = Vec::new();
    let mut stream = self.backend.scan_byte_stream(
      ScanReq {
        begin: begin.to_vec(),
        end: end.to_vec(),
        limit: CATALOG_SCAN_PAGE_ROW_MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      },
      CATALOG_SCAN_PAGE_BYTE_MAX,
    );
    loop {
      let pair_li = self.backend.scan_byte_stream_next(&mut stream).await?;
      if pair_li.is_empty() {
        break;
      }
      out.extend(pair_li);
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
      }
      hio::maybe_yield().await;
    }
    Ok(out)
  }

  /// Scans at most `limit` rows of one logical range at an existing snapshot.
  ///
  /// Returns the page and its next cursor; `None` means the range is
  /// exhausted. The page is bounded in rows and payload bytes.
  pub async fn scan_page_at(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    ts: u64,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(Vec<RawPair>, Option<Vec<u8>>)> {
    scan_range_page(&self.backend, begin, end, ts, limit, budget).await
  }

  /// Evicts one table after a DDL invalidation.
  #[inline]
  pub fn invalidate(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    self.cache.apply_invalidation(msg)
  }

  /// Requires the parent schema of one object at `start_ts`.
  ///
  /// The success path reads only the schema row, so object creation never
  /// serializes on the database row. Only a missing schema pays the extra
  /// database read needed to distinguish a missing database from a missing
  /// schema.
  async fn require_parent_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let schema_row = schema_key(org_id.get(), db_id.get(), schema_id.get());
    if self.get_at(&schema_row, start_ts, budget).await?.is_some() {
      return Ok(());
    }
    if self
      .get_at(&db_key(org_id.get(), db_id.get()), start_ts, budget)
      .await?
      .is_none()
    {
      return Err(Error::DatabaseNotFound { org_id, db_id });
    }
    Err(Error::SchemaNotFound {
      org_id,
      db_id,
      schema_id,
    })
  }
}

/// Rejects a non-positive coordination lease TTL.
#[inline]
fn check_ttl(ttl_ms: u64) -> Result<()> {
  if ttl_ms == 0 {
    Err(Error::InvalidLeaseTtl { ttl_ms })
  } else {
    Ok(())
  }
}

/// Rejects the reserved `DatabaseId(0)` org-row slot.
#[inline]
fn reject_reserved_db(db_id: DatabaseId) -> Result<()> {
  if db_id.get() == 0 {
    Err(Error::ReservedDatabaseId)
  } else {
    Ok(())
  }
}

/// Rejects a child timeout ceiling wider than its org ceiling.
fn check_ceiling(child: TimeoutCeiling, org: TimeoutCeiling) -> Result<()> {
  child
    .validate_child(org)
    .map_err(|kind| Error::LimitExceedsOrg {
      kind,
      requested_ms: child.limit(kind),
      org_max_ms: org.limit(kind),
    })
}

/// Rejects a child connection cap wider than its org cap.
#[inline]
fn check_conn_limit(requested: u32, org_max: u32) -> Result<()> {
  if org_max > 0 && requested > org_max {
    Err(Error::ConnLimitExceedsOrg { requested, org_max })
  } else {
    Ok(())
  }
}

/// Rejects descriptors that violate the Mode A/B layout or column ordering.
fn validate_table(meta: &TableMeta) -> Result<()> {
  if meta.column_li.iter().any(|col| col.col_id.get() < 1) {
    return Err(Error::InvalidTable {
      reason: "column ids must be >= 1",
    });
  }
  if !meta
    .column_li
    .windows(2)
    .all(|pair| pair[0].col_id < pair[1].col_id)
  {
    return Err(Error::InvalidTable {
      reason: "columns must be strictly ordered by ascending column id",
    });
  }
  for index in &meta.index_li {
    if !index.key_attr_li.is_empty() && index.key_attr_li.len() != index.key_col_li.len() {
      return Err(Error::InvalidTable {
        reason: "index key attributes must align with key columns",
      });
    }
  }
  let _ = meta.handle_layout()?;
  if meta.pg_oid != 0 && meta.pg_oid < FIRST_USER_OID {
    return Err(Error::ReservedOid { oid: meta.pg_oid });
  }
  if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidTable {
      reason: "table needs a physical table id >= 1024",
    });
  }
  Ok(())
}
