//! Point-lookup API over the reserved metadata tables.
//!
//! The catalog is a thin transactional wrapper: it never enumerates the whole
//! namespace, so a deployment with billions of objects still performs O(1)
//! point reads for a cold table and serves hot tables from [`CatalogCache`].
//! Every compound write validates and mutates at one `start_ts`, so TiKV
//! optimistic conflict detection covers the keys it read.

use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, Error as AnydbBaseError, LeaseOwnerId, RoleId, SchemaId, ScopeId, TableId, TenantId,
  TimeoutBudget, TimeoutCeiling, strinc, tso_physical_ms,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::{
  cache::{CachedTable, CatalogCache, CatalogInvalidation},
  codec,
  error::{Error, Result},
  key::{
    FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, META_OBJECT_TABLE_END, SYS_META_VIEW,
    advisory_lock_key, advisory_lock_prefix, advisory_lock_table_prefix, cancel_signal_key,
    cancel_signal_prefix, db_key, db_tenant_prefix, ddl_shard_lease_key, gc_lease_key, is_user_oid,
    meta_object_db_prefix, meta_object_key, meta_object_schema_prefix, node_lease_key,
    node_lease_prefix, obj_db_prefix, obj_key, obj_schema_prefix, oid_db_prefix, oid_key,
    oid_value, parse_advisory_lock_key, parse_cancel_signal_key, parse_meta_object_key,
    parse_role_member_key, parse_schema_key, repl_slot_prefix, repl_snapshot_prefix, role_key,
    role_member_key, role_member_tenant_prefix, role_name_key, role_row_prefix, schema_db_prefix,
    schema_diff_db_prefix, schema_diff_key, schema_diff_prefix, schema_key, schema_ver_key,
    sub_lease_key, tenant_key, tenant_prefix,
  },
  lease::{AdvisoryLock, AdvisoryLockId, CancelSignal, DdlLease, GcLease, NodeLease, SubLease},
  model::{
    DatabaseMeta, MetaKind, MetaObject, MetaObjectKey, RoleMemberMeta, RoleMeta, SchemaDiff,
    SchemaVer, TableExtList, TableKey, TableMeta, TenantMeta,
  },
  txn::{REQUEST_SOURCE, commit_mutation_li, commit_mutation_li_at, is_cas_conflict},
};

/// Default number of tables kept resident by one core.
pub const DEFAULT_CACHE_CAP: usize = 8192;
/// Bounded page size of one catalog range scan.
const CATALOG_SCAN_BATCH: u32 = 1_024;

/// One logical key/value pair committed by the catalog.
pub type RawPair = (Vec<u8>, Vec<u8>);

/// Transactional catalog handle bound to one TiKV backend.
pub struct Catalog<B: KvClient> {
  backend: B,
  cache: CatalogCache,
}

mod coordination;
mod database;
mod meta;
mod role;
mod table;

impl<B: KvClient> Catalog<B> {
  /// Creates a catalog over `backend` with the default cache capacity.
  pub fn new(backend: B) -> Result<Self> {
    Self::with_capacity(backend, DEFAULT_CACHE_CAP)
  }

  /// Creates a catalog over `backend` with an explicit cache capacity.
  pub fn with_capacity(backend: B, cap: usize) -> Result<Self> {
    Ok(Self {
      backend,
      cache: CatalogCache::new(cap)?,
    })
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
    let got = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    Ok(got.into_iter().next().flatten())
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

  /// Commits one buffered mutation batch through the shared commit kernel.
  async fn mutate(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let fut = commit_mutation_li(&self.backend, mutation_li, primary, budget, REQUEST_SOURCE);
    Ok(Box::pin(fut).await?)
  }

  /// Commits mutations read at `start_ts`.
  async fn mutate_at(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let fut = commit_mutation_li_at(
      &self.backend,
      start_ts,
      mutation_li,
      primary,
      budget,
      REQUEST_SOURCE,
    );
    Ok(Box::pin(fut).await?)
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
    let mut cursor = begin.to_vec();
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.to_vec(),
          limit: CATALOG_SCAN_BATCH,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let cnt = pair_li.len();
      let Some((last_key, _)) = pair_li.last() else {
        break;
      };
      cursor = last_key.clone();
      cursor.push(0);
      out.extend(pair_li);
      if cnt < CATALOG_SCAN_BATCH as usize {
        break;
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
      }
      hio::maybe_yield().await;
    }
    Ok(out)
  }

  /// Evicts one table after a DDL invalidation.
  #[inline]
  pub fn invalidate(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    self.cache.apply_invalidation(msg)
  }

  /// Requires the owning database of one table at `start_ts`.
  ///
  /// The read validates the parent without taking a write lock on its row, so a
  /// concurrent database drop is detected by the transaction instead of being
  /// serialized behind every object creation in the database.
  async fn require_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if self
      .get_at(&db_key(tenant_id.get(), db_id.get()), start_ts, budget)
      .await?
      .is_none()
    {
      return Err(Error::DatabaseNotFound { tenant_id, db_id });
    }
    Ok(())
  }

  /// Requires the parent schema of one object at `start_ts`.
  ///
  /// The success path reads only the schema row, so object creation never
  /// serializes on the database row. Only a missing schema pays the extra
  /// database read needed to distinguish a missing database from a missing
  /// schema.
  async fn require_parent_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let schema_row = schema_key(tenant_id.get(), db_id.get(), schema_id.get());
    if self.get_at(&schema_row, start_ts, budget).await?.is_some() {
      return Ok(());
    }
    if self
      .get_at(&db_key(tenant_id.get(), db_id.get()), start_ts, budget)
      .await?
      .is_none()
    {
      return Err(Error::DatabaseNotFound { tenant_id, db_id });
    }
    Err(Error::SchemaNotFound {
      tenant_id,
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

/// Rejects the reserved `DatabaseId(0)` tenant-row slot.
#[inline]
fn reject_reserved_db(db_id: DatabaseId) -> Result<()> {
  if db_id.get() == 0 {
    Err(Error::ReservedDatabaseId)
  } else {
    Ok(())
  }
}

/// Extracts the policy a tenant imposes, treating a missing tenant row as
/// unlimited so bootstrap metadata can be written before its tenant exists.
#[inline]
fn tenant_policy(tenant: Option<TenantMeta>) -> (TimeoutCeiling, u32) {
  tenant.map_or((TimeoutCeiling::default(), 0), |meta| {
    (meta.timeout_ceiling, meta.max_conn)
  })
}

/// Rejects a child timeout ceiling wider than its tenant ceiling.
fn check_ceiling(child: TimeoutCeiling, tenant: TimeoutCeiling) -> Result<()> {
  child
    .validate_child(tenant)
    .map_err(|kind| Error::LimitExceedsTenant {
      kind,
      requested_ms: child.limit(kind),
      tenant_max_ms: tenant.limit(kind),
    })
}

/// Rejects a child connection cap wider than its tenant cap.
#[inline]
fn check_conn_limit(requested: u32, tenant_max: u32) -> Result<()> {
  if tenant_max > 0 && requested > tenant_max {
    Err(Error::ConnLimitExceedsTenant {
      requested,
      tenant_max,
    })
  } else {
    Ok(())
  }
}

/// Checks one role against its tenant ceiling and connection cap.
fn validate_role_limit(meta: &RoleMeta, tenant: Option<TenantMeta>) -> Result<()> {
  let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
  check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
  if meta.conn_limit < -1 {
    return Err(Error::InvalidRole {
      reason: "role connection limit must be -1 or non-negative",
    });
  }
  // A non-negative i32 always fits in u32, so only the inheritance sentinel
  // needs a conversion.
  let requested = if meta.conn_limit == -1 {
    0
  } else {
    meta.conn_limit.unsigned_abs()
  };
  check_conn_limit(requested, tenant_max_conn)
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
  if meta.pg_oid != 0 && meta.pg_oid < FIRST_USER_OID {
    return Err(Error::ReservedOid { oid: meta.pg_oid });
  }
  match meta.scope_id {
    Some(ScopeId(0)) => Err(Error::InvalidTable {
      reason: "Mode A scope id must be non-zero",
    }),
    Some(_) if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID => Err(Error::InvalidTable {
      reason: "Mode A shared template id must be >= 1024",
    }),
    None if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID => Err(Error::InvalidTable {
      reason: "Mode B needs a physical table id >= 1024",
    }),
    _ => Ok(()),
  }
}
