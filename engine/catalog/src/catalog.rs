//! Point-lookup API over the reserved metadata tables.
//!
//! The catalog is a thin transactional wrapper: it never enumerates the whole
//! namespace, so a deployment with billions of objects still performs O(1)
//! point reads for a cold table and serves hot tables from [`CatalogCache`].
//! Every compound write validates and mutates at one `start_ts`, so TiKV
//! optimistic conflict detection covers the keys it read.

use std::{cell::Cell, rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, LeaseOwnerId, RoleId, SchemaId, ScopeId, TableId, TenantId, TimeoutBudget,
  TimeoutCeiling, strinc,
};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::{
  cache::{CachedTable, CatalogCache, CatalogInvalidation},
  codec,
  error::{Error, Result},
  key::{
    FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, advisory_lock_key, cancel_signal_key, conn_lease_key,
    db_key, db_tenant_prefix, ddl_lease_key, gc_lease_key, is_user_oid, node_lease_key,
    node_lease_prefix, obj_db_prefix, obj_key, oid_db_prefix, oid_key, oid_value,
    parse_role_member_key, role_key, role_member_key, role_member_tenant_prefix, role_name_key,
    role_row_prefix, schema_db_prefix, schema_diff_key, schema_diff_prefix, schema_ver_key,
    sub_lease_key, tenant_key, tenant_prefix,
  },
  model::{
    AdvisoryLock, CancelSignal, ConnLease, DatabaseMeta, DdlLease, GcLease, NodeLease,
    RoleMemberMeta, RoleMeta, SchemaDiff, SchemaVer, SubLease, TableExtList, TableKey, TableMeta,
    TenantMeta, tso_physical_ms,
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
  budget: Cell<TimeoutBudget>,
}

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
      budget: Cell::new(TimeoutBudget::empty()),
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

  /// Installs the statement budget used by every following catalog RPC.
  #[inline]
  pub fn set_budget(&self, budget: TimeoutBudget) {
    self.budget.set(budget);
  }

  /// Current statement budget of this catalog handle.
  #[inline]
  pub fn budget(&self) -> TimeoutBudget {
    self.budget.get()
  }

  /// Reads one logical key at a fresh snapshot.
  pub async fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let ts = self.backend.tso().await?;
    self.get_at(key, ts).await
  }

  /// Reads one logical key at an existing snapshot.
  async fn get_at(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>> {
    let got = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget: self.budget.get(),
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    Ok(got.into_iter().next().flatten())
  }

  /// Writes one logical key through a one-key TiKV transaction.
  pub async fn put_raw(&self, key: &[u8], value: &[u8]) -> Result<()> {
    self.put_raw_li(&[(key.to_vec(), value.to_vec())]).await
  }

  /// Writes a batch of logical keys in one TiKV transaction.
  pub async fn put_raw_li(&self, pair_li: &[RawPair]) -> Result<()> {
    let Some((primary, _)) = pair_li.first() else {
      return Ok(());
    };
    let mutation_li = pair_li
      .iter()
      .map(|(key, value)| MutationEntry::put(key, value))
      .collect();
    self.mutate(mutation_li, primary).await.map(|_| ())
  }

  /// Deletes a batch of logical keys in one TiKV transaction.
  pub async fn delete_raw_li(&self, key_li: &[Vec<u8>]) -> Result<()> {
    let Some(primary) = key_li.first() else {
      return Ok(());
    };
    let mutation_li = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    self.mutate(mutation_li, primary).await.map(|_| ())
  }

  /// Commits one buffered mutation batch through the shared commit kernel.
  async fn mutate(&self, mutation_li: Vec<MutationEntry>, primary: &[u8]) -> Result<u64> {
    let fut = commit_mutation_li(&self.backend, mutation_li, primary, self.budget.get());
    Ok(Box::pin(fut).await?)
  }

  /// Commits mutations read at `start_ts`.
  async fn mutate_at(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
  ) -> Result<u64> {
    let fut = commit_mutation_li_at(
      &self.backend,
      start_ts,
      mutation_li,
      primary,
      self.budget.get(),
    );
    Ok(Box::pin(fut).await?)
  }

  /// Scans one logical range at a fresh snapshot.
  async fn scan_raw(&self, begin: Vec<u8>, end: Vec<u8>) -> Result<Vec<RawPair>> {
    let ts = self.backend.tso().await?;
    self.scan_at(&begin, &end, ts).await
  }

  /// Scans one logical range at an existing snapshot, paging by a bounded
  /// batch so a large directory is never silently truncated.
  async fn scan_at(&self, begin: &[u8], end: &[u8], ts: u64) -> Result<Vec<RawPair>> {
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
          budget: self.budget.get(),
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
    }
    Ok(out)
  }

  /// Registers a user OID pointing at one logical object.
  ///
  /// Bootstrap OIDs (`1..=16383`) are rejected here, so a caller can never
  /// silently overwrite a builtin object.
  pub async fn register_oid(
    &self,
    tenant_id: u64,
    db_id: u64,
    oid: u32,
    schema_id: u64,
    table_id: u64,
  ) -> Result<()> {
    if !is_user_oid(oid) {
      return Err(Error::ReservedOid { oid });
    }
    let key = oid_key(tenant_id, db_id, oid);
    let value = oid_value(tenant_id, db_id, schema_id, table_id);
    let mutation_li = vec![
      MutationEntry::lock(&db_key(tenant_id, db_id)),
      MutationEntry::put(&key, &value),
    ];
    self.mutate(mutation_li, &key).await.map(|_| ())
  }

  /// Resolves a user OID to its exact object key.
  pub async fn lookup_oid(&self, tenant_id: u64, db_id: u64, oid: u32) -> Result<Option<Vec<u8>>> {
    self.get_raw(&oid_key(tenant_id, db_id, oid)).await
  }

  /// Publishes one full table descriptor and its reverse OID row atomically.
  pub async fn register_table(&self, meta: &TableMeta, catalog_epoch: u64) -> Result<()> {
    self
      .register_table_with_ext(meta, catalog_epoch, &TableExtList::default())
      .await
  }

  /// Publishes one table descriptor with its dialect extension records.
  ///
  /// A zero `pg_oid` marks a non-PG engine object, so no reverse OID row is
  /// written and MariaDB/Oracle can reuse the same catalog.
  pub async fn register_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
  ) -> Result<()> {
    validate_table(meta)?;
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(key);
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    // Locking the owning database row makes a concurrent `delete_database`
    // conflict instead of leaving this object as an orphan.
    let mut mutation_li = vec![
      MutationEntry::lock(&db_key(meta.tenant_id.get(), meta.db_id.get())),
      MutationEntry::put(&obj, &meta.encode_with_ext(catalog_epoch, ext_li)?),
    ];
    if meta.pg_oid != 0 {
      mutation_li.push(MutationEntry::put(
        &oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.tenant_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
    self.mutate(mutation_li, &obj).await?;
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(())
  }

  /// Loads one full table descriptor, serving hot entries from the L1 cache.
  pub async fn get_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
  ) -> Result<Option<TableMeta>> {
    Ok(
      self
        .get_table_with_ext(tenant_id, db_id, schema_id, table_id)
        .await?
        .map(|(meta, _)| meta),
    )
  }

  /// Loads one full table descriptor together with its dialect extensions.
  pub async fn get_table_with_ext(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let key = TableKey::new(tenant_id, db_id, schema_id, table_id);
    if let Some(cached) = self.cache.get_cached(key) {
      return Ok(Some(((*cached.meta).clone(), cached.ext_li.clone())));
    }
    let observed = self.cache.observed_epoch(key);
    let raw = self
      .get_raw(&obj_key(
        tenant_id.get(),
        db_id.get(),
        schema_id.get(),
        table_id.get(),
      ))
      .await?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    let (meta, ext_li) = TableMeta::decode_with_ext(&raw)?;
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(Some((meta, ext_li)))
  }

  /// Loads one table descriptor as a shared handle without a deep copy.
  pub async fn get_table_rc(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
  ) -> Result<Option<Rc<TableMeta>>> {
    let key = TableKey::new(tenant_id, db_id, schema_id, table_id);
    if let Some(meta) = self.cache.get(key) {
      return Ok(Some(meta));
    }
    Ok(
      self
        .get_table(tenant_id, db_id, schema_id, table_id)
        .await?
        .map(Rc::new),
    )
  }

  /// Lists every tenant descriptor persisted in `SYS_META_DB`.
  pub async fn list_tenant_li(&self) -> Result<Vec<TenantMeta>> {
    let begin = tenant_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut tenant_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      tenant_li.push(TenantMeta::decode(&raw)?);
    }
    Ok(tenant_li)
  }

  /// Lists every database descriptor belonging to `tenant_id`.
  pub async fn list_database_li(&self, tenant_id: TenantId) -> Result<Vec<DatabaseMeta>> {
    let begin = db_tenant_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut db_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      db_li.push(DatabaseMeta::decode(&raw)?);
    }
    Ok(db_li)
  }

  /// Lists every table descriptor belonging to `(tenant_id, db_id)`.
  pub async fn list_table_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<Vec<TableMeta>> {
    let begin = obj_db_prefix(tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      table_li.push(TableMeta::decode(&raw)?);
    }
    Ok(table_li)
  }

  /// Publishes one database descriptor.
  ///
  /// `DatabaseId(0)` is rejected because the tenant row lives in the same
  /// system table with its own marker and must never be overwritten.
  pub async fn register_database(&self, tenant_id: TenantId, meta: &DatabaseMeta) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&db_row_key, &meta.encode()?),
    ];
    self.mutate_at(start_ts, mutation_li, &db_row_key).await?;
    Ok(())
  }

  /// Loads one database descriptor.
  pub async fn get_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<Option<DatabaseMeta>> {
    reject_reserved_db(db_id)?;
    let raw = self.get_raw(&db_key(tenant_id.get(), db_id.get())).await?;
    raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()
  }

  /// Deletes one database descriptor plus every schema, object and reverse-OID
  /// row that belongs to it.
  ///
  /// Every prefix is scanned at one `start_ts` and the database row is locked
  /// in the same transaction, so a concurrent object creation either conflicts
  /// or is removed; the local cache is evicted after commit.
  pub async fn delete_database(&self, tenant_id: TenantId, db_id: DatabaseId) -> Result<()> {
    reject_reserved_db(db_id)?;
    let start_ts = self.backend.tso().await?;
    let db_row_key = db_key(tenant_id.get(), db_id.get());
    let mut mutation_li = vec![MutationEntry::delete(&db_row_key)];
    mutation_li.push(MutationEntry::delete(&schema_ver_key(
      tenant_id.get(),
      db_id.get(),
    )));
    for begin in [
      schema_db_prefix(tenant_id.get(), db_id.get()),
      schema_diff_prefix(tenant_id.get(), db_id.get()),
      obj_db_prefix(tenant_id.get(), db_id.get()),
      oid_db_prefix(tenant_id.get(), db_id.get()),
    ] {
      let end = strinc(&begin).ok_or(Error::CorruptKey)?;
      for (key, _) in self.scan_at(&begin, &end, start_ts).await? {
        mutation_li.push(MutationEntry::delete(&key));
      }
    }
    self.mutate_at(start_ts, mutation_li, &db_row_key).await?;
    self.cache.remove_db(tenant_id.get(), db_id.get());
    Ok(())
  }

  /// Publishes one tenant descriptor.
  pub async fn register_tenant(&self, meta: &TenantMeta) -> Result<()> {
    self
      .put_raw(&tenant_key(meta.tenant_id.get()), &meta.encode()?)
      .await
  }

  /// Loads one tenant descriptor.
  pub async fn get_tenant(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    let raw = self.get_raw(&tenant_key(tenant_id.get())).await?;
    raw.map(|raw| TenantMeta::decode(&raw)).transpose()
  }

  /// Replaces one tenant descriptor, including its timeout and connection
  /// ceilings.
  pub async fn update_tenant(&self, meta: &TenantMeta) -> Result<()> {
    self.register_tenant(meta).await
  }

  /// Publishes one database descriptor after checking it against its tenant
  /// in the same snapshot and locking the tenant row against concurrent
  /// tightening.
  pub async fn update_database(&self, tenant_id: TenantId, meta: &DatabaseMeta) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&db_row_key, &meta.encode()?),
    ];
    self.mutate_at(start_ts, mutation_li, &db_row_key).await?;
    Ok(())
  }

  /// Creates one tenant-scoped role and its name index atomically.
  pub async fn create_role(&self, meta: &RoleMeta) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(meta.tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    validate_role_limits(meta, tenant)?;
    let name_value = codec::encode_role_name(meta.role_id);
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(
        &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
        &name_value,
      )
      .with_assertion(Assertion::NotExist),
    ];
    match self.mutate_at(start_ts, mutation_li, &role_row_key).await {
      Ok(_) => Ok(()),
      Err(err) => self.map_create_role_conflict(err, meta).await,
    }
  }

  /// Replaces one role descriptor and keeps the name index consistent.
  pub async fn alter_role(&self, meta: &RoleMeta) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let old = self
      .get_at(&role_row_key, start_ts)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()?
      .ok_or(Error::RoleNotFound {
        tenant_id: meta.tenant_id,
        role_id: meta.role_id,
      })?;
    let tenant_row_key = tenant_key(meta.tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    validate_role_limits(meta, tenant)?;
    let renamed = old.name.as_str() != meta.name.as_str();
    let mut mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::Exist),
    ];
    if renamed {
      let old_name_key = role_name_key(meta.tenant_id.get(), old.name.as_str());
      let old_owner = self
        .get_at(&old_name_key, start_ts)
        .await?
        .map(|raw| codec::decode_role_name(&raw))
        .transpose()?;
      if old_owner == Some(meta.role_id) {
        // Protecting the old index row keeps a concurrent rename from leaving
        // an orphan alias behind.
        mutation_li.push(MutationEntry::delete(&old_name_key).with_assertion(Assertion::Exist));
      }
      mutation_li.push(
        MutationEntry::put(
          &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
          &codec::encode_role_name(meta.role_id),
        )
        .with_assertion(Assertion::NotExist),
      );
    }
    match self.mutate_at(start_ts, mutation_li, &role_row_key).await {
      Ok(_) => Ok(()),
      Err(err) => self.map_alter_role_conflict(err, meta).await,
    }
  }

  /// Drops one role, its name index row and every membership row that names it.
  pub async fn drop_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let role_row_key = role_key(tenant_id.get(), role_id.get());
    let Some(role) = self
      .get_at(&role_row_key, start_ts)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()?
    else {
      return Ok(());
    };
    let name_key = role_name_key(tenant_id.get(), role.name.as_str());
    let owns_name = self
      .get_at(&name_key, start_ts)
      .await?
      .map(|raw| codec::decode_role_name(&raw))
      .transpose()?
      .is_some_and(|owner| owner == role_id);
    let mut mutation_li = vec![MutationEntry::delete(&role_row_key)];
    if owns_name {
      mutation_li.push(MutationEntry::delete(&name_key));
    }
    let member_begin = role_member_tenant_prefix(tenant_id.get());
    let member_end = strinc(&member_begin).ok_or(Error::CorruptKey)?;
    for (key, _) in self.scan_at(&member_begin, &member_end, start_ts).await? {
      if let Some((_, member, grant)) = parse_role_member_key(&key)
        && (member == role_id.get() || grant == role_id.get())
      {
        mutation_li.push(MutationEntry::delete(&key));
      }
    }
    self.mutate_at(start_ts, mutation_li, &role_row_key).await?;
    Ok(())
  }

  /// Loads one role by identifier.
  pub async fn get_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<Option<RoleMeta>> {
    let raw = self
      .get_raw(&role_key(tenant_id.get(), role_id.get()))
      .await?;
    raw.map(|raw| RoleMeta::decode(&raw)).transpose()
  }

  /// Resolves a role name inside one tenant through the name index at one
  /// snapshot.
  pub async fn get_role_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
  ) -> Result<Option<RoleMeta>> {
    let ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_at(&role_name_key(tenant_id.get(), name), ts)
      .await?
    else {
      return Ok(None);
    };
    let role_id = codec::decode_role_name(&raw)?;
    self
      .get_at(&role_key(tenant_id.get(), role_id.get()), ts)
      .await?
      .map(|raw| RoleMeta::decode(&raw))
      .transpose()
  }

  /// Lists every role of one tenant.
  pub async fn list_role_li(&self, tenant_id: TenantId) -> Result<Vec<RoleMeta>> {
    let begin = role_row_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut role_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      role_li.push(RoleMeta::decode(&raw)?);
    }
    Ok(role_li)
  }

  /// Grants `grant_role_id` to `member_role_id` inside `tenant_id`.
  pub async fn grant_role(
    &self,
    tenant_id: TenantId,
    member_role_id: RoleId,
    grant_role_id: RoleId,
    meta: &RoleMemberMeta,
  ) -> Result<()> {
    self
      .put_raw(
        &role_member_key(tenant_id.get(), member_role_id.get(), grant_role_id.get()),
        &meta.encode(),
      )
      .await
  }

  /// Revokes `grant_role_id` from `member_role_id` inside `tenant_id`.
  pub async fn revoke_role(
    &self,
    tenant_id: TenantId,
    member_role_id: RoleId,
    grant_role_id: RoleId,
  ) -> Result<()> {
    self
      .delete_raw_li(&[role_member_key(
        tenant_id.get(),
        member_role_id.get(),
        grant_role_id.get(),
      )])
      .await
  }

  /// Lists every `(member_role_id, grant_role_id, meta)` grant of `tenant_id`.
  pub async fn list_role_member_li(
    &self,
    tenant_id: TenantId,
  ) -> Result<Vec<(RoleId, RoleId, RoleMemberMeta)>> {
    let begin = role_member_tenant_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (_, member_id, grant_id) = parse_role_member_key(&key).ok_or(Error::CorruptKey)?;
      member_li.push((
        RoleId::new(member_id),
        RoleId::new(grant_id),
        RoleMemberMeta::decode(&raw)?,
      ));
    }
    Ok(member_li)
  }

  /// Publishes one per-keyspace GC coordinator lease.
  pub async fn put_gc_lease(&self, keyspace_id: u32, lease: GcLease) -> Result<()> {
    self
      .put_raw(&gc_lease_key(keyspace_id), &lease.encode())
      .await
  }

  /// Installs one GC lease only if the stored lease still matches `expected`.
  ///
  /// The read and the prewrite share one `start_ts`, so a concurrent renewal
  /// reports a conflict instead of silently overwriting the newer holder.
  pub async fn compare_and_put_gc_lease(
    &self,
    keyspace_id: u32,
    expected: Option<&GcLease>,
    next: GcLease,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    self
      .compare_and_put_gc_lease_at(start_ts, keyspace_id, expected, next)
      .await
  }

  /// Compare-and-set one GC lease at an existing snapshot.
  async fn compare_and_put_gc_lease_at(
    &self,
    start_ts: u64,
    keyspace_id: u32,
    expected: Option<&GcLease>,
    next: GcLease,
  ) -> Result<bool> {
    let key = gc_lease_key(keyspace_id);
    let observed = self.get_at(&key, start_ts).await?;
    let matches = match (expected, observed.as_deref()) {
      (None, None) => true,
      (Some(expected), Some(raw)) => GcLease::decode(raw)? == *expected,
      (None, Some(_)) | (Some(_), None) => false,
    };
    if !matches {
      return Ok(false);
    }
    let assertion = if observed.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let mutation_li = vec![MutationEntry::put(&key, &next.encode()).with_assertion(assertion)];
    match self.mutate_at(start_ts, mutation_li, &key).await {
      Ok(_) => Ok(true),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Acquires or renews one GC lease using the PD TSO physical clock.
  ///
  /// Expiry is derived from the same timestamp that fences the CAS, so a node
  /// with a fast local clock cannot steal a live lease from another node.
  pub async fn acquire_gc_lease(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    ttl_ms: u64,
  ) -> Result<Option<GcLease>> {
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let current = self
      .get_at(&gc_lease_key(keyspace_id), start_ts)
      .await?
      .map(|raw| GcLease::decode(&raw))
      .transpose()?;
    let next_epoch = match current {
      Some(lease) if lease.is_live(now_ms) && lease.owner_id != owner_id => return Ok(None),
      Some(lease) => lease.lease_epoch.max(lease_epoch).saturating_add(1),
      None => lease_epoch.max(1),
    };
    let next = GcLease {
      owner_id,
      lease_epoch: next_epoch,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
    };
    let key = gc_lease_key(keyspace_id);
    let assertion = if current.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let mutation_li = vec![MutationEntry::put(&key, &next.encode()).with_assertion(assertion)];
    match self.mutate_at(start_ts, mutation_li, &key).await {
      Ok(_) => Ok(Some(next)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Loads one per-keyspace GC coordinator lease.
  pub async fn get_gc_lease(&self, keyspace_id: u32) -> Result<Option<GcLease>> {
    let raw = self.get_raw(&gc_lease_key(keyspace_id)).await?;
    raw.map(|raw| GcLease::decode(&raw)).transpose()
  }

  /// Publishes one compute node lease heartbeat.
  pub async fn put_node_lease(&self, lease: &NodeLease) -> Result<()> {
    self
      .put_raw(&node_lease_key(lease.node_id.get()), &lease.encode())
      .await
  }

  /// Loads one compute node lease.
  pub async fn get_node_lease(&self, node_id: u64) -> Result<Option<NodeLease>> {
    let raw = self.get_raw(&node_lease_key(node_id)).await?;
    raw.map(|raw| NodeLease::decode(&raw)).transpose()
  }

  /// Lists every live-or-stale compute node lease.
  pub async fn list_node_lease_li(&self) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut lease_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      lease_li.push(NodeLease::decode(&raw)?);
    }
    Ok(lease_li)
  }

  /// Removes one expired compute node lease.
  pub async fn remove_node_lease(&self, node_id: u64) -> Result<()> {
    self.delete_raw_li(&[node_lease_key(node_id)]).await
  }

  /// Publishes the schema version fence of one database.
  pub async fn put_schema_ver(&self, tenant_id: u64, db_id: u64, ver: SchemaVer) -> Result<()> {
    self
      .put_raw(&schema_ver_key(tenant_id, db_id), &ver.encode())
      .await
  }

  /// Loads the schema version fence of one database.
  pub async fn get_schema_ver(&self, tenant_id: u64, db_id: u64) -> Result<Option<SchemaVer>> {
    let raw = self.get_raw(&schema_ver_key(tenant_id, db_id)).await?;
    raw.map(|raw| SchemaVer::decode(&raw)).transpose()
  }

  /// Appends one incremental schema diff record.
  pub async fn put_schema_diff(&self, tenant_id: u64, db_id: u64, diff: &SchemaDiff) -> Result<()> {
    self
      .put_raw(
        &schema_diff_key(tenant_id, db_id, diff.version),
        &diff.encode()?,
      )
      .await
  }

  /// Lists every schema diff record of one database in version order.
  pub async fn list_schema_diff_li(&self, tenant_id: u64, db_id: u64) -> Result<Vec<SchemaDiff>> {
    let begin = schema_diff_prefix(tenant_id, db_id);
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut diff_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      diff_li.push(SchemaDiff::decode(&raw)?);
    }
    Ok(diff_li)
  }

  /// Publishes the online DDL scheduler lease of one database.
  pub async fn put_ddl_lease(&self, tenant_id: u64, db_id: u64, lease: &DdlLease) -> Result<()> {
    self
      .put_raw(&ddl_lease_key(tenant_id, db_id), &lease.encode())
      .await
  }

  /// Loads the online DDL scheduler lease of one database.
  pub async fn get_ddl_lease(&self, tenant_id: u64, db_id: u64) -> Result<Option<DdlLease>> {
    let raw = self.get_raw(&ddl_lease_key(tenant_id, db_id)).await?;
    raw.map(|raw| DdlLease::decode(&raw)).transpose()
  }

  /// Publishes one advisory lock lease.
  pub async fn put_advisory_lock(
    &self,
    tenant_id: u64,
    db_id: u64,
    lock: &AdvisoryLock,
  ) -> Result<()> {
    self
      .put_raw(
        &advisory_lock_key(tenant_id, db_id, lock.lock_id),
        &lock.encode(),
      )
      .await
  }

  /// Loads one advisory lock lease.
  pub async fn get_advisory_lock(
    &self,
    tenant_id: u64,
    db_id: u64,
    lock_id: u64,
  ) -> Result<Option<AdvisoryLock>> {
    let raw = self
      .get_raw(&advisory_lock_key(tenant_id, db_id, lock_id))
      .await?;
    raw.map(|raw| AdvisoryLock::decode(&raw)).transpose()
  }

  /// Publishes one inbound subscription lease.
  pub async fn put_sub_lease(&self, tenant_id: u64, db_id: u64, lease: &SubLease) -> Result<()> {
    self
      .put_raw(
        &sub_lease_key(tenant_id, db_id, lease.slot_id),
        &lease.encode(),
      )
      .await
  }

  /// Loads one inbound subscription lease.
  pub async fn get_sub_lease(
    &self,
    tenant_id: u64,
    db_id: u64,
    slot_id: u64,
  ) -> Result<Option<SubLease>> {
    let raw = self
      .get_raw(&sub_lease_key(tenant_id, db_id, slot_id))
      .await?;
    raw.map(|raw| SubLease::decode(&raw)).transpose()
  }

  /// Publishes one cross-node cancel signal.
  pub async fn put_cancel_signal(
    &self,
    tenant_id: u64,
    db_id: u64,
    pid: u32,
    signal: &CancelSignal,
  ) -> Result<()> {
    self
      .put_raw(&cancel_signal_key(tenant_id, db_id, pid), &signal.encode())
      .await
  }

  /// Loads one cross-node cancel signal.
  pub async fn get_cancel_signal(
    &self,
    tenant_id: u64,
    db_id: u64,
    pid: u32,
  ) -> Result<Option<CancelSignal>> {
    let raw = self
      .get_raw(&cancel_signal_key(tenant_id, db_id, pid))
      .await?;
    raw.map(|raw| CancelSignal::decode(&raw)).transpose()
  }

  /// Publishes one connection lease.
  pub async fn put_conn_lease(
    &self,
    tenant_id: u64,
    db_id: u64,
    node_id: u64,
    conn_seq: u64,
    lease: &ConnLease,
  ) -> Result<()> {
    self
      .put_raw(
        &conn_lease_key(tenant_id, db_id, lease.role_id.get(), node_id, conn_seq),
        &lease.encode(),
      )
      .await
  }

  /// Loads one connection lease.
  pub async fn get_conn_lease(
    &self,
    tenant_id: u64,
    db_id: u64,
    role_id: u64,
    node_id: u64,
    conn_seq: u64,
  ) -> Result<Option<ConnLease>> {
    let raw = self
      .get_raw(&conn_lease_key(
        tenant_id, db_id, role_id, node_id, conn_seq,
      ))
      .await?;
    raw.map(|raw| ConnLease::decode(&raw)).transpose()
  }

  /// Reads one table from the cache, if resident.
  #[inline]
  pub fn cached_table(&self, key: TableKey) -> Option<Rc<TableMeta>> {
    self.cache.get(key)
  }

  /// Evicts one table after a DDL invalidation.
  #[inline]
  pub fn invalidate(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    self.cache.apply_invalidation(msg)
  }

  /// Maps a create-role conflict to the exact role diagnostic.
  async fn map_create_role_conflict(&self, err: Error, meta: &RoleMeta) -> Result<()> {
    let Error::Kv(kv) = err else {
      return Err(err);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self
      .get_role_by_name(meta.tenant_id, meta.name.as_str())
      .await?
      .is_some()
      || self.get_role(meta.tenant_id, meta.role_id).await?.is_some()
    {
      return Err(Error::RoleExists {
        tenant_id: meta.tenant_id,
        name: meta.name.to_string(),
      });
    }
    Err(Error::Kv(kv))
  }

  /// Maps an alter-role conflict to the exact role diagnostic.
  async fn map_alter_role_conflict(&self, err: Error, meta: &RoleMeta) -> Result<()> {
    let Error::Kv(kv) = err else {
      return Err(err);
    };
    if !is_cas_conflict(&kv) {
      return Err(Error::Kv(kv));
    }
    if self.get_role(meta.tenant_id, meta.role_id).await?.is_none() {
      return Err(Error::RoleNotFound {
        tenant_id: meta.tenant_id,
        role_id: meta.role_id,
      });
    }
    match self
      .get_role_by_name(meta.tenant_id, meta.name.as_str())
      .await?
    {
      Some(other) if other.role_id != meta.role_id => Err(Error::RoleExists {
        tenant_id: meta.tenant_id,
        name: meta.name.to_string(),
      }),
      _ => Err(Error::Kv(kv)),
    }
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
fn validate_role_limits(meta: &RoleMeta, tenant: Option<TenantMeta>) -> Result<()> {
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
