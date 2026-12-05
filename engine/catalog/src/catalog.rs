//! Point-lookup API over the reserved metadata tables.
//!
//! The catalog is a thin transactional wrapper: it never enumerates the whole
//! namespace, so a deployment with billions of objects still performs O(1)
//! point reads for a cold table and serves hot tables from [`CatalogCache`].

use core::slice;
use std::time::Instant;

use anydb_base::{
  DatabaseId, RoleId, SchemaId, ScopeId, TableId, TenantId, TimeoutBudget, TimeoutCeiling, strinc,
};
use anydb_kv::{
  CommitReq, DEFAULT_LOCK_TTL_MS, GetReq, KvClient, KvError, MutationEntry, PrewriteReq, ReadMode,
  RollbackReq, ScanReq,
};
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::{
  cache::{CatalogCache, CatalogInvalidation},
  codec,
  error::{Error, Result},
  key::{
    FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, db_key, db_tenant_prefix, embed_meta_key,
    gc_lease_key, is_user_oid, obj_db_prefix, obj_key, oid_db_prefix, oid_key, oid_value,
    parse_role_member_key, role_key, role_member_key, role_member_tenant_prefix, role_name_key,
    role_row_prefix, schema_db_prefix, tenant_key, tenant_prefix,
  },
  model::{DatabaseMeta, GcLease, RoleMemberMeta, RoleMeta, TableKey, TableMeta, TenantMeta},
};

/// Default number of tables kept resident by one core.
pub const DEFAULT_CACHE_CAP: usize = 8192;

/// One logical key/value pair committed by the catalog.
pub type RawPair = (Vec<u8>, Vec<u8>);

/// Transactional catalog handle bound to one TiKV backend.
pub struct Catalog<B: KvClient> {
  backend: B,
  cache: CatalogCache,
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
  pub async fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let now = Instant::now();
    let budget = TimeoutBudget::empty();
    let ts = self.backend.tso().await?;
    let got = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now,
        request_source: Some("internal_catalog".into()),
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
    self.mutate(mutation_li, primary).await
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
    self.mutate(mutation_li, primary).await
  }

  /// Commits one buffered mutation batch through a one-phase transaction.
  async fn mutate(&self, mutation_li: Vec<MutationEntry>, primary: &[u8]) -> Result<()> {
    let now = Instant::now();
    let budget = TimeoutBudget::empty();
    let start_ts = self.backend.tso().await?;
    let txn_size = mutation_li.len() as u64;
    let key_li: Vec<Vec<u8>> = mutation_li.iter().map(|entry| entry.key.clone()).collect();
    let prewrite = match self
      .backend
      .prewrite(PrewriteReq {
        mutation_li,
        primary: primary.to_vec(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        txn_size,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget,
        now,
        request_source: Some("internal_catalog".into()),
      })
      .await
    {
      Ok(prewrite) => prewrite,
      Err(err) => {
        self.rollback_key_li(&key_li, start_ts, budget, now).await;
        return Err(err.into());
      }
    };
    // One-phase commit already applied the mutations at `one_pc_commit_ts`;
    // issuing `Commit` afterwards would touch committed keys a second time.
    if prewrite.one_pc_commit_ts != 0 {
      return Ok(());
    }
    let commit_ts = match self.backend.tso().await {
      Ok(ts) => ts.max(prewrite.min_commit_ts),
      Err(err) => {
        self.rollback_key_li(&key_li, start_ts, budget, now).await;
        return Err(err.into());
      }
    };
    let commit = self
      .backend
      .commit(CommitReq {
        key_li: key_li.clone(),
        start_ts,
        commit_ts,
        primary: primary.to_vec(),
        budget,
        now,
        request_source: Some("internal_catalog".into()),
      })
      .await;
    if commit.is_err() {
      self.rollback_key_li(&key_li, start_ts, budget, now).await;
    }
    commit?;
    Ok(())
  }

  /// Best-effort release of the locks left by a failed catalog transaction.
  async fn rollback_key_li(
    &self,
    key_li: &[Vec<u8>],
    start_ts: u64,
    budget: TimeoutBudget,
    now: Instant,
  ) {
    let _ = self
      .backend
      .rollback(RollbackReq {
        key_li: key_li.to_vec(),
        start_ts,
        for_update_ts: 0,
        budget,
        now,
      })
      .await;
  }

  /// Scans one logical range at a fresh snapshot.
  async fn scan_raw(&self, begin: Vec<u8>, end: Vec<u8>) -> Result<Vec<RawPair>> {
    let now = Instant::now();
    let budget = TimeoutBudget::empty();
    let ts = self.backend.tso().await?;
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_catalog".into(),
        budget,
        now,
      })
      .await?;
    Ok(pair_li)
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
    self.put_raw(&key, &value).await
  }

  /// Resolves a user OID to its exact object key.
  pub async fn lookup_oid(&self, tenant_id: u64, db_id: u64, oid: u32) -> Result<Option<Vec<u8>>> {
    self.get_raw(&oid_key(tenant_id, db_id, oid)).await
  }

  /// Publishes one full table descriptor and its reverse OID row atomically.
  ///
  /// `catalog_epoch` is the owning tenant epoch stamped into the fixed object
  /// header so the CDC invalidation path can reject stale events.
  pub async fn register_table(&self, meta: &TableMeta, catalog_epoch: u64) -> Result<()> {
    validate_table(meta)?;
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let oid = oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid);
    let obj_value = meta.encode(catalog_epoch)?;
    let pair_li = vec![
      (obj, obj_value),
      (
        oid,
        oid_value(
          meta.tenant_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ),
    ];
    self.put_raw_li(&pair_li).await?;
    self.cache.put(meta.clone());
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
    let key = TableKey::new(tenant_id, db_id, schema_id, table_id);
    if let Some(meta) = self.cache.get(key) {
      return Ok(Some(meta));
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
    let meta = TableMeta::decode(&raw)?;
    let _ = self.cache.put_if_fresh(meta.clone(), observed);
    Ok(Some(meta))
  }

  /// Lists every tenant descriptor persisted in `SYS_META_DB`.
  pub async fn list_tenant_li(&self) -> Result<Vec<TenantMeta>> {
    let begin = tenant_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin.clone(), end).await?;
    let mut tenant_li = Vec::new();
    for (key, raw) in pair_li {
      // Tenant rows reserve `db_id == 0` (the trailing 8 bytes of `db_key`).
      if key.len() == begin.len() + 16 && key[key.len() - 8..] == [0_u8; 8] {
        tenant_li.push(TenantMeta::decode(&raw)?);
      }
    }
    Ok(tenant_li)
  }

  /// Lists every database descriptor belonging to `tenant_id`.
  pub async fn list_database_li(&self, tenant_id: TenantId) -> Result<Vec<DatabaseMeta>> {
    let begin = db_tenant_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin.clone(), end).await?;
    let mut db_li = Vec::new();
    for (key, raw) in pair_li {
      if key.len() == begin.len() + 8 && key[key.len() - 8..] != [0_u8; 8] {
        db_li.push(DatabaseMeta::decode(&raw)?);
      }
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
  pub async fn register_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    meta: &DatabaseMeta,
  ) -> Result<()> {
    self
      .put_raw(&db_key(tenant_id.get(), db_id.get()), &meta.encode()?)
      .await
  }

  /// Loads one database descriptor.
  pub async fn get_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<Option<DatabaseMeta>> {
    let raw = self.get_raw(&db_key(tenant_id.get(), db_id.get())).await?;
    raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()
  }

  /// Deletes one database descriptor plus every schema, object and reverse-OID
  /// row that belongs to it.
  ///
  /// The delete is one transaction so a concurrent reader never observes a
  /// database without its namespace rows. Physical user-table ranges are
  /// reclaimed separately through the GC queue.
  pub async fn delete_database(&self, tenant_id: TenantId, db_id: DatabaseId) -> Result<()> {
    let mut key_li = vec![db_key(tenant_id.get(), db_id.get())];
    for begin in [
      schema_db_prefix(tenant_id.get(), db_id.get()),
      obj_db_prefix(tenant_id.get(), db_id.get()),
      oid_db_prefix(tenant_id.get(), db_id.get()),
    ] {
      let end = strinc(&begin).ok_or(Error::CorruptKey)?;
      for (key, _) in self.scan_raw(begin, end).await? {
        key_li.push(key);
      }
    }
    self.delete_raw_li(&key_li).await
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
  ///
  /// The tenant layer is the top authority: no higher layer exists, so this
  /// method performs no ceiling comparison.
  pub async fn update_tenant(&self, meta: &TenantMeta) -> Result<()> {
    self.register_tenant(meta).await
  }

  /// Publishes one database descriptor after checking it against its tenant.
  ///
  /// A zero tenant ceiling accepts every child value. A non-zero tenant
  /// connection cap rejects a wider database cap; zero inherits the tenant cap.
  pub async fn update_database(&self, tenant_id: TenantId, meta: &DatabaseMeta) -> Result<()> {
    let tenant = self.get_tenant(tenant_id).await?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    self
      .put_raw(&db_key(tenant_id.get(), meta.db_id.get()), &meta.encode()?)
      .await
  }

  /// Creates one tenant-scoped role and its name index atomically.
  ///
  /// Both rows assert that they do not exist yet, so a concurrent create with
  /// the same `(tenant, name)` loses instead of overwriting the name index.
  pub async fn create_role(&self, meta: &RoleMeta) -> Result<()> {
    self.validate_role(meta).await?;
    let name_value = codec::encode_role_name(meta.role_id);
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let mutation_li = vec![
      MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::NotExist),
      MutationEntry::put(
        &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
        &name_value,
      )
      .with_assertion(Assertion::NotExist),
    ];
    self
      .mutate(mutation_li, &role_row_key)
      .await
      .map_err(|err| role_exists(err, meta))
  }

  /// Replaces one role descriptor and keeps the name index consistent.
  ///
  /// A rename removes the stale name row in the same transaction, so a lookup
  /// by the old name never resolves to the role afterwards.
  pub async fn alter_role(&self, meta: &RoleMeta) -> Result<()> {
    self.validate_role(meta).await?;
    let old = self
      .get_role(meta.tenant_id, meta.role_id)
      .await?
      .ok_or(Error::RoleNotFound {
        tenant_id: meta.tenant_id,
        role_id: meta.role_id,
      })?;
    let renamed = old.name.as_str() != meta.name.as_str();
    let role_row_key = role_key(meta.tenant_id.get(), meta.role_id.get());
    let mut mutation_li =
      vec![MutationEntry::put(&role_row_key, &meta.encode()?).with_assertion(Assertion::Exist)];
    if renamed {
      // A rename may not steal another role's name; the assertion keeps the
      // name index unique under concurrent alters. The old name row is removed
      // in the same transaction so no stale alias survives.
      mutation_li.push(
        MutationEntry::put(
          &role_name_key(meta.tenant_id.get(), meta.name.as_str()),
          &codec::encode_role_name(meta.role_id),
        )
        .with_assertion(Assertion::NotExist),
      );
      mutation_li.push(MutationEntry::delete(&role_name_key(
        meta.tenant_id.get(),
        old.name.as_str(),
      )));
    }
    self
      .mutate(mutation_li, &role_row_key)
      .await
      .map_err(|err| role_exists(err, meta))
  }

  /// Drops one role and its name index row.
  ///
  /// The name row is only removed when it still resolves to this role, so a
  /// stale or reused name never loses another role's index entry.
  pub async fn drop_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<()> {
    let Some(role) = self.get_role(tenant_id, role_id).await? else {
      return Ok(());
    };
    let name_key = role_name_key(tenant_id.get(), role.name.as_str());
    let owns_name = match self.get_raw(&name_key).await? {
      Some(raw) => codec::decode_role_name(&raw)? == role_id,
      None => false,
    };
    let mut key_li = vec![role_key(tenant_id.get(), role_id.get())];
    if owns_name {
      key_li.push(name_key);
    }
    self.delete_raw_li(&key_li).await
  }

  /// Loads one role by identifier.
  pub async fn get_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<Option<RoleMeta>> {
    let raw = self
      .get_raw(&role_key(tenant_id.get(), role_id.get()))
      .await?;
    raw.map(|raw| RoleMeta::decode(&raw)).transpose()
  }

  /// Resolves a role name inside one tenant through the `SYS_META_ROLE` name
  /// index.
  ///
  /// The name index is keyed by `(tenant_id, name)`, so different tenants can
  /// independently own `app`, `readonly` or `admin`.
  pub async fn get_role_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
  ) -> Result<Option<RoleMeta>> {
    let Some(raw) = self.get_raw(&role_name_key(tenant_id.get(), name)).await? else {
      return Ok(None);
    };
    let role_id = codec::decode_role_name(&raw)?;
    self.get_role(tenant_id, role_id).await
  }

  /// Lists every role of one tenant.
  pub async fn list_role_li(&self, tenant_id: TenantId) -> Result<Vec<RoleMeta>> {
    let begin = role_row_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end).await?;
    let mut role_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      // The row prefix admits only primary role rows, so every value is a role
      // descriptor and a corrupt one must surface instead of vanishing.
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

  /// Persists the embedded directory & Tier-2 metadata snapshot in `SYS_META_EMBED`.
  pub async fn put_embed_meta(&self, raw: &[u8]) -> Result<()> {
    self.put_raw(&embed_meta_key(), raw).await
  }

  /// Loads the embedded directory & Tier-2 metadata snapshot from `SYS_META_EMBED`.
  pub async fn get_embed_meta(&self) -> Result<Option<Vec<u8>>> {
    self.get_raw(&embed_meta_key()).await
  }

  /// Checks one role against its tenant ceiling and connection cap.
  async fn validate_role(&self, meta: &RoleMeta) -> Result<()> {
    let tenant = self.get_tenant(meta.tenant_id).await?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    if meta.conn_limit < -1 {
      return Err(Error::InvalidTable {
        reason: "role connection limit must be -1 or non-negative",
      });
    }
    let requested = if meta.conn_limit == -1 {
      0
    } else {
      u32::try_from(meta.conn_limit).map_err(|_| Error::InvalidTable {
        reason: "role connection limit overflows u32",
      })?
    };
    check_conn_limit(requested, tenant_max_conn)
  }

  /// Publishes one per-keyspace GC coordinator lease.
  pub async fn put_gc_lease(&self, keyspace_id: u32, lease: GcLease) -> Result<()> {
    self
      .put_raw(&gc_lease_key(keyspace_id), &lease.encode())
      .await
  }

  /// Installs one GC lease only if the stored lease still matches `expected`.
  ///
  /// The read and the prewrite share one `start_ts`, so a concurrent lease
  /// renewal makes the prewrite report `KvError::Conflict` instead of silently
  /// overwriting the newer holder. A missing row is guarded by
  /// [`Assertion::NotExist`]; an existing row re-verifies the decoded lease
  /// before prewriting with [`Assertion::Exist`].
  pub async fn compare_and_put_gc_lease(
    &self,
    keyspace_id: u32,
    expected: Option<&GcLease>,
    next: GcLease,
  ) -> Result<bool> {
    let now = Instant::now();
    let budget = TimeoutBudget::empty();
    let key = gc_lease_key(keyspace_id);
    let start_ts = self.backend.tso().await?;
    let observed = self
      .backend
      .get(GetReq {
        key_li: vec![key.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now,
        request_source: Some("internal_catalog".into()),
      })
      .await?;
    let observed = observed.into_iter().next().flatten();
    let matches = match (expected, observed.as_deref()) {
      (None, None) => true,
      (Some(expected), Some(raw)) => &GcLease::decode(raw)? == expected,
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
    let mutation = MutationEntry::put(&key, &next.encode()).with_assertion(assertion);
    let prewrite = match self
      .backend
      .prewrite(PrewriteReq {
        mutation_li: vec![mutation],
        primary: key.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget,
        now,
        request_source: Some("internal_catalog".into()),
      })
      .await
    {
      Ok(prewrite) => prewrite,
      Err(KvError::Conflict) => {
        self
          .rollback_key_li(slice::from_ref(&key), start_ts, budget, now)
          .await;
        return Ok(false);
      }
      Err(err) => {
        self
          .rollback_key_li(slice::from_ref(&key), start_ts, budget, now)
          .await;
        return Err(err.into());
      }
    };
    if prewrite.one_pc_commit_ts != 0 {
      return Ok(true);
    }
    let key_li = vec![key];
    let commit_ts = match self.backend.tso().await {
      Ok(ts) => ts.max(prewrite.min_commit_ts),
      Err(err) => {
        self.rollback_key_li(&key_li, start_ts, budget, now).await;
        return Err(err.into());
      }
    };
    let commit = self
      .backend
      .commit(CommitReq {
        key_li: key_li.clone(),
        start_ts,
        commit_ts,
        primary: key_li[0].clone(),
        budget,
        now,
        request_source: Some("internal_catalog".into()),
      })
      .await;
    if commit.is_err() {
      self.rollback_key_li(&key_li, start_ts, budget, now).await;
    }
    commit?;
    Ok(true)
  }

  /// Loads one per-keyspace GC coordinator lease.
  pub async fn get_gc_lease(&self, keyspace_id: u32) -> Result<Option<GcLease>> {
    let raw = self.get_raw(&gc_lease_key(keyspace_id)).await?;
    raw.map(|raw| GcLease::decode(&raw)).transpose()
  }

  /// Reads one table from the cache, if resident.
  #[inline]
  pub fn cached_table(&self, key: TableKey) -> Option<TableMeta> {
    self.cache.get(key)
  }

  /// Evicts one table after a DDL invalidation.
  #[inline]
  pub fn invalidate(&mut self, msg: CatalogInvalidation) -> Option<TableMeta> {
    self.cache.apply_invalidation(msg)
  }
}

/// Maps a uniqueness assertion conflict to [`Error::RoleExists`].
#[inline]
fn role_exists(err: Error, meta: &RoleMeta) -> Error {
  match err {
    Error::Kv(KvError::Conflict) => Error::RoleExists {
      tenant_id: meta.tenant_id,
      name: meta.name.to_string(),
    },
    other => other,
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
///
/// A zero tenant cap means unlimited; a zero child cap means "inherit".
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

/// Rejects descriptors that violate the Mode A/B layout.
fn validate_table(meta: &TableMeta) -> Result<()> {
  if meta.column_li.iter().any(|col| col.col_id.get() < 1) {
    return Err(Error::InvalidTable {
      reason: "column ids must be >= 1",
    });
  }
  if meta.pg_oid < FIRST_USER_OID {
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
