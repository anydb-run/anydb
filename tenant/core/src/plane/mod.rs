//! Tenant tree storage over R03 `anydb_rel_sys` static tables, CDC-driven
//! per-core gate cache with `>= 50ms` fail-closed stale guard, and atomic 5-item bootstrap.

mod bootstrap;
mod cdc;
mod query;
mod retire;

use core::cell::{Cell, RefCell};
use std::{
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::{
  GlobalAllocRow, GlobalAllocRowKey, GlobalRouteRow, GlobalRouteRowKey, TenantChildRow, TenantRow,
  TenantRowKey, TriggerRuleRecord,
};
use anydb_spi_kv::{CdcCursor, KvErr, KvStore, KvTxn, ShardFence, WriteCond};
use anydb_spi_rel::{
  RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::MAX_TENANT_DEPTH;
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};
pub(crate) use cdc::retired_gate;

use crate::{
  cache::{BoundedCache, DEFAULT_CACHE_CAP},
  error::{Error, Result},
  event::stage_tenant_created_in_txn,
  gate::GateSlot,
  key::{
    ALLOC_TENANT, ROUTE_KIND_TENANT_SLUG, alloc_category, child_quota_key, decode_quota_cnt,
    decode_row_bytes, encode_static_row, mount_control_plane_rel,
  },
  lease::LeaseRegistry,
  model::{TenantMeta, is_valid_route_slug, parse_tenant_route},
};

const DEFAULT_STALE_LIMIT: Duration = Duration::from_millis(50);
const SCAN_PAGE_LIMIT: usize = 64;

#[derive(Clone, Default)]
pub(crate) struct RuleCacheEntry {
  pub(crate) epoch: Option<u64>,
  pub(crate) rules: Vec<TriggerRuleRecord>,
}

/// Current wall clock in milliseconds.
pub(crate) fn now_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => dur
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(dur.subsec_millis())),
    Err(_) => 0,
  }
}

/// Formats the canonical route slug lookup key in `global_route` (table 251).
pub(crate) fn slug_route_key(slug: &str) -> String {
  format!("slug:{slug}")
}

/// Formats the resource ownership lookup key in `global_route` (table 251).
pub(crate) fn resource_owner_route_key(resource_id: u64) -> String {
  format!("res:{resource_id:020}")
}

/// Formats the tenant destroy completion receipt key in `global_route` (table 251).
pub(crate) fn retire_done_route_key(tenant_id: TenantId) -> String {
  format!("retire_done:{:020}", tenant_id.get())
}

pub(crate) fn push_unique_fence<S: KvStore>(
  store: &S,
  fence_li: &mut Vec<ShardFence>,
  key: &[u8],
) -> Result<()> {
  let fence = store.shard_fence(key)?;
  if !fence_li
    .iter()
    .any(|existing| existing.shard == fence.shard)
  {
    fence_li.push(fence);
  }
  Ok(())
}

/// Per-core `!Send` tenant control plane backed by `KvRelEngine` over `anydb_rel_sys`.
pub struct TenantPlane<S> {
  pub(crate) rel: KvRelEngine<S>,
  pub(crate) gate_cache: RefCell<BoundedCache<Rc<GateSlot>>>,
  pub(crate) retired_gate_cache: RefCell<BoundedCache<()>>,
  pub(crate) meta_cache: RefCell<BoundedCache<TenantMeta>>,
  pub(crate) rule_cache: RefCell<BoundedCache<RuleCacheEntry>>,
  pub(crate) leases: RefCell<LeaseRegistry>,
  pub(crate) lease_ttl_ms: Cell<u64>,
  pub(crate) grace_ms: Cell<u64>,
  pub(crate) lease_clock_override_ms: Cell<Option<u64>>,
  pub(crate) lease_seq: Cell<u64>,
  pub(crate) cdc_cursor: Cell<CdcCursor>,
  pub(crate) last_cdc_sync: Cell<Instant>,
  pub(crate) stale_limit: Cell<Duration>,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Creates a tenant control plane mounting all 21 R03 static schemas.
  pub fn new(store: S) -> Result<Self> {
    Ok(Self {
      rel: mount_control_plane_rel(store),
      gate_cache: RefCell::new(BoundedCache::new(DEFAULT_CACHE_CAP)),
      retired_gate_cache: RefCell::new(BoundedCache::new(DEFAULT_CACHE_CAP)),
      meta_cache: RefCell::new(BoundedCache::new(DEFAULT_CACHE_CAP)),
      rule_cache: RefCell::new(BoundedCache::new(DEFAULT_CACHE_CAP)),
      leases: RefCell::new(LeaseRegistry::new()),
      lease_ttl_ms: Cell::new(30_000),
      grace_ms: Cell::new(0),
      lease_clock_override_ms: Cell::new(None),
      lease_seq: Cell::new(1),
      cdc_cursor: Cell::new(CdcCursor::ZERO),
      last_cdc_sync: Cell::new(Instant::now()),
      stale_limit: Cell::new(DEFAULT_STALE_LIMIT),
    })
  }

  /// Configures the maximum per-cache entry bound on this core.
  pub fn with_cache_cap(self, cap: usize) -> Self {
    self.set_cache_cap(cap);
    self
  }

  /// Updates the per-cache entry bound on this core, invalidating any evicted gate slots.
  pub fn set_cache_cap(&self, cap: usize) {
    let evicted = self.gate_cache.borrow_mut().set_cap(cap);
    for (_, slot) in evicted {
      slot.invalidate();
    }
    let _ = self.retired_gate_cache.borrow_mut().set_cap(cap);
    let _ = self.meta_cache.borrow_mut().set_cap(cap);
    let _ = self.rule_cache.borrow_mut().set_cap(cap);
  }

  /// Returns current `(gate, meta, rule, retired)` entry counts cached on this core.
  #[must_use]
  pub fn cache_counts(&self) -> (usize, usize, usize, usize) {
    (
      self.gate_cache.borrow().len(),
      self.meta_cache.borrow().len(),
      self.rule_cache.borrow().len(),
      self.retired_gate_cache.borrow().len(),
    )
  }

  /// Configures the TTL applied to newly acquired and renewed connection leases.
  pub fn set_lease_ttl_ms(&self, ttl_ms: u64) {
    self.lease_ttl_ms.set(ttl_ms);
  }

  /// Configures the disconnect grace window retained after lease release.
  pub fn set_grace_ms(&self, grace_ms: u64) {
    self.grace_ms.set(grace_ms);
  }

  /// Overrides the logical lease clock in milliseconds (`None` restores wall-clock time).
  pub fn set_lease_clock_ms(&self, ms: Option<u64>) {
    self.lease_clock_override_ms.set(ms);
  }

  /// Returns the current lease clock timestamp in milliseconds.
  #[inline]
  pub fn lease_now_ms(&self) -> u64 {
    self.lease_clock_override_ms.get().unwrap_or_else(now_ms)
  }

  /// Returns the count of currently active (non-grace) connection leases.
  #[must_use]
  pub fn active_lease_cnt(&self) -> usize {
    self.leases.borrow().active_cnt()
  }

  /// Returns the count of released lease slices waiting in the disconnect grace window.
  #[must_use]
  pub fn grace_slice_cnt(&self) -> usize {
    self.leases.borrow().grace_cnt()
  }

  pub(crate) fn insert_gate_cache(&self, key: u64, slot: Rc<GateSlot>) {
    if let Some((_, evicted)) = self.gate_cache.borrow_mut().insert(key, slot) {
      evicted.invalidate();
    }
  }

  pub(crate) fn remove_gate_cache(&self, key: u64) {
    if let Some(slot) = self.gate_cache.borrow_mut().remove(key) {
      slot.invalidate();
    }
  }

  #[inline]
  pub(crate) fn is_retired_gate(&self, tenant_id: TenantId) -> bool {
    self
      .retired_gate_cache
      .borrow()
      .peek(tenant_id.get())
      .is_some()
  }

  pub(crate) fn mark_retired_gate(&self, tenant_id: TenantId) {
    let _ = self
      .retired_gate_cache
      .borrow_mut()
      .insert(tenant_id.get(), ());
  }

  pub(crate) fn retire_local_tenant(&self, tenant_id: TenantId) {
    let raw = tenant_id.get();
    self.remove_gate_cache(raw);
    let _ = self.meta_cache.borrow_mut().remove(raw);
    let _ = self.rule_cache.borrow_mut().remove(raw);
    self.leases.borrow_mut().retire_tenant(tenant_id);
    self.mark_retired_gate(tenant_id);
  }

  /// Borrows the underlying relational static-table engine.
  #[inline]
  pub fn rel(&self) -> &KvRelEngine<S> {
    &self.rel
  }

  /// Borrows the shared KV store.
  #[inline]
  pub fn store(&self) -> &S {
    self.rel.kv()
  }

  pub(crate) async fn begin_rel(
    &self,
    tenant_id: TenantId,
    table: anydb_spi_type::TableId,
  ) -> Result<KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin(tenant_id, DatabaseId::new(0), SchemaId::new(0), table)
        .await?,
    )
  }

  pub(crate) async fn fetch_tenant_uncached(
    &self,
    tenant_id: TenantId,
  ) -> Result<Option<TenantMeta>> {
    let txn = self.begin_rel(tenant_id, TenantRow::TABLE).await?;
    let row = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: tenant_id.get(),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.map(TenantMeta::from_row))
  }

  /// Loads one tenant row by id from KV (updating bounded metadata cache).
  pub async fn load_tenant(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    self.load_tenant_uncached(tenant_id).await
  }

  /// Returns cached tenant metadata when present, falling back to KV on cache miss.
  pub async fn load_tenant_cached(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    if let Some(cached) = self.meta_cache.borrow_mut().get(tenant_id.get()).cloned() {
      return Ok(Some(cached));
    }
    self.load_tenant_uncached(tenant_id).await
  }

  /// Loads one tenant row directly from KV and refreshes the local metadata cache.
  pub async fn load_tenant_uncached(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    let Some(meta) = self.fetch_tenant_uncached(tenant_id).await? else {
      return Ok(None);
    };
    let _ = self
      .meta_cache
      .borrow_mut()
      .insert(tenant_id.get(), meta.clone());
    Ok(Some(meta))
  }

  /// Resolves a route slug to its owning tenant identifier via `global_route`.
  pub async fn resolve_route_slug(&self, slug: &str) -> Result<Option<TenantId>> {
    let txn = self
      .begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE)
      .await?;
    let row = GlobalRouteRow::get(
      &txn,
      &GlobalRouteRowKey {
        route_key: slug_route_key(slug),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.and_then(|r| TenantId::new(r.tenant_id)))
  }

  /// Resolves a tenant by `#<id>` or route slug.
  pub async fn resolve_tenant_name(&self, raw: &str) -> Result<Option<TenantId>> {
    if let Some(id) = parse_tenant_route(raw) {
      return Ok(Some(id));
    }
    if raw.eq_ignore_ascii_case("root") {
      return Ok(Some(TenantId::ROOT));
    }
    self.resolve_route_slug(raw).await
  }

  /// Creates one child tenant under `parent_id`, preserving subtree depth and slug uniqueness.
  pub async fn create_tenant(
    &self,
    caller: TenantId,
    parent_id: TenantId,
    name: &str,
    route_slug: Option<&str>,
  ) -> Result<TenantMeta> {
    if name.trim().is_empty() {
      return Err(Error::InvalidRow("tenant name cannot be empty"));
    }
    if let Some(slug) = route_slug
      && !is_valid_route_slug(slug)
    {
      return Err(Error::Spi(anydb_spi_tenant::TenantErr::InvalidArgument(
        "invalid tenant route slug",
      )));
    }
    self.prepare_tenant(parent_id).await?;
    let cached_parent = self.cached_tenant(parent_id).ok_or(Error::NotFound)?;
    if !cached_parent.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    if cached_parent.ancestor_path()?.depth() >= MAX_TENANT_DEPTH {
      return Err(Error::Spi(anydb_spi_tenant::TenantErr::DepthExceeded));
    }

    let child_raw = self.alloc_global_u8(ALLOC_TENANT).await?;
    let child_id = TenantId::new(child_raw).ok_or(Error::InvalidRow("zero tenant id"))?;
    let ts = now_ms();

    // Atomically verify parent limit, reserve parent child quota, write route slug,
    // child edge, tenant row, and matched trigger outbox rows in a single transaction.
    let mut txn = self.store().begin(None).await?;
    let mut fence_li = Vec::new();
    let parent_table = self.rel.table_handle(TenantRow::TABLE)?;
    let parent_key_parts = TenantRowKey {
      tenant_id: parent_id.get(),
    };
    let parent_rkey =
      parent_table.row_key(&parent_key_parts.shard_key(), &parent_key_parts.to_handle())?;
    let Some(raw_parent) = txn.get(parent_rkey.as_slice(), None).await? else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    let parent = TenantMeta::from_row(decode_row_bytes(&raw_parent, &mut RowScratch::new())?);
    if !parent.managed_by(caller) {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    let parent_path = parent.ancestor_path()?;
    if parent_path.depth() >= MAX_TENANT_DEPTH {
      txn.rollback().await?;
      return Err(Error::Spi(anydb_spi_tenant::TenantErr::DepthExceeded));
    }
    let qkey = child_quota_key(parent_id);
    let raw_used = txn.get(&qkey, None).await?;
    let used = decode_quota_cnt(raw_used.as_deref())?;
    if parent.child_limit > 0 && used >= u64::from(parent.child_limit) {
      txn.rollback().await?;
      return Err(Error::Spi(anydb_spi_tenant::TenantErr::QuotaExceeded));
    }
    let next_used = used.saturating_add(1).to_be_bytes().to_vec();
    let qcond = if raw_used.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    push_unique_fence(self.store(), &mut fence_li, &qkey)?;
    txn.put_cond(qkey, next_used, qcond)?;

    let path = parent_path.push(child_id)?;
    let meta = TenantMeta {
      tenant_id: child_id.get(),
      parent_id: parent_id.get(),
      ancestor_li: path.as_slice().iter().map(|id| id.get()).collect(),
      name: name.to_owned(),
      route_slug: route_slug.map(str::to_owned),
      suspended: false,
      require_tls: parent.require_tls,
      quota_exceeded: false,
      engine_mask: parent.engine_mask,
      timeout_ceiling: parent.timeout_ceiling,
      child_limit: parent.child_limit,
      resource_limit: parent.resource_limit,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: parent.has_subtree_sys_rule,
      created_ms: ts,
      updated_ms: ts,
    };

    if let Some(slug) = route_slug {
      let (rkey, rval) = encode_static_row(
        &self.rel,
        &GlobalRouteRow {
          route_key: slug_route_key(slug),
          tenant_id: child_id.get(),
          engine_id: 0,
          resource_id: 0,
          kind: ROUTE_KIND_TENANT_SLUG,
        },
      )?;
      if txn.get(&rkey, None).await?.is_some() {
        txn.rollback().await?;
        return Err(Error::Conflict);
      }
      push_unique_fence(self.store(), &mut fence_li, &rkey)?;
      txn.put_cond(rkey, rval, WriteCond::IfAbsent)?;
    }

    let (pkey, pval) = encode_static_row(
      &self.rel,
      &TenantChildRow {
        parent_id: parent_id.get(),
        name: name.to_owned(),
        child_id: child_id.get(),
      },
    )?;
    if txn.get(&pkey, None).await?.is_some() {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    push_unique_fence(self.store(), &mut fence_li, &pkey)?;
    txn.put_cond(pkey, pval, WriteCond::IfAbsent)?;

    let (tkey, tval) = encode_static_row(&self.rel, &meta.to_row())?;
    if txn.get(&tkey, None).await?.is_some() {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    push_unique_fence(self.store(), &mut fence_li, &tkey)?;
    txn.put_cond(tkey, tval, WriteCond::IfAbsent)?;

    if let Err(err) = stage_tenant_created_in_txn(self, &mut txn, &meta, &path) {
      let _ = txn.rollback().await;
      return Err(err);
    }

    match txn.commit(&fence_li, None).await {
      Ok(_) => {}
      Err(KvErr::AlreadyExists | KvErr::Conflict) => return Err(Error::Conflict),
      Err(err) => return Err(Error::Kv(err)),
    }

    let _ = self
      .meta_cache
      .borrow_mut()
      .insert(child_id.get(), meta.clone());
    if !self.rule_cache.borrow().contains_key(child_id.get()) {
      let _ = self.rule_cache.borrow_mut().insert(
        child_id.get(),
        RuleCacheEntry {
          epoch: Some(meta.epoch),
          rules: Vec::new(),
        },
      );
    }
    let _ = self.ensure_gate_slot(child_id).await?;
    Ok(meta)
  }

  /// Suspends or resumes one tenant subtree with O(1) gate write propagation.
  pub async fn set_suspended(
    &self,
    caller: TenantId,
    target: TenantId,
    suspended: bool,
  ) -> Result<TenantMeta> {
    if target.is_root() && suspended {
      return Err(Error::PermissionDenied);
    }
    self
      .mutate_tenant(caller, target, |meta| meta.suspended = suspended)
      .await
  }

  /// Tenant subtree re-parenting (`ALTER TENANT ... SET PARENT`) is rejected cleanly.
  pub async fn move_tenant(
    &self,
    _caller: TenantId,
    _target: TenantId,
    _new_parent: TenantId,
  ) -> Result<()> {
    Err(Error::Unsupported(
      "tenant ancestor paths are immutable; subtree move is not allowed",
    ))
  }

  /// Atomically mutates tenant metadata inside a single read-write transaction and updates this core's gate slot.
  pub async fn mutate_tenant<F>(
    &self,
    caller: TenantId,
    target: TenantId,
    mutate: F,
  ) -> Result<TenantMeta>
  where
    F: FnOnce(&mut TenantMeta),
  {
    let mut txn = self.begin_rel(target, TenantRow::TABLE).await?;
    let Some(row) = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: target.get(),
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    let mut meta = TenantMeta::from_row(row);
    if !meta.managed_by(caller) {
      txn.rollback().await?;
      return Err(Error::PermissionDenied);
    }
    mutate(&mut meta);
    meta.epoch = meta.epoch.saturating_add(1);
    meta.updated_ms = now_ms();
    TenantRow::put(&mut txn, &meta.to_row()).await?;
    match txn.commit().await {
      Ok(_) => {}
      Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict | KvErr::AlreadyExists) => {
        return Err(Error::Conflict);
      }
      Err(err) => return Err(Error::from(err)),
    }
    let _ = self
      .meta_cache
      .borrow_mut()
      .insert(target.get(), meta.clone());
    let cached_slot = self.gate_cache.borrow_mut().get(target.get()).cloned();
    if let Some(slot) = cached_slot
      && slot.is_valid()
    {
      slot.set_local(meta.gate());
    } else {
      let slot = self.install_gate_chain(&meta).await?;
      slot.set_local(meta.gate());
    }
    Ok(meta)
  }

  /// Lists direct child tenant identifiers of `parent_id` using `tenant_child` (table 9).
  pub async fn children_of(&self, parent_id: TenantId) -> Result<Vec<TenantId>> {
    let shard = ShardKey::from_u64(parent_id.get());
    let mut start = Vec::new();
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    loop {
      let txn = self.begin_rel(parent_id, TenantChildRow::TABLE).await?;
      let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), SCAN_PAGE_LIMIT);
      let mut scan = txn.scan(TenantChildRow::TABLE, &range).await?;
      let mut page_cnt = 0usize;
      let mut last_handle: Option<Vec<u8>> = None;
      while page_cnt < SCAN_PAGE_LIMIT
        && scan
          .next_batch(&mut batch, SCAN_PAGE_LIMIT - page_cnt)
          .await?
          > 0
      {
        for raw in batch.iter() {
          page_cnt = page_cnt.saturating_add(1);
          last_handle = Some(raw.handle.to_vec());
          let row: TenantChildRow = decode_row_bytes(raw.val, &mut scratch)?;
          if let Some(child_id) = TenantId::new(row.child_id) {
            out.push(child_id);
          }
        }
      }
      drop(scan);
      txn.rollback().await?;
      if page_cnt < SCAN_PAGE_LIMIT {
        break;
      }
      let Some(mut next_start) = last_handle else {
        break;
      };
      next_start.push(0);
      start = next_start;
    }
    Ok(out)
  }

  /// Allocates one globally monotonic identifier from `global_alloc` (table 250).
  pub async fn alloc_global_u8(&self, category: u8) -> Result<u64> {
    let mut txn = self
      .begin_rel(TenantId::ROOT, GlobalAllocRow::TABLE)
      .await?;
    let key = GlobalAllocRowKey { category };
    let next = match GlobalAllocRow::get(&txn, &key).await? {
      Some(row) => row.next_id.max(1),
      None => 1,
    };
    let updated = GlobalAllocRow {
      category,
      next_id: next.saturating_add(1),
    };
    GlobalAllocRow::put(&mut txn, &updated).await?;
    txn.commit().await?;
    Ok(next)
  }

  /// Allocates one globally monotonic identifier for a named category.
  pub async fn alloc_global(&self, category: &[u8]) -> Result<u64> {
    self.alloc_global_u8(alloc_category(category)).await
  }

  /// Returns a cached metadata snapshot when already loaded on this core.
  pub fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    self.meta_cache.borrow_mut().get(tenant_id.get()).cloned()
  }
}
