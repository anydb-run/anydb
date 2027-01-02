//! Tenant tree storage over R03 `anydb_rel_sys` static tables, CDC-driven
//! per-core gate cache with `>= 50ms` fail-closed stale guard, and atomic root bootstrap.

mod binding;
mod bootstrap;
mod cdc;
mod query;
mod retire;
mod spi;
mod write;

use core::cell::{Cell, RefCell};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_autoid::{AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId as BaseDatabaseId, OrgId, TimeoutBudget, now_instant};
use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, TenantChildRow, TenantRow, TenantRowKey, TriggerRuleRecord,
};
pub(crate) use anydb_spi_kv::push_unique_fence;
use anydb_spi_kv::{CdcCursor, KvErr, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelScan, RelTable, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::TenantErr;
use anydb_spi_type::{DatabaseId, DeadlineMs, RowScratch, SchemaId, TableId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};
pub use bootstrap::{
  BootstrapCredential, BootstrapRootOutcome, ROOT_CREDENTIAL_ENGINES, format_s3_access_key,
  format_s3_access_key_u64,
};
pub(crate) use cdc::retired_gate;
use hio_sync::AbortToken;

use crate::{
  cache::{DEFAULT_CACHE_CAP, GateCache, PlaneCache},
  error::{Error, Result},
  gate::GateSlot,
  key::{AllocCategory, decode_row_buf, decode_row_bytes, mount_control_plane_rel},
  lease::LeaseRegistry,
  model::{TenantMeta, parse_tenant_route, tenant_meta_from_row},
};

const DEFAULT_STALE_LIMIT: Duration = Duration::from_millis(50);
const SCAN_PAGE_LIMIT: usize = 64;
const TENANT_READ_RETRY_LIMIT: usize = 4;
const S3_ACCESS_KEY_ROUTE_PREFIX: &str = "s3ak:";

thread_local! {
  static NEXT_PLANE_ID: Cell<u64> = const { Cell::new(1) };
}

fn is_transient_tenant_read_err(err: &Error) -> bool {
  matches!(
    err,
    Error::Kv(
      KvErr::Conflict
        | KvErr::KeyLocked
        | KvErr::LockTimeout
        | KvErr::Unavailable(_)
        | KvErr::SnapshotTooOld
        | KvErr::StaleEpoch { .. }
        | KvErr::NotOwner { .. }
    ) | Error::Spi(TenantErr::Timeout | TenantErr::Unavailable(_))
  )
}

#[derive(Clone, Default)]
pub(crate) struct RuleCacheEntry {
  pub(crate) epoch: Option<u64>,
  pub(crate) rules: Vec<TriggerRuleRecord>,
}

/// Current wall clock in milliseconds.
#[inline]
pub(crate) fn now_ms() -> u64 {
  anydb_base::now_ms()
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

/// Per-core `!Send` tenant control plane backed by `KvRelEngine` over `anydb_rel_sys`.
pub struct TenantPlane<S: KvStore> {
  instance_id: u64,
  pub(crate) rel: KvRelEngine<S>,
  pub(crate) sys_id: SysIdAllocator<KvAutoIdStore<S>>,
  pub(crate) gate_cache: RefCell<GateCache>,
  pub(crate) retired_gate_cache: RefCell<PlaneCache<()>>,
  pub(crate) meta_cache: RefCell<PlaneCache<TenantMeta>>,
  pub(crate) rule_cache: RefCell<PlaneCache<RuleCacheEntry>>,
  pub(crate) leases: RefCell<LeaseRegistry>,
  pub(crate) lease_ttl_ms: Cell<u64>,
  pub(crate) grace_ms: Cell<u64>,
  #[cfg(feature = "test-support")]
  pub(crate) lease_clock_override_ms: Cell<Option<u64>>,
  pub(crate) lease_clock_anchor: Instant,
  #[cfg(feature = "test-support")]
  pub(crate) clock_override_ms: Cell<Option<u64>>,
  pub(crate) lease_seq: Cell<u64>,
  pub(crate) cdc_cursor: Cell<CdcCursor>,
  pub(crate) last_cdc_sync: Cell<Instant>,
  pub(crate) stale_limit: Cell<Duration>,
}

impl<S: KvStore> TenantPlane<S> {
  /// Returns the monotonic identifier assigned to this `TenantPlane` instance.
  #[must_use]
  pub fn instance_id(&self) -> u64 {
    self.instance_id
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Creates a tenant control plane mounting all 21 R03 static schemas.
  pub fn new(store: S) -> Result<Self> {
    let instance_id = NEXT_PLANE_ID.with(|next| {
      let id = next.get();
      next.set(id.wrapping_add(1).max(1));
      id
    });
    let sys_id = SysIdAllocator::new(KvAutoIdStore::new(store.clone()), AutoIdCfg::default())?;
    Ok(Self {
      instance_id,
      rel: mount_control_plane_rel(store),
      sys_id,
      gate_cache: RefCell::new(GateCache::new_gate(DEFAULT_CACHE_CAP)),
      retired_gate_cache: RefCell::new(PlaneCache::new(DEFAULT_CACHE_CAP)),
      meta_cache: RefCell::new(PlaneCache::new(DEFAULT_CACHE_CAP)),
      rule_cache: RefCell::new(PlaneCache::new(DEFAULT_CACHE_CAP)),
      leases: RefCell::new(LeaseRegistry::new()),
      lease_ttl_ms: Cell::new(30_000),
      grace_ms: Cell::new(0),
      #[cfg(feature = "test-support")]
      lease_clock_override_ms: Cell::new(None),
      lease_clock_anchor: now_instant(),
      #[cfg(feature = "test-support")]
      clock_override_ms: Cell::new(None),
      lease_seq: Cell::new(1),
      cdc_cursor: Cell::new(CdcCursor::ZERO),
      last_cdc_sync: Cell::new(now_instant()),
      stale_limit: Cell::new(DEFAULT_STALE_LIMIT),
    })
  }

  /// Updates the per-cache entry bound on this core, invalidating any evicted gate slots.
  pub fn set_cache_cap(&self, cap: usize) {
    self.gate_cache.borrow_mut().set_cap(cap);
    self.retired_gate_cache.borrow_mut().set_cap(cap);
    self.meta_cache.borrow_mut().set_cap(cap);
    self.rule_cache.borrow_mut().set_cap(cap);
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
  #[cfg(feature = "test-support")]
  pub fn set_lease_ttl_ms(&self, ttl_ms: u64) {
    self.lease_ttl_ms.set(ttl_ms);
  }

  /// Configures the disconnect grace window retained after lease release.
  #[cfg(feature = "test-support")]
  pub fn set_grace_ms(&self, grace_ms: u64) {
    self.grace_ms.set(grace_ms);
  }

  /// Overrides the logical wall clock in milliseconds (`None` restores system time).
  #[cfg(feature = "test-support")]
  pub fn set_clock_ms(&self, ms: Option<u64>) {
    self.clock_override_ms.set(ms);
  }

  /// Returns the current wall-clock timestamp in milliseconds (or the logical override if set).
  #[inline]
  pub(crate) fn current_ms(&self) -> u64 {
    #[cfg(feature = "test-support")]
    if let Some(ms) = self.clock_override_ms.get() {
      return ms;
    }
    now_ms()
  }

  /// Overrides the logical lease clock in milliseconds (`None` restores the monotonic runtime clock).
  #[cfg(feature = "test-support")]
  pub fn set_lease_clock_ms(&self, ms: Option<u64>) {
    self.lease_clock_override_ms.set(ms);
  }

  /// Returns the current monotonic lease clock timestamp in milliseconds.
  #[inline]
  pub fn lease_now_ms(&self) -> u64 {
    #[cfg(feature = "test-support")]
    if let Some(ms) = self.lease_clock_override_ms.get() {
      return ms;
    }
    let elapsed = now_instant().saturating_duration_since(self.lease_clock_anchor);
    elapsed
      .as_secs()
      .saturating_mul(1_000)
      .saturating_add(u64::from(elapsed.subsec_millis()))
  }

  /// Returns the current deadline clock timestamp for external callers passing wall-clock `DeadlineMs`.
  ///
  /// When a test overrides `lease_clock_override_ms`, deadline checks follow that override so
  /// lease-clock deadline tests keep working; otherwise they follow `current_ms()` until external
  /// callers migrate from wall-clock `DeadlineMs` to monotonic deadlines.
  #[inline]
  pub(crate) fn external_deadline_now_ms(&self) -> u64 {
    #[cfg(feature = "test-support")]
    if let Some(ms) = self.lease_clock_override_ms.get() {
      return ms;
    }
    self.current_ms()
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
    self.gate_cache.borrow_mut().insert(key, slot);
  }

  pub(crate) fn remove_gate_cache(&self, key: u64) {
    self.gate_cache.borrow_mut().remove(key);
  }

  /// Upserts one tenant snapshot into the local meta, gate, and rule caches only when
  /// its epoch is not older than any cached snapshot on this core.
  pub(crate) fn upsert_cached_tenant(&self, meta: &TenantMeta) -> bool {
    let key = meta.tenant_id;
    let meta_stale = self
      .meta_cache
      .borrow()
      .peek(key)
      .is_some_and(|existing| meta.epoch < existing.epoch);
    let gate_stale = self
      .gate_cache
      .borrow()
      .peek(key)
      .is_some_and(|slot| meta.epoch < slot.local_gate().epoch.get());
    let rule_stale = self
      .rule_cache
      .borrow()
      .peek(key)
      .is_some_and(|entry| entry.epoch.is_some_and(|epoch| meta.epoch < epoch));
    if meta_stale || gate_stale || rule_stale {
      return false;
    }
    self.retired_gate_cache.borrow_mut().remove(key);
    self.meta_cache.borrow_mut().insert(key, meta.clone());
    if let Some(slot) = self.gate_cache.borrow().peek(key).cloned()
      && slot.is_valid()
    {
      slot.set_local_monotonic(meta.gate());
    }
    let rule_older = self
      .rule_cache
      .borrow()
      .peek(key)
      .is_some_and(|entry| entry.epoch.is_some_and(|epoch| epoch < meta.epoch));
    if rule_older {
      self.rule_cache.borrow_mut().remove(key);
    }
    true
  }

  /// Returns whether the tenant has a locally retired gate tombstone.
  #[inline]
  pub fn is_retired_gate(&self, tenant_id: TenantId) -> bool {
    self
      .retired_gate_cache
      .borrow()
      .peek(tenant_id.get())
      .is_some()
  }

  pub(crate) fn mark_retired_gate(&self, tenant_id: TenantId) {
    self
      .retired_gate_cache
      .borrow_mut()
      .insert(tenant_id.get(), ());
  }

  pub(crate) fn retire_local_tenant(&self, tenant_id: TenantId) {
    let raw = tenant_id.get();
    self.remove_gate_cache(raw);
    self.meta_cache.borrow_mut().remove(raw);
    self.rule_cache.borrow_mut().remove(raw);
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

  pub(crate) async fn begin_rel(&self, tenant_id: TenantId, table: TableId) -> Result<KvRelTxn<S>> {
    self.begin_rel_with_deadline(tenant_id, table, None).await
  }

  pub(crate) async fn begin_rel_with_deadline(
    &self,
    tenant_id: TenantId,
    table: TableId,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin_with_deadline(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          table,
          deadline,
        )
        .await?,
    )
  }

  /// Reads one tenant row at LATEST without allocating a timestamped transaction read snapshot.
  pub(crate) async fn fetch_tenant_row_latest(
    &self,
    tenant_id: TenantId,
  ) -> Result<Option<TenantRow>> {
    let table = self.rel.table_handle(TenantRow::TABLE)?;
    let key = TenantRowKey {
      tenant_id: tenant_id.get(),
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let row_key = table.row_key(&shard, &handle)?;
    let Some(raw) = self.store().get(row_key.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut scratch = RowScratch::new();
    Ok(Some(decode_row_bytes(
      row_key.as_slice(),
      &raw,
      &mut scratch,
    )?))
  }

  pub(crate) async fn fetch_tenant_uncached(
    &self,
    tenant_id: TenantId,
  ) -> Result<Option<TenantMeta>> {
    Ok(
      self
        .fetch_tenant_row_latest(tenant_id)
        .await?
        .map(tenant_meta_from_row),
    )
  }

  fn check_read_budget(
    &self,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> Result<()> {
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(Error::Spi(TenantErr::Cancelled));
    }
    if let Some(dl) = deadline
      && self.external_deadline_now_ms() > dl.get()
    {
      return Err(Error::Spi(TenantErr::Timeout));
    }
    Ok(())
  }

  /// Loads one tenant row from KV with bounded cooperative retry across transient failover windows.
  pub(crate) async fn load_tenant_uncached_bounded(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
    abort: Option<&AbortToken>,
  ) -> Result<Option<TenantMeta>> {
    let mut attempt = 0usize;
    loop {
      self.check_read_budget(deadline, abort)?;
      match self.fetch_tenant_uncached(tenant_id).await {
        Ok(Some(meta)) => {
          self.upsert_cached_tenant(&meta);
          return Ok(Some(meta));
        }
        Ok(None) => return Ok(None),
        Err(err) if is_transient_tenant_read_err(&err) && attempt + 1 < TENANT_READ_RETRY_LIMIT => {
          attempt += 1;
          self.check_read_budget(deadline, abort)?;
          hio_exec::yield_now().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Loads one tenant row by id from KV (updating bounded metadata cache).
  pub async fn load_tenant(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    self.load_tenant_uncached(tenant_id).await
  }

  /// Loads one tenant row directly from KV and refreshes the local metadata cache.
  pub async fn load_tenant_uncached(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    self
      .load_tenant_uncached_bounded(tenant_id, None, None)
      .await
  }

  /// Reads one global route row at LATEST without allocating a timestamped transaction snapshot.
  async fn fetch_global_route_latest(&self, route_key: String) -> Result<Option<GlobalRouteRow>> {
    let table = self.rel.table_handle(GlobalRouteRow::TABLE)?;
    let key = GlobalRouteRowKey { route_key };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let row_key = table.row_key(&shard, &handle)?;
    let Some(raw) = self.store().get(row_key.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut scratch = RowScratch::new();
    Ok(Some(decode_row_bytes(
      row_key.as_slice(),
      &raw,
      &mut scratch,
    )?))
  }

  /// Resolves a route slug to its owning tenant identifier via `global_route`.
  pub async fn resolve_route_slug(&self, slug: &str) -> Result<Option<TenantId>> {
    let row = self.fetch_global_route_latest(slug_route_key(slug)).await?;
    Ok(row.and_then(|r| TenantId::new(r.tenant_id)))
  }

  /// Resolves an S3 access-key route key to its owning tenant identifier.
  pub async fn resolve_s3_access_key_tenant(&self, access_key: &str) -> Result<Option<TenantId>> {
    let row = self
      .fetch_global_route_latest(format!("{S3_ACCESS_KEY_ROUTE_PREFIX}{access_key}"))
      .await?;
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

  async fn cache_committed_tenant(&self, meta: TenantMeta) -> Result<TenantMeta> {
    let target = meta.tenant_id;
    if self.upsert_cached_tenant(&meta) {
      let cached_slot = self.gate_cache.borrow().peek(target).cloned();
      if let Some(slot) = cached_slot
        && slot.is_valid()
      {
        slot.set_local_monotonic(meta.gate());
      } else {
        self.install_gate_chain(&meta).await?;
      }
    }
    Ok(meta)
  }

  /// Lists direct child tenant identifiers of `parent_id` using `tenant_child` (table 9).
  pub async fn children_of(&self, parent_id: TenantId) -> Result<Vec<TenantId>> {
    self.children_of_with_deadline(parent_id, None).await
  }

  /// Lists direct child tenant identifiers of `parent_id` using `tenant_child` (table 9)
  /// with an optional KV deadline.
  pub async fn children_of_with_deadline(
    &self,
    parent_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<TenantId>> {
    let shard = ShardKey::from_u64(parent_id.get());
    let mut start = Vec::new();
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut out = Vec::new();
    loop {
      let txn = self
        .begin_rel_with_deadline(parent_id, TenantChildRow::TABLE, deadline)
        .await?;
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
          let row: TenantChildRow = decode_row_buf(raw, &mut scratch)?;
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

  /// Allocates one sharded cluster-global identifier via `SysIdAllocator`.
  pub(crate) async fn next_global_id(&self, category: AllocCategory) -> Result<u64> {
    Ok(
      self
        .sys_id
        .next_global_id(category.code(), self.current_ms(), TimeoutBudget::empty())
        .await?,
    )
  }

  /// Allocates one PostgreSQL role OID scoped to `(tenant_id, db_id = 0)`.
  pub(crate) async fn next_principal_pg_oid(&self, tenant_id: TenantId) -> Result<u32> {
    Ok(
      self
        .sys_id
        .next_oid(
          OrgId::new(tenant_id.get()),
          BaseDatabaseId::new(0),
          self.current_ms(),
          TimeoutBudget::empty(),
        )
        .await?,
    )
  }

  /// Allocates one sequential control-plane identifier for `category` from the
  /// per-core window reserved against the category's durable `SYS_AUTOID` row.
  pub(crate) async fn next_global_seq(&self, category: AllocCategory) -> Result<u64> {
    Ok(
      self
        .sys_id
        .next_global_seq(category.code(), self.current_ms(), TimeoutBudget::empty())
        .await?,
    )
  }

  /// Raises the durable next-identifier floor of `category` without lowering it.
  ///
  /// Explicitly inserted identifiers call this so later automatic allocations
  /// never reuse them; the resident window of this core is evicted so the next
  /// allocation refills from the raised watermark.
  pub async fn raise_alloc_floor(&self, category: AllocCategory, next_id: u64) -> Result<()> {
    let watermark = next_id
      .checked_sub(1)
      .ok_or(Error::InvalidRow("zero allocator floor"))?;
    let watermark = i64::try_from(watermark).map_err(|_| AutoIdErr::Overflow { max: i64::MAX })?;
    self
      .sys_id
      .force_rebase(
        AutoIdKey::global_seq(category.code()),
        AutoIdKind::GlobalSeq,
        watermark,
        TimeoutBudget::empty(),
      )
      .await?;
    Ok(())
  }

  /// Allocates one compact control-plane identifier for `category`.
  pub async fn alloc_id(&self, category: AllocCategory) -> Result<u64> {
    self.next_global_seq(category).await
  }

  /// Allocates one globally monotonic identifier for a known single-byte category.
  pub async fn alloc_global_u8(&self, category: u8) -> Result<u64> {
    let category = AllocCategory::from_code(category)
      .ok_or(Error::Unsupported("unknown global_alloc category"))?;
    self.alloc_id(category).await
  }

  /// Allocates one globally monotonic identifier for a named category.
  pub async fn alloc_global(&self, category: &[u8]) -> Result<u64> {
    let category = AllocCategory::from_name(category)
      .ok_or(Error::Unsupported("unknown global_alloc category"))?;
    self.alloc_id(category).await
  }

  /// Returns whether `tenant_id` metadata is currently cached on this core without cloning.
  #[inline]
  pub fn has_cached_tenant(&self, tenant_id: TenantId) -> bool {
    self.meta_cache.borrow().contains_key(tenant_id.get())
  }

  /// Returns a cached metadata snapshot when already loaded on this core.
  pub fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    self.meta_cache.borrow_mut().get(tenant_id.get()).cloned()
  }
}
