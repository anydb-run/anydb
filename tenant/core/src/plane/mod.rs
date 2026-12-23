//! Tenant tree storage over R03 `anydb_rel_sys` static tables, CDC-driven
//! per-core gate cache with `>= 50ms` fail-closed stale guard, and atomic 5-item bootstrap.

mod cdc;
mod retire;

use core::cell::{Cell, RefCell};
use std::{
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::{
  CredentialRow, GlobalAllocRow, GlobalAllocRowKey, GlobalRouteRow, GlobalRouteRowKey, GrantRow,
  GrantRowKey, PrincipalPgRow, PrincipalRow, PrincipalRowKey, ResourceRow, ResourceRowKey,
  TenantChildRow, TenantRow, TenantRowKey, TriggerErrorRecord, TriggerErrorRecordKey,
  TriggerRuleRecord,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{
  CdcCursor, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange,
  ShardKey,
};
use anydb_spi_tenant::MAX_TENANT_DEPTH;
use anydb_spi_type::{
  DatabaseId, Datum, EngineId, EngineMask, IndexId, PrincipalId, SchemaId, TenantId,
};
use anydb_store::{KvRelEngine, KvRelTxn};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  event::stage_tenant_created_in_txn,
  gate::GateSlot,
  key::{
    ALLOC_BOOTSTRAP_COMPLETED, ALLOC_CREDENTIAL, ALLOC_ERROR, ALLOC_EVENT, ALLOC_PRINCIPAL,
    ALLOC_RESOURCE, ALLOC_RETIRE_TASK, ALLOC_RULE, ALLOC_TENANT, ROUTE_KIND_TENANT_SLUG,
    alloc_category, decode_row_bytes, encode_static_row, insert_only, mount_control_plane_rel,
  },
  model::{
    CAP_TENANT_ADMIN, PrincipalRecord, ResourceRecord, TenantMeta, is_valid_route_slug,
    parse_tenant_route,
  },
};

const DEFAULT_STALE_LIMIT: Duration = Duration::from_millis(50);
const IDX_PRINCIPAL_NAME: IndexId = IndexId::new(1);
const IDX_RESOURCE_NAME: IndexId = IndexId::new(1);
const SCAN_PAGE_LIMIT: usize = 4096;

type LeaseEntry = (TenantId, PrincipalId, EngineId);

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

/// Per-core `!Send` tenant control plane backed by `KvRelEngine` over `anydb_rel_sys`.
pub struct TenantPlane<S> {
  pub(crate) rel: KvRelEngine<S>,
  pub(crate) gate_cache: RefCell<HashMap<u64, Rc<GateSlot>>>,
  pub(crate) meta_cache: RefCell<HashMap<u64, TenantMeta>>,
  pub(crate) rule_cache: RefCell<HashMap<u64, Vec<TriggerRuleRecord>>>,
  pub(crate) active_leases: RefCell<HashMap<u64, LeaseEntry>>,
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
      gate_cache: RefCell::new(HashMap::new()),
      meta_cache: RefCell::new(HashMap::new()),
      rule_cache: RefCell::new(HashMap::new()),
      active_leases: RefCell::new(HashMap::new()),
      lease_seq: Cell::new(1),
      cdc_cursor: Cell::new(CdcCursor::ZERO),
      last_cdc_sync: Cell::new(Instant::now()),
      stale_limit: Cell::new(DEFAULT_STALE_LIMIT),
    })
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

  pub(crate) async fn begin_rel(&self, tenant_id: TenantId, table: anydb_spi_type::TableId) -> Result<KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin(tenant_id, DatabaseId::new(0), SchemaId::new(0), table)
        .await?,
    )
  }

  /// Checks whether the atomic 5-item root bootstrap transaction completed.
  pub async fn is_bootstrap_completed(&self) -> Result<bool> {
    let txn = self.begin_rel(TenantId::ROOT, GlobalAllocRow::TABLE).await?;
    let marker = GlobalAllocRow::get(
      &txn,
      &GlobalAllocRowKey {
        category: ALLOC_BOOTSTRAP_COMPLETED,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(marker.is_some_and(|row| row.next_id > 0))
  }

  /// Executes the atomic 5-item `CreateOnly` bootstrap transaction:
  /// 1. `global_alloc` seeds
  /// 2. Root `tenant` row (id 1) + route slug
  /// 3. Root admin `principal` (id 1) + `principal_pg` + tenant-admin `grant`
  /// 4. Root admin `credential` (id 1)
  /// 5. `bootstrap_completed` marker (`global_alloc` category 255)
  ///
  /// Fails with [`Error::Conflict`] if any item already exists.
  pub async fn bootstrap_root_atomic(
    &self,
    admin_name: &str,
    cred_kind: u8,
    verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<TenantMeta> {
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, TenantRow::TABLE).await?;

    // Item 1: global_alloc seeds (all CreateOnly).
    let seeds = [
      (ALLOC_TENANT, 2),
      (ALLOC_PRINCIPAL, 2),
      (ALLOC_CREDENTIAL, 2),
      (ALLOC_RESOURCE, 1),
      (ALLOC_RULE, 1),
      (ALLOC_ERROR, 1),
      (ALLOC_EVENT, 1),
      (ALLOC_RETIRE_TASK, 1),
    ];
    for (category, next_id) in seeds {
      insert_only(&mut txn, &GlobalAllocRow { category, next_id }).await?;
    }

    // Item 2: root tenant row + global route slug.
    let root_meta = TenantMeta {
      tenant_id: TenantId::ROOT.get(),
      parent_id: TenantId::ROOT.get(),
      ancestor_li: vec![TenantId::ROOT.get()],
      name: String::from("root"),
      route_slug: Some(String::from("root")),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: engine_mask.raw(),
      timeout_ceiling: 60_000,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &root_meta.to_row()).await?;
    insert_only(
      &mut txn,
      &GlobalRouteRow {
        route_key: slug_route_key("root"),
        tenant_id: TenantId::ROOT.get(),
        engine_id: 0,
        resource_id: 0,
        kind: ROUTE_KIND_TENANT_SLUG,
      },
    )
    .await?;

    // Item 3: root admin principal (kind = 1 bootstrap system superuser) + PG metadata + full grant.
    let admin_principal = PrincipalRow {
      principal_id: 1,
      tenant_id: TenantId::ROOT.get(),
      name: admin_name.to_owned(),
      kind: 1,
      disabled: false,
      frozen: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &admin_principal).await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id: 1,
        tenant_id: TenantId::ROOT.get(),
        pg_oid: 10,
        can_login: true,
        superuser: true,
        can_create_db: true,
        can_create_role: true,
        bypass_rls: true,
        can_replicate: true,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    insert_only(
      &mut txn,
      &GrantRow {
        tenant_id: TenantId::ROOT.get(),
        resource_id: 0,
        principal_id: 1,
        cap_mask: u64::MAX,
        grantor_id: 1,
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;

    // Item 4: root admin credential.
    insert_only(
      &mut txn,
      &CredentialRow {
        credential_id: 1,
        tenant_id: TenantId::ROOT.get(),
        principal_id: 1,
        engine_id: EngineId::PG.get(),
        kind: cred_kind,
        cred_key: admin_name.to_owned(),
        verifier: verifier.to_vec(),
        created_ms: ts,
        expires_ms: None,
        last_used_ms: None,
        disabled: false,
      },
    )
    .await?;

    // Item 5: atomic bootstrap completion marker.
    insert_only(
      &mut txn,
      &GlobalAllocRow {
        category: ALLOC_BOOTSTRAP_COMPLETED,
        next_id: 1,
      },
    )
    .await?;

    txn.commit().await?;
    self.meta_cache.borrow_mut().insert(TenantId::ROOT.get(), root_meta.clone());
    self
      .rule_cache
      .borrow_mut()
      .entry(TenantId::ROOT.get())
      .or_default();
    self.ensure_gate_slot(TenantId::ROOT).await?;
    Ok(root_meta)
  }

  /// Idempotently bootstraps root tenant `1` and global allocators.
  pub async fn bootstrap_root(&self, engine_mask: EngineMask) -> Result<TenantMeta> {
    if self.is_bootstrap_completed().await? {
      let existing = self.load_tenant(TenantId::ROOT).await?.ok_or(Error::NotFound)?;
      self.prepare_tenant(TenantId::ROOT).await?;
      return Ok(existing);
    }
    match self
      .bootstrap_root_atomic("root", 1, b"", engine_mask)
      .await
    {
      Ok(meta) => Ok(meta),
      Err(Error::Conflict) if self.is_bootstrap_completed().await? => {
        let existing = self.load_tenant(TenantId::ROOT).await?.ok_or(Error::NotFound)?;
        self.prepare_tenant(TenantId::ROOT).await?;
        Ok(existing)
      }
      Err(err) => Err(err),
    }
  }

  /// Resets or installs the root admin credential and lifts any disabled/frozen flags.
  pub async fn reset_root_credential(
    &self,
    engine_id: EngineId,
    cred_kind: u8,
    verifier: &[u8],
  ) -> Result<()> {
    if !self.is_bootstrap_completed().await? {
      return Err(Error::NotFound);
    }
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, PrincipalRow::TABLE).await?;
    let mut admin = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: TenantId::ROOT.get(),
        principal_id: 1,
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    admin.disabled = false;
    admin.frozen = false;
    admin.updated_ms = ts;
    PrincipalRow::put(&mut txn, &admin).await?;

    let cred = CredentialRow {
      credential_id: 1,
      tenant_id: TenantId::ROOT.get(),
      principal_id: 1,
      engine_id: engine_id.get(),
      kind: cred_kind,
      cred_key: admin.name,
      verifier: verifier.to_vec(),
      created_ms: ts,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    CredentialRow::put(&mut txn, &cred).await?;
    txn.commit().await?;
    Ok(())
  }

  /// Loads one tenant row by id from KV (updating cache).
  pub async fn load_tenant(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    let txn = self.begin_rel(tenant_id, TenantRow::TABLE).await?;
    let row = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: tenant_id.get(),
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    let meta = TenantMeta::from_row(row);
    self.meta_cache.borrow_mut().insert(tenant_id.get(), meta.clone());
    Ok(Some(meta))
  }

  /// Resolves a route slug to its owning tenant identifier via `global_route`.
  pub async fn resolve_route_slug(&self, slug: &str) -> Result<Option<TenantId>> {
    let txn = self.begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE).await?;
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
      return Err(Error::Spi(anydb_spi_tenant::Error::InvalidArgument(
        "invalid tenant route slug",
      )));
    }
    self.prepare_tenant(parent_id).await?;
    let parent = self.cached_tenant(parent_id).ok_or(Error::NotFound)?;
    if !parent.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    let parent_path = parent.ancestor_path()?;
    if parent_path.depth() >= MAX_TENANT_DEPTH {
      return Err(Error::Spi(anydb_spi_tenant::Error::DepthExceeded));
    }
    if parent.child_limit > 0 {
      let existing = self.children_of(parent_id).await?;
      if existing.len() >= parent.child_limit as usize {
        return Err(Error::Spi(anydb_spi_tenant::Error::QuotaExceeded));
      }
    }

    let child_raw = self.alloc_global_u8(ALLOC_TENANT).await?;
    let child_id = TenantId::new(child_raw).ok_or(Error::InvalidRow("zero tenant id"))?;
    let path = parent_path.push(child_id)?;
    let ts = now_ms();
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

    // Atomically write route slug, child edge, tenant row, and matched trigger outbox rows
    // in a single transaction so tenant creation and event staging commit or roll back together.
    let mut txn = self.store().begin(None).await?;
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
    txn.put_cond(pkey, pval, WriteCond::IfAbsent)?;

    let (tkey, tval) = encode_static_row(&self.rel, &meta.to_row())?;
    if txn.get(&tkey, None).await?.is_some() {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }
    txn.put_cond(tkey, tval, WriteCond::IfAbsent)?;

    if let Err(err) = stage_tenant_created_in_txn(self, &mut txn, &meta, &path) {
      let _ = txn.rollback().await;
      return Err(err);
    }

    match txn.commit(None).await {
      Ok(_) => {}
      Err(KvErr::AlreadyExists | KvErr::Conflict) => return Err(Error::Conflict),
      Err(err) => return Err(Error::Kv(err)),
    }

    self.meta_cache.borrow_mut().insert(child_id.get(), meta.clone());
    self.rule_cache.borrow_mut().entry(child_id.get()).or_default();
    let _ = self.ensure_gate_slot(child_id).await?;
    Ok(meta)
  }

  /// Suspends or resumes one tenant subtree with O(1) gate write propagation.
  pub async fn set_suspended(&self, caller: TenantId, target: TenantId, suspended: bool) -> Result<TenantMeta> {
    if target.is_root() && suspended {
      return Err(Error::PermissionDenied);
    }
    self.mutate_tenant(caller, target, |meta| meta.suspended = suspended).await
  }

  /// Tenant subtree re-parenting (`ALTER TENANT ... SET PARENT`) is rejected cleanly.
  pub async fn move_tenant(&self, _caller: TenantId, _target: TenantId, _new_parent: TenantId) -> Result<()> {
    Err(Error::Unsupported("tenant ancestor paths are immutable; subtree move is not allowed"))
  }

  /// Atomically mutates tenant metadata and updates this core's gate slot.
  pub async fn mutate_tenant<F>(&self, caller: TenantId, target: TenantId, mutate: F) -> Result<TenantMeta>
  where
    F: FnOnce(&mut TenantMeta),
  {
    let mut meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if !meta.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    mutate(&mut meta);
    meta.epoch = meta.epoch.saturating_add(1);
    meta.updated_ms = now_ms();
    self.put_tenant_meta(&meta).await?;
    let slot = self.ensure_gate_slot(target).await?;
    slot.set_local(meta.gate());
    Ok(meta)
  }

  /// Lists direct child tenant identifiers of `parent_id` using `tenant_child` (table 9).
  pub async fn children_of(&self, parent_id: TenantId) -> Result<Vec<TenantId>> {
    let txn = self.begin_rel(parent_id, TenantChildRow::TABLE).await?;
    let shard = ShardKey::from_u64(parent_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(TenantChildRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    while scan.next_batch(&mut batch, SCAN_PAGE_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: TenantChildRow = decode_row_bytes(raw.val)?;
        if let Some(child_id) = TenantId::new(row.child_id) {
          out.push(child_id);
        }
      }
    }
    txn.rollback().await?;
    Ok(out)
  }

  /// Allocates one globally monotonic identifier from `global_alloc` (table 250).
  pub async fn alloc_global_u8(&self, category: u8) -> Result<u64> {
    let mut txn = self.begin_rel(TenantId::ROOT, GlobalAllocRow::TABLE).await?;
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

  /// Loads one principal record along with its tenant-wide capability grant.
  pub async fn get_principal(&self, tenant_id: TenantId, principal_id: u64) -> Result<Option<PrincipalRecord>> {
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let Some(row) = PrincipalRow::get(&txn, &PrincipalRowKey { tenant_id: tenant_id.get(), principal_id }).await? else {
      txn.rollback().await?;
      return Ok(None);
    };
    let cap_mask = GrantRow::get(
      &txn,
      &GrantRowKey {
        tenant_id: tenant_id.get(),
        resource_id: 0,
        principal_id,
      },
    )
    .await?
    .map_or(0, |grant| grant.cap_mask);
    txn.rollback().await?;
    Ok(Some(PrincipalRecord::from_row(row, cap_mask)))
  }

  /// Loads one logical resource record from `resource` (table 4).
  pub async fn get_resource(&self, tenant_id: TenantId, resource_id: u64) -> Result<Option<ResourceRecord>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let row = ResourceRow::get(&txn, &ResourceRowKey { tenant_id: tenant_id.get(), resource_id }).await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    let cred_id = self.resource_credential_id(tenant_id, resource_id).await?;
    Ok(Some(ResourceRecord::from_row(row, cred_id)))
  }

  /// Lists all logical resources belonging to `tenant_id`.
  pub async fn resources_of(&self, tenant_id: TenantId) -> Result<Vec<ResourceRecord>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut row_li = Vec::new();
    while scan.next_batch(&mut batch, SCAN_PAGE_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: ResourceRow = decode_row_bytes(raw.val)?;
        row_li.push(row);
      }
    }
    txn.rollback().await?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      let cred_id = self.resource_credential_id(tenant_id, row.resource_id).await?;
      out.push(ResourceRecord::from_row(row, cred_id));
    }
    Ok(out)
  }

  /// Loads one stored trigger error row from `trigger_error` (table 8).
  pub async fn get_trigger_error(&self, tenant_id: TenantId, error_id: u64) -> Result<Option<TriggerErrorRecord>> {
    let txn = self.begin_rel(tenant_id, TriggerErrorRecord::TABLE).await?;
    let row = TriggerErrorRecord::get(&txn, &TriggerErrorRecordKey { tenant_id: tenant_id.get(), error_id }).await?;
    txn.rollback().await?;
    Ok(row)
  }

  /// Looks up a resource by `(tenant_id, namespace, engine_id, name)` via unique index.
  pub async fn resource_by_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
  ) -> Result<Option<ResourceRecord>> {
    let table = self.rel.table_handle(ResourceRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_RESOURCE_NAME,
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Text(namespace),
        Datum::Uint2(engine_id),
        Datum::Text(name),
      ],
    );
    let Some(handle) = self.rel.kv().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = ResourceRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    self.get_resource(tenant_id, pk.resource_id).await
  }

  /// Looks up a principal by `(tenant_id, name)` via unique index.
  pub async fn principal_by_name(&self, tenant_id: TenantId, name: &str) -> Result<Option<PrincipalRecord>> {
    let table = self.rel.table_handle(PrincipalRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_PRINCIPAL_NAME,
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    );
    let Some(handle) = self.rel.kv().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = PrincipalRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    self.get_principal(tenant_id, pk.principal_id).await
  }

  /// Lists all principals of `tenant_id` along with their raw `kind` tag.
  async fn list_principals_with_kind(&self, tenant_id: TenantId) -> Result<Vec<(PrincipalRecord, u8)>> {
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(PrincipalRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut row_li = Vec::new();
    while scan.next_batch(&mut batch, SCAN_PAGE_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: PrincipalRow = decode_row_bytes(raw.val)?;
        row_li.push((row.principal_id, row.kind));
      }
    }
    txn.rollback().await?;
    let mut out = Vec::with_capacity(row_li.len());
    for (principal_id, kind) in row_li {
      if let Some(rec) = self.get_principal(tenant_id, principal_id).await? {
        out.push((rec, kind));
      }
    }
    Ok(out)
  }

  /// Disables one principal while refusing to disable the last active tenant admin.
  pub async fn disable_principal(&self, caller: &anydb_spi_tenant::AuthSession, principal_id: u64) -> Result<PrincipalRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let Some(mut record) = self.get_principal(caller.tenant_id, principal_id).await? else {
      return Err(Error::NotFound);
    };
    if record.cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN && record.enabled {
      let all = self.list_principals_with_kind(caller.tenant_id).await?;
      let remaining = all
        .iter()
        .filter(|(other, kind)| {
          other.principal_id != principal_id
            && *kind == 0
            && other.enabled
            && (other.cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN)
        })
        .count();
      if remaining == 0 {
        return Err(Error::PermissionDenied);
      }
    }
    record.enabled = false;
    record.updated_ms = now_ms();
    let mut txn = self.begin_rel(caller.tenant_id, PrincipalRow::TABLE).await?;
    PrincipalRow::put(&mut txn, &record.to_row()).await?;
    txn.commit().await?;
    Ok(record)
  }

  pub(crate) async fn put_tenant_meta(&self, meta: &TenantMeta) -> Result<()> {
    let Some(tenant_id) = TenantId::new(meta.tenant_id) else {
      return Err(Error::InvalidRow("zero tenant id"));
    };
    let mut txn = self.begin_rel(tenant_id, TenantRow::TABLE).await?;
    TenantRow::put(&mut txn, &meta.to_row()).await?;
    txn.commit().await?;
    self.meta_cache.borrow_mut().insert(tenant_id.get(), meta.clone());
    Ok(())
  }

  /// Returns a cached metadata snapshot when already loaded on this core.
  pub fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    self.meta_cache.borrow().get(&tenant_id.get()).cloned()
  }
}
