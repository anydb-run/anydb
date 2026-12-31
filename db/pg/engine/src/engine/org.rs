//! Tenant administration, frozen-account checks, usage store and seed helpers.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, RoleId, TimeoutBudget, TimeoutCeiling, now_ms};
use anydb_catalog::DatabaseMeta;
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey, TenantChildRow, TenantChildRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{
  AllocCategory, CapMask, CreateChildReq, TenantMeta, TenantPlaneSpi, is_valid_route_slug,
};
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, EngineId, EngineMask, RowScratch, SchemaId, TenantId,
};
use anydb_usage::{KvUsageStore, UsageSink};

use super::*;
use crate::{repl::EmbedReplSlotView, sql::pinned, static_rel::decode_projected_row_at};

const ORG_SCAN_LIMIT: usize = 4_096;

fn decode_row<R: RelStaticTable>(raw: &anydb_spi_rel::RawRow<'_>) -> Result<R> {
  let mut scratch = RowScratch::new();
  let decoded = decode_projected_row_at(
    &R::SCHEMA,
    raw.shard,
    raw.handle,
    raw.val,
    &[],
    &mut scratch,
  )
  .map_err(|_| Error::Config(Box::new(String::from("static row decode failed"))))?;
  R::decode(&decoded)
    .map_err(|_| Error::Config(Box::new(String::from("typed static row decode failed"))))
}

pub(super) async fn scan_shard<R: RelStaticTable, T: RelTxn>(
  txn: &T,
  tenant_id: TenantId,
) -> Result<Vec<R>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let range = RowRange::all_in_shard(shard, usize::MAX);
  let mut scan = txn.scan(R::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, ORG_SCAN_LIMIT).await? > 0 {
    for raw in batch.iter() {
      out.push(decode_row::<R>(&raw)?);
    }
  }
  Ok(out)
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Point-checks whether `role_id` is frozen inside `org_id` without scanning.
  pub(crate) async fn is_account_frozen_by_id(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    login: &str,
    _budget: TimeoutBudget,
  ) -> Result<bool> {
    let (observed_gen, cached) = {
      let cache = self.inval.org_cache.borrow();
      let g = cache.frozen_gen();
      (g, cache.get_frozen(org_id, login, g))
    };
    if let Some(frozen) = cached {
      return Ok(frozen);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let frozen = match TenantId::new(org_id.get()) {
      Some(tenant_id) => {
        let txn = self
          .rel_catalog()
          .begin(
            tenant_id,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            PrincipalRow::TABLE,
          )
          .await?;
        let row = PrincipalRow::get(
          &txn,
          &PrincipalRowKey {
            tenant_id: tenant_id.get(),
            principal_id: role_id.get(),
          },
        )
        .await?;
        let _ = txn.rollback().await;
        row.is_some_and(|p| p.frozen || p.disabled)
      }
      None => false,
    };
    let cache = self.inval.org_cache.borrow();
    let cur_gen = cache.frozen_gen();
    if !cache.insert_frozen_if_fresh(org_id, login, frozen, observed_gen, cur_gen)
      && let Some(fresh) = cache.get_frozen(org_id, login, cur_gen)
    {
      return Ok(fresh);
    }
    Ok(frozen)
  }

  /// Whether `login` is frozen inside `org_id`.
  pub(crate) async fn is_account_frozen(
    &self,
    org_id: OrgId,
    login: &str,
    _budget: TimeoutBudget,
  ) -> Result<bool> {
    let (observed_gen, cached) = {
      let cache = self.inval.org_cache.borrow();
      let g = cache.frozen_gen();
      (g, cache.get_frozen(org_id, login, g))
    };
    if let Some(frozen) = cached {
      return Ok(frozen);
    }
    let _interest = self.begin_org_load(org_id).await?;
    let frozen = match TenantId::new(org_id.get()) {
      Some(tenant_id) => {
        let txn = self
          .rel_catalog()
          .begin(
            tenant_id,
            AnydbSpiTypeDatabaseId::new(0),
            SchemaId::new(0),
            PrincipalRow::TABLE,
          )
          .await?;
        let principal_li = scan_shard::<PrincipalRow, _>(&txn, tenant_id).await?;
        let _ = txn.rollback().await;
        principal_li
          .into_iter()
          .find(|p| p.name.eq_ignore_ascii_case(login))
          .is_some_and(|p| p.frozen || p.disabled)
      }
      None => false,
    };
    let cache = self.inval.org_cache.borrow();
    let cur_gen = cache.frozen_gen();
    if !cache.insert_frozen_if_fresh(org_id, login, frozen, observed_gen, cur_gen)
      && let Some(fresh) = cache.get_frozen(org_id, login, cur_gen)
    {
      return Ok(fresh);
    }
    Ok(frozen)
  }

  /// Updates the cached frozen-account state from the ordered CDC stream.
  #[inline]
  pub(crate) fn set_account_frozen_cached(&self, org_id: OrgId, login: &str, frozen: bool) {
    self
      .inval
      .org_cache
      .borrow()
      .bump_frozen(org_id, login, frozen);
  }

  /// Returns the committed raw usage mirror observed for `(org_id, db_id)`.
  pub fn committed_usage(&self, org_id: OrgId, db_id: DatabaseId) -> RawUsageDelta {
    self
      .runtime
      .usage_committed
      .borrow()
      .get(&(org_id.get(), db_id.get()))
      .copied()
      .unwrap_or_default()
  }

  /// Opens a read-only view of the logical replication slots of one database.
  #[must_use]
  pub fn repl_backend(&self, org_id: u64, db_id: u64) -> EmbedReplSlotView<B> {
    EmbedReplSlotView::new(self.backend.clone(), org_id, db_id)
  }

  /// Resolves a login or admin tenant hint (`#<id>`, `root`, route slug, child name, or `default`).
  pub(crate) async fn resolve_tenant_id(&self, raw: &str) -> Result<Option<TenantId>> {
    if let Some(org_id) = self.catalog.dir.borrow().org(raw)
      && !self.inval.org_cache.borrow().is_tenant_meta_dirty(org_id)
      && let Some(tid) = TenantId::new(org_id.get())
    {
      return Ok(Some(tid));
    }
    if let Some(tid) =
      TenantPlaneSpi::resolve_tenant_name(self.tenant_plane().as_ref(), raw).await?
    {
      if !raw.starts_with('#') {
        self
          .catalog
          .dir
          .borrow_mut()
          .insert_org(raw, OrgId::new(tid.get()));
      }
      return Ok(Some(tid));
    }
    let txn = self
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    let child = TenantChildRow::get(
      &txn,
      &TenantChildRowKey {
        parent_id: TenantId::ROOT.get(),
        name: raw.to_owned(),
      },
    )
    .await?;
    let _ = txn.rollback().await;
    if let Some(row) = child {
      return Ok(TenantId::new(row.child_id));
    }
    if raw.eq_ignore_ascii_case("default")
      && TenantPlaneSpi::load_tenant(self.tenant_plane().as_ref(), TenantId::ROOT)
        .await?
        .is_some()
    {
      return Ok(Some(TenantId::ROOT));
    }
    Ok(None)
  }

  /// Installs the worker usage sink bound to the Infra collector ring.
  pub fn set_usage_sink(&self, sink: UsageSink) {
    *self.runtime.usage_sink.borrow_mut() = Some(sink);
    self.runtime.meta_backpressured.set(false);
  }

  /// Builds the KV-backed usage store of this core.
  pub fn usage_store(&self) -> Result<KvUsageStore<B>> {
    Ok(KvUsageStore::new(self.sys_kv_backend()).with_engine(EngineId::PG, self.kv_backend()))
  }

  /// Installs the invalidation producer forwarding local DDL updates to the Infra core.
  pub fn set_invalidation_tx(&self, tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>) {
    *self.inval.inv_tx.borrow_mut() = Some(tx);
  }

  /// Forwards one tenant control-plane change to every sibling worker core.
  pub(crate) fn forward_org_invalidation(&self, org_id: OrgId) {
    self.forward_invalidation(CatalogInvalidation::org(org_id.get()));
  }

  /// Loads one tenant descriptor by identifier.
  pub async fn get_org(&self, org_id: OrgId, _budget: TimeoutBudget) -> Result<Option<TenantMeta>> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    Ok(TenantPlaneSpi::load_tenant(self.tenant_plane().as_ref(), tenant_id).await?)
  }

  fn mount_org(&self, meta: &TenantMeta) {
    let id = OrgId::new(meta.tenant_id);
    let mut dir = self.catalog.dir.borrow_mut();
    if meta.parent_id == TenantId::ROOT.get() {
      dir.insert_org(&meta.name, id);
      if meta.tenant_id == TenantId::ROOT.get() {
        // The default database routes to the root without renaming it.
        dir.org_by_name.insert(LocalHipStr::from("default"), id);
      }
    } else {
      // Nested names are unique only within their parent. Workers bind by id.
      dir
        .org_name
        .insert(id, LocalHipStr::from(meta.name.as_str()));
    }
  }

  fn publish_org(&self, meta: &TenantMeta) {
    let id = OrgId::new(meta.tenant_id);
    self.mount_org(meta);
    self.invalidate_sys_org_cache(id);
    self.forward_org_invalidation(id);
  }

  /// Replaces an existing descriptor only at the observed tenant epoch.
  pub async fn update_org(&self, meta: &TenantMeta) -> Result<()> {
    let id = TenantId::new(meta.tenant_id)
      .ok_or_else(|| Error::Config(Box::new(String::from("tenant id must not be zero"))))?;
    let committed = TenantPlaneSpi::mutate_tenant(
      self.tenant_plane().as_ref(),
      TenantId::ROOT,
      id,
      |current| current.clone_from(meta),
    )
    .await?;
    self
      .catalog
      .dir
      .borrow_mut()
      .evict_org_names(OrgId::new(id.get()));
    self.publish_org(&committed);
    Ok(())
  }

  /// Creates one tenant and indexes its name.
  pub async fn create_org(&self, name: &str, timeout: TimeoutCeiling) -> Result<TenantMeta> {
    self
      .resolve_or_create_org(name, timeout)
      .await
      .map(|(meta, _)| meta)
  }

  /// Ensures the control-plane id is mounted before publishing it to PG.
  pub async fn ensure_org_id(
    &self,
    org_id: OrgId,
    name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<TenantMeta> {
    let id = TenantId::new(org_id.get())
      .ok_or_else(|| Error::Config(Box::new(String::from("org id must not be zero"))))?;
    self
      .ensure_org(Some(id), name, timeout)
      .await
      .map(|(meta, _)| meta)
  }

  /// Returns the descriptor and whether this call created the tenant.
  async fn ensure_org(
    &self,
    requested: Option<TenantId>,
    name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, bool)> {
    let plane = self.tenant_plane();
    if !TenantPlaneSpi::is_bootstrap_completed(plane.as_ref()).await? {
      let pg_mask = EngineMask::one(EngineId::PG)
        .ok_or_else(|| Error::Config(Box::new(String::from("PG engine bit out of range"))))?;
      TenantPlaneSpi::bootstrap_root(plane.as_ref(), pg_mask).await?;
    }
    if let Some(id) = requested
      && let Some(existing) = TenantPlaneSpi::load_tenant(plane.as_ref(), id).await?
    {
      if existing.timeout_ceiling == timeout.statement_ms {
        self.mount_org(&existing);
        return Ok((existing, false));
      }
      let updated = TenantPlaneSpi::mutate_tenant(plane.as_ref(), TenantId::ROOT, id, |m| {
        m.timeout_ceiling = timeout.statement_ms
      })
      .await?;
      self.publish_org(&updated);
      return Ok((updated, false));
    }
    let meta = TenantPlaneSpi::create_child(
      plane.as_ref(),
      CreateChildReq {
        caller: TenantId::ROOT,
        parent_id: TenantId::ROOT,
        name,
        route_slug: is_valid_route_slug(name).then_some(name),
        requested,
        timeout: Some(timeout.statement_ms),
      },
    )
    .await?;
    self.publish_org(&meta);
    Ok((meta, true))
  }

  /// Returns the descriptor and whether this call created it.
  pub(crate) async fn resolve_or_create_org(
    &self,
    name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, bool)> {
    if let Some(tid) = self.resolve_tenant_id(name).await?
      && let Some(meta) = TenantPlaneSpi::load_tenant(self.tenant_plane().as_ref(), tid).await?
    {
      self.mount_org(&meta);
      return Ok((meta, false));
    }
    let root = name.eq_ignore_ascii_case("default") || name.eq_ignore_ascii_case("root");
    self
      .ensure_org(root.then_some(TenantId::ROOT), name, timeout)
      .await
  }

  /// Seeds one tenant, database and superuser used by embedded sessions.
  pub async fn seed(
    &self,
    org_name: &str,
    db_name: &str,
    role_name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, DatabaseMeta, PgRoleRecord)> {
    let org = pinned(|| self.create_org(org_name, timeout)).await?;
    let org_id = OrgId::new(org.tenant_id);
    // Keep org interest pinned until `ensure_database` installs a resident
    // database entry, so `get_role_by_name` releasing its load guard does not
    // purge `org_by_name` while the tenant has no resident databases yet.
    let _interest = self.begin_org_load(org_id).await?;
    let existing_role = self
      .get_role_by_name(org_id, role_name, TimeoutBudget::empty())
      .await?;
    let owner_id = match existing_role.as_ref() {
      Some(role) => role.role_id,
      None => {
        let id = self
          .catalog
          .sys_id
          .next_global_id(
            AllocCategory::Principal.code(),
            now_ms(),
            TimeoutBudget::empty(),
          )
          .await?;
        RoleId::new(id)
      }
    };
    let db = pinned(|| self.ensure_database(org_id, db_name, owner_id)).await?;
    let role = match existing_role {
      Some(existing) => existing,
      None => {
        pinned(|| {
          self.create_role_with_id(
            CreateRoleSpec {
              org_id,
              allowed_db_id: Some(db.db_id),
              name: role_name,
              superuser: true,
              inherit: true,
              cap_mask: CapMask::ALL,
              can_login: true,
              can_create_db: true,
              can_create_role: true,
              bypass_rls: true,
              can_replicate: true,
              scram_verifier: None,
            },
            owner_id,
          )
        })
        .await?
      }
    };
    Ok((org, db, role))
  }
}
