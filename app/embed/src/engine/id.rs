//! Durable identifier and sequence allocation.
//!
//! The wall-clock milliseconds passed to `SysIdAllocator` and `AutoIdCache`
//! are coarse refill hints only. Durable ordering, CAS arbitration and lease
//! expiry come from PD TSO timestamps, never from the caller's wall clock.

use anydb_ddl::Error as DdlError;

use super::*;

impl EngineCtx {
  /// Current local catalog epoch used for snapshot and plan caching.
  #[inline]
  pub fn catalog_epoch(&self) -> u64 {
    self.catalog_epoch.get()
  }

  /// Shared online DDL executor of this core, created on first use.
  ///
  /// Every executor carries a process-unique durable DDL shard lease owner, so
  /// reusing one executor lets consecutive statements renew the same lease
  /// instead of colliding with the still-live lease of the previous one.
  ///
  /// # Errors
  ///
  /// Returns the executor configuration failure.
  pub(crate) fn ddl_executor(&self) -> anydb_ddl::Result<Rc<DdlExecutor<KvBackend>>> {
    if let Some(executor) = self.ddl_exec.borrow().clone() {
      return Ok(executor);
    }
    let executor = Rc::new(DdlExecutor::new(
      self
        .try_kv_backend()
        .map_err(|_| DdlError::Unsupported("no TiKV client is attached to this engine"))?,
      DEFAULT_DDL_SHARD_CNT,
      self.catalog_epoch.get(),
    )?);
    *self.ddl_exec.borrow_mut() = Some(Rc::clone(&executor));
    Ok(executor)
  }

  /// Allocates one distributed user schema identifier (never colliding with `public`).
  pub async fn alloc_schema_id(&self, budget: TimeoutBudget) -> Result<SchemaId> {
    let now = now_ms();
    loop {
      let id = self
        .sys_id
        .next_schema_id(now, budget)
        .await
        .map_err(Error::AutoId)?;
      if id != DEFAULT_SCHEMA_ID {
        return Ok(id);
      }
    }
  }

  /// Allocates one distributed view identifier inside `(tenant_id, db_id)`.
  pub async fn alloc_view_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .sys_id
      .next_view_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)?;
    u32::try_from(raw).map_err(|_| {
      Error::AutoId(AutoIdErr::Overflow {
        max: i64::from(u32::MAX),
      })
    })
  }

  /// Allocates one distributed PostgreSQL OID inside `(tenant_id, db_id)`.
  pub async fn alloc_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    self
      .sys_id
      .next_oid(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Allocates one distributed synthetic row handle inside `(tenant_id, db_id)`.
  pub async fn alloc_row_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .sys_id
      .next_row_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Advances the local catalog epoch after a local DDL mutation and broadcasts it.
  #[inline]
  pub fn bump_catalog_epoch(&self) -> u64 {
    self.schema_fence_lease.borrow_mut().clear();
    let next = self.catalog_epoch.get().saturating_add(1);
    self.catalog_epoch.set(next);
    if let Some(tx) = self.inv_tx.borrow().as_ref() {
      let _ = tx.try_send(CatalogInvalidation::All { new_epoch: next });
    }
    next
  }

  /// Builds the shared sequence allocation handles of this core.
  fn sequence_runtime(&self) -> SequenceRuntime {
    SequenceRuntime::new(
      Rc::clone(&self.auto_id),
      Rc::clone(&self.catalog),
      Rc::clone(&self.dir),
      Rc::clone(&self.sequence),
    )
  }

  /// Resolves the distributed key of one sequence.
  pub(crate) fn sequence_auto_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: u32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    self
      .sequence_runtime()
      .auto_key(tenant_id, db_id, schema_id, name, pg_oid)
  }

  /// Reserves the next value of one sequence from the distributed allocator.
  pub(crate) async fn alloc_sequence_nextval(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .sequence_runtime()
      .alloc_nextval(tenant_id, db_id, schema_id, name, budget)
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval`.
  pub(crate) async fn refill_sequence_pending(&self, budget: TimeoutBudget) -> Result<()> {
    self.sequence_runtime().refill_pending(budget).await
  }

  /// Persists and rebases a sequence watermark to `(value, is_called)`.
  pub(crate) async fn reset_sequence(
    &self,
    req: &SetvalRequest,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.sequence_runtime().apply_setval(req, budget).await
  }

  /// Records the cancel-hub width used by this node's server-allocated pids.
  pub fn set_pid_route_core_cnt(&self, core_cnt: usize) {
    self.pid_route_core_cnt.set(core_cnt);
  }

  /// Records the worker core index of this engine inside its compute node.
  pub fn set_core_id(&self, core_id: usize) {
    self.core_id.set(core_id);
  }

  /// Whether the wire `pid` was allocated by the server core `core`.
  ///
  /// Without cancel routing every embedded pid belongs to this core. With a
  /// routed hub, the pid stores its owner in `pid % core_cnt`, so a listener
  /// claims only the cancel rows of its own listener core.
  pub(crate) fn owns_wire_pid(&self, core: usize, pid: u32) -> bool {
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt <= 1 {
      return true;
    }
    pid_core(core_cnt, pid)
      .and_then(|owner| usize::try_from(owner).ok())
      .is_some_and(|owner| owner == core)
  }

  /// Whether `pid` was allocated by a server of this compute node.
  ///
  /// Server pids embed the node id in the routed slot, while sessions opened
  /// without a server use [`embedded_pid`] and carry the node id in the high
  /// bits. Either layout lets a listener suppress its own node's echo even
  /// after the sending backend disconnected.
  pub(crate) fn owns_backend_pid(&self, pid: u32) -> bool {
    if pid == 0 {
      return false;
    }
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt == 0 {
      return ((pid >> 16) & 0x7fff) == (self.node_id & 0x7fff);
    }
    is_local_pid(core_cnt, self.node_id, pid)
  }

  /// Cancel token of the local backend `pid`, when it is still registered.
  pub(crate) fn session_cancel_token(&self, pid: u32) -> Option<AbortToken> {
    self
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|reg| reg.source.token())
  }

  /// Builds the cluster advisory facade attached to one session's `SysContext`.
  pub(crate) fn advisory_remote(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Rc<AdvisoryRemote> {
    let cancel = self.session_cancel_token(u32::try_from(session).unwrap_or(0));
    self.advisory.remote(tenant, db, session, budget, cancel)
  }

  /// Builds the callback a system-function host uses to reserve sequence values.
  pub(crate) fn sequence_refill_hook(&self, budget: TimeoutBudget) -> SequenceRefillHook {
    let runtime = self.sequence_runtime();
    SequenceRefillHook::new(Rc::new(move || {
      let runtime = runtime.clone();
      Box::pin(async move {
        runtime
          .refill_pending(budget)
          .await
          .map_err(|err| AnydbSysviewError::NotFound(err.to_string()))
      })
    }))
  }

  /// Reloads every persisted catalog object across `SYS_META_DB..=SYS_META_EXT`.
  ///
  /// Decodes the full cluster state before mutating in-memory structures so an
  /// interrupted reload never leaves the core partially cleared.
  ///
  /// # Errors
  ///
  /// Returns catalog read or decode failure.
  pub async fn reload_catalog(&self, budget: TimeoutBudget) -> Result<bool> {
    let Some(mut loaded) = catalog_store::load_catalog_snapshot(&self.catalog, budget).await?
    else {
      self.dir_dirty.set(false);
      return Ok(false);
    };
    let loaded_acl = take(&mut loaded.acl);
    let (stale_pre_key_li, changed_seq_idx_li) = self.diff_sequence_reload(&loaded.sequence_li);
    for key in stale_pre_key_li {
      self.auto_id.invalidate(key);
    }
    self.dir.borrow_mut().apply_loaded(&loaded);
    self.acl.borrow_mut().apply_loaded(loaded_acl);
    // Only invalidate cached allocation windows whose persisted sequence state
    // changed or disappeared; keep untouched databases' cached windows intact.
    self.sequence.borrow_mut().clear_all();
    for idx in changed_seq_idx_li {
      if let Some((tenant_id, db_id, entry)) = loaded.sequence_li.get(idx)
        && let Ok((key, _)) = self.sequence_auto_key(
          *tenant_id,
          *db_id,
          entry.meta.schema_id,
          entry.meta.name.as_str(),
          entry.meta.pg_oid,
        )
      {
        self.auto_id.invalidate(key);
      }
    }
    {
      let mut reg = self.plugin_reg.borrow_mut();
      self
        .plugin_host
        .restore_catalog_ext_li(&loaded.extension_li, &loaded.c_func_li, &mut reg);
    }
    {
      let dir = self.dir.borrow();
      self.tier2.restore_catalog_state(
        loaded,
        |tenant_id, db_id, schema_id| {
          dir
            .schema_by_id(tenant_id, db_id, schema_id)
            .map(|schema| schema.name.to_string())
            .unwrap_or_else(|| String::from("public"))
        },
        |table_id, col_id| {
          dir
            .table_by_id_any(TableId::new(table_id))
            .and_then(|table| table.meta.column(col_id))
            .is_none_or(|col| col.pg_type != SqlType::TsVector)
        },
        |snapshot| {
          let spec = KvHnsw {
            phys_table_id: snapshot.phys_table_id,
            index_id: IndexId::new(snapshot.index_id),
            scope_id: snapshot.scope_id,
          };
          self
            .try_kv_backend()
            .ok()
            .and_then(|backend| KvHnswIndex::new(backend, spec, snapshot.metric, 4096).ok())
        },
      );
    }
    self.table_store.borrow_mut().clear();
    self.schema_fence_lease.borrow_mut().clear();
    self.dir_dirty.set(false);
    // Sessions cache the catalog snapshot by epoch, so a reload must advance
    // it or the next statement keeps resolving against the pre-DDL directory.
    self
      .catalog_epoch
      .set(self.catalog_epoch.get().saturating_add(1));
    Ok(true)
  }

  /// Reloads persisted directory metadata if a cross-core invalidation marked this core dirty.
  ///
  /// # Errors
  ///
  /// Returns catalog read or decode failure.
  pub async fn sync_catalog_if_dirty(&self) -> Result<()> {
    self
      .sync_catalog_if_dirty_budget(TimeoutBudget::empty())
      .await
  }

  /// Reloads persisted directory metadata under an explicit statement budget when dirty.
  pub async fn sync_catalog_if_dirty_budget(&self, budget: TimeoutBudget) -> Result<()> {
    if !self.dir_dirty.get() {
      return Ok(());
    }
    let _ = self.reload_catalog(budget).await?;
    Ok(())
  }

  /// Finds auto-id keys whose persisted sequence metadata changed or disappeared.
  fn diff_sequence_reload(
    &self,
    loaded_seq_li: &[(TenantId, DatabaseId, SequenceEntry)],
  ) -> (Vec<AutoIdKey>, Vec<usize>) {
    let mut loaded_key_map = HashMap::default();
    let mut pre_lookup_li = Vec::new();
    let mut changed_idx_li = Vec::new();
    {
      let dir = self.dir.borrow();
      let prev_map = dir.persisted_seq_map();
      for (idx, (tenant_id, db_id, entry)) in loaded_seq_li.iter().enumerate() {
        let key = (
          *tenant_id,
          *db_id,
          entry.meta.schema_id,
          entry.meta.name.clone(),
        );
        let sig = SequenceSpecSig::from_entry(entry);
        loaded_key_map.insert(key.clone(), ());
        match prev_map.get(&key) {
          Some(prev) if *prev == sig => {}
          Some(_) => {
            changed_idx_li.push(idx);
            pre_lookup_li.push((
              *tenant_id,
              *db_id,
              entry.meta.schema_id,
              entry.meta.name.clone(),
              entry.meta.pg_oid,
            ));
          }
          None => changed_idx_li.push(idx),
        }
      }
      for (key, sig) in prev_map {
        if !loaded_key_map.contains_key(key) {
          pre_lookup_li.push((key.0, key.1, key.2, key.3.clone(), sig.pg_oid));
        }
      }
    }
    let mut pre_key_li = Vec::with_capacity(pre_lookup_li.len());
    for (tenant_id, db_id, schema_id, name, pg_oid) in pre_lookup_li {
      if let Ok((key, _)) =
        self.sequence_auto_key(tenant_id, db_id, schema_id, name.as_str(), pg_oid)
      {
        pre_key_li.push(key);
      }
    }
    (pre_key_li, changed_idx_li)
  }
}
