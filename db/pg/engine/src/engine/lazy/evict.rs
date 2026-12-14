//! Database scope eviction, staleness marking and drop tombstones.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Marks one database stale after a non-drop invalidation.
  ///
  /// The caller has already applied the matching scoped catalog invalidation
  /// to the L1 cache and the schema proof. Resident `dir`, `tier2`,
  /// `plugin_reg`, `table_store` and `sequence` state stays untouched: the next
  /// entry point replaces it atomically, so an in-flight statement never sees an
  /// empty directory. `applied_inv_gen` stays unchanged: an in-flight load may
  /// still publish its older snapshot, which is a valid view to read, while the
  /// advanced `inv_gen` keeps the scope stale for the next entry point. Only
  /// `drop_autoid` windows are dropped eagerly because a removed or repartitioned
  /// table must not keep minting identifiers.
  ///
  /// This is also the single recovery entry for a stale-schema retry: marking
  /// the scope stale lets the next [`Self::ensure_db_loaded`] read one fresh
  /// snapshot and replace the resident view atomically.
  pub fn mark_db_stale(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    new_epoch: u64,
    drop_autoid: Option<TableId>,
  ) -> u64 {
    let epoch = {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((tenant_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      entry.epoch = entry.epoch.saturating_add(1).max(new_epoch);
      entry.loaded = false;
      entry.epoch
    };
    self.sync_executor_epoch(tenant_id, db_id, epoch);
    if let Some(table_id) = drop_autoid {
      // A removed or repartitioned embedded table keys its windows by physical
      // id, so invalidate through the same component the allocator uses.
      let table_key = match self
        .catalog
        .dir
        .borrow()
        .table_by_id(tenant_id, db_id, table_id)
      {
        Some(table) => {
          match AutoIdKey::column_table_component(table_id.get(), table.meta.phys_table_id) {
            Ok(key) => key,
            Err(err) => {
              log::warn!(
                "auto-id table component of table {} stayed unresolved: {err}",
                table_id.get()
              );
              table_id.get()
            }
          }
        }
        None => table_id.get(),
      };
      self
        .catalog
        .auto_id
        .0
        .invalidate_table(tenant_id.get(), db_id.get(), table_key);
      let _ = self
        .catalog
        .sys_id
        .invalidate_table(tenant_id.get(), db_id.get(), table_key);
    }
    self.cluster.lock_wake.signal();
    epoch
  }

  /// Evicts one database at storage timestamp `drop_ts` and fences older reads.
  pub(crate) fn evict_db_scope_at(&self, tenant_id: TenantId, db_id: DatabaseId, drop_ts: Tso) {
    self.evict_db_scope_inner(tenant_id, db_id, drop_ts, false);
  }

  /// Evicts any resident generation of `(tenant_id, db_id)` before a same-name
  /// database is created again.
  ///
  /// A remote `DROP DATABASE` whose CDC event has not reached this core yet
  /// leaves the previous generation in the local directory. The descriptors and
  /// module state of that generation must not leak into the recreated database,
  /// while `exist_ts` is preserved so the delayed drop stays causally older.
  pub(crate) fn evict_stale_db_gen(&self, tenant_id: TenantId, db_id: DatabaseId) {
    // A recreated database must not inherit a cached descriptor, name hint or
    // resident object of the previous generation, even when the local
    // directory never observed that generation. The eviction always runs, so
    // the L1 cache is cleared as well, while `exist_ts` is preserved so the
    // delayed drop stays causally older than the recreation.
    self.evict_db_scope_inner(tenant_id, db_id, Tso::ZERO, true);
  }

  /// Evicts one database from every per-core cache and marks it cold.
  fn evict_db_scope_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    drop_ts: Tso,
    keep_exist: bool,
  ) {
    // The L1 table cache and its name hints still hold descriptors of the
    // evicted generation; a recreated database must start from empty state.
    self
      .catalog
      .kv
      .cache()
      .remove_db(tenant_id.get(), db_id.get());
    let table_id_li = self.catalog.dir.borrow().table_id_li(tenant_id, db_id);
    self.catalog.dir.borrow_mut().evict_db(tenant_id, db_id);
    self.catalog.acl.borrow_mut().clear_db(tenant_id, db_id);
    {
      let mut store = self.catalog.table_store.borrow_mut();
      for table_id in &table_id_li {
        store.remove(table_id);
      }
    }
    self
      .catalog
      .sequence
      .borrow_mut()
      .clear_db(tenant_id, db_id);
    self.tier2.evict_db_scope(tenant_id, db_id);
    for table_id in &table_id_li {
      self.tier2.evict_table(tenant_id, db_id, table_id.get());
    }
    {
      // An empty restore removes both extensions and C handlers of the scope.
      let mut reg = self.plugin.reg.borrow_mut();
      self
        .plugin
        .host
        .clear_db_ext_scope(tenant_id, db_id, &mut reg);
    }
    self
      .catalog
      .auto_id
      .0
      .invalidate_db(tenant_id.get(), db_id.get());
    let _ = self
      .catalog
      .sys_id
      .invalidate_db(tenant_id.get(), db_id.get());
    {
      let mut state = self.inval.db_state.borrow_mut();
      let entry = state.entry((tenant_id, db_id)).or_default();
      entry.inv_gen = entry.inv_gen.saturating_add(1);
      entry.evicted_inv_gen = Some(entry.inv_gen);
      entry.dropped_ts = if drop_ts == Tso::ZERO {
        Tso::ZERO
      } else {
        entry.dropped_ts.max(drop_ts)
      };
      if !keep_exist {
        entry.exist_ts = Tso::ZERO;
      }
      entry.loaded = false;
    }
    self.trim_db_tombstone();
  }

  /// Number of inactive drop tombstones retained for causal fencing.
  pub fn db_tombstone_cnt(&self) -> usize {
    self
      .inval
      .db_state
      .borrow()
      .values()
      .filter(|state| !state.loaded && state.exist_ts == Tso::ZERO && state.dropped_ts > Tso::ZERO)
      .count()
  }

  /// Bounds inactive drop tombstones so a long-lived core cannot grow forever.
  ///
  /// Recent tombstones keep the causal fence for a delayed `DatabaseDropped`;
  /// only the oldest inactive entries are dropped once the map exceeds its cap.
  /// A database that was recreated after a drop keeps a non-zero `exist_ts`
  /// and is a live generation, not a pure tombstone, so a stale `loaded` flag
  /// alone must never make it trim-eligible.
  fn trim_db_tombstone(&self) {
    let mut state = self.inval.db_state.borrow_mut();
    if state.len() <= DB_TOMBSTONE_CAP {
      return;
    }
    let mut tomb_li: Vec<DbTomb> = state
      .iter()
      .filter(|(_, item)| !item.loaded && item.exist_ts == Tso::ZERO && item.dropped_ts > Tso::ZERO)
      .map(|(key, item)| (*key, item.dropped_ts))
      .collect();
    if tomb_li.is_empty() {
      return;
    }
    tomb_li.sort_by_key(|(_, ts)| *ts);
    let drop_cnt = state.len().saturating_sub(DB_TOMBSTONE_CAP);
    for (key, _) in tomb_li.into_iter().take(drop_cnt) {
      state.remove(&key);
    }
  }
}
