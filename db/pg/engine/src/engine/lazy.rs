//! Lazy per-database catalog loading and scope-local invalidation.
//!
//! A core never mirrors the whole cluster. The first statement of a session
//! loads exactly the `(tenant_id, db_id)` it names. A non-drop invalidation only
//! marks that scope stale and never empties the resident view, so an in-flight
//! statement keeps observing the previous snapshot until the next entry point
//! atomically replaces it. Caches of sibling tenants and databases are never
//! touched.

use super::*;
use crate::tier2::{HnswEntrySnapshot, RestoreHooks};

/// Maximum number of inactive drop tombstones kept per core.
const DB_TOMBSTONE_CAP: usize = 4_096;
/// One retained drop tombstone: scope key and its drop timestamp.
type DbTomb = ((TenantId, DatabaseId), Tso);

/// One changed sequence whose local windows must be dropped after a reload.
struct SequenceInvalidation {
  /// Schema holding the sequence.
  schema_id: SchemaId,
  /// Sequence name as registered in the directory.
  name: LocalHipStr<'static>,
  /// Distributed allocation key of the sequence.
  key: AutoIdKey,
  /// Storage table component when the sequence owns a serial column.
  table_key: Option<u64>,
}

impl<B: KvClient> EngineCtx<B> {
  /// Monotonic invalidation epoch of one `(tenant_id, db_id)`.
  #[inline]
  pub fn db_epoch(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .map_or(0, |state| state.epoch)
  }

  /// Monotonic invalidation generation of one `(tenant_id, db_id)`.
  ///
  /// Every non-drop invalidation bumps this counter. A loader captures it
  /// before reading storage and only marks the scope loaded when it is
  /// unchanged, so an invalidation arriving across the read survives.
  #[inline]
  pub fn db_inv_gen(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .map_or(0, |state| state.inv_gen)
  }

  /// Registers an in-flight load of one scope and returns its generation.
  ///
  /// A cold scope has no `db_state` entry yet, so a concurrent full or tenant
  /// invalidation would miss it and leave the generation at zero. Registering
  /// the entry before the catalog read makes that invalidation bump this scope,
  /// so the finished snapshot is never published as current.
  #[inline]
  fn begin_db_load(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    let mut state = self.db_state.borrow_mut();
    state.entry((tenant_id, db_id)).or_default().inv_gen
  }

  /// Whether one database is already resident in the tenant catalog.
  #[inline]
  pub fn db_loaded(&self, tenant_id: TenantId, db_id: DatabaseId) -> bool {
    self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .is_some_and(|state| state.loaded)
  }

  /// Advances one database epoch without touching any peer scope.
  ///
  /// `floor` carries the epoch persisted in the descriptors, so a cold core
  /// continues the surviving sequence after a restart or on a peer node that
  /// never observed the invalidations that advanced it.
  pub(crate) fn advance_db_epoch(&self, tenant_id: TenantId, db_id: DatabaseId, floor: u64) -> u64 {
    // The executor may have observed a higher persisted epoch while reading a
    // descriptor for a DDL, so its per-database value is part of the floor.
    let floor = floor.max(self.executor_epoch(tenant_id, db_id));
    let epoch = {
      let mut state = self.db_state.borrow_mut();
      let entry = state.entry((tenant_id, db_id)).or_default();
      entry.epoch = entry.epoch.saturating_add(1).max(floor);
      entry.epoch
    };
    self.sync_executor_epoch(tenant_id, db_id, epoch);
    epoch
  }

  /// Catalog epoch the shared DDL executor has observed for one database.
  #[inline]
  fn executor_epoch(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self.ddl_exec.borrow().as_ref().map_or(0, |executor| {
      executor.observed_catalog_epoch(tenant_id, db_id)
    })
  }

  /// Raises the shared DDL executor to the current database epoch.
  ///
  /// The executor keeps one epoch per database for every descriptor it
  /// publishes. Without this hand-off a core that advanced its epoch through
  /// a restart load or a peer invalidation would still stamp older epochs on
  /// later rewrites and regress the persisted sequence.
  fn sync_executor_epoch(&self, tenant_id: TenantId, db_id: DatabaseId, epoch: u64) {
    if let Some(executor) = self.ddl_exec.borrow().as_ref() {
      executor.observe_catalog_epoch(tenant_id, db_id, epoch);
    }
  }

  /// Publishes one scoped local DDL invalidation to the other worker cores.
  ///
  /// The local core already mutated its own view, so this only advances the
  /// local epoch and forwards the targeted message. It never evicts local state
  /// and never emits [`CatalogInvalidation::All`] on the success path.
  pub fn bump_catalog_epoch(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: Option<TableId>,
  ) -> u64 {
    let msg = match table_id {
      Some(table_id) => CatalogInvalidation::Table {
        tenant_id: tenant_id.get(),
        db_id: db_id.get(),
        schema_id: 0,
        table_id: table_id.get(),
        new_epoch: 0,
      },
      None => CatalogInvalidation::database(tenant_id.get(), db_id.get()),
    };
    let next = self.advance_db_epoch(tenant_id, db_id, 0);
    // The issuing core must apply its own invalidation as well: a retry that
    // still holds the short-lived lease proof must not pass the fence locally.
    self.observe_schema_invalidation(msg);
    self.forward_invalidation(msg);
    next
  }

  /// Forwards one local invalidation to the Infra core without ever dropping it.
  ///
  /// A full ring would silently lose a targeted message and leave a sibling
  /// worker core serving a stale descriptor. The overflow flag instead makes
  /// the next send emit a full invalidation first, which covers every targeted
  /// message that could not be queued.
  pub(crate) fn forward_invalidation(&self, msg: CatalogInvalidation) {
    let tx_ref = self.inv_tx.borrow();
    let Some(tx) = tx_ref.as_ref() else {
      return;
    };
    if self.inv_overflow.replace(false)
      && tx
        .try_send(CatalogInvalidation::All {
          new_epoch: self.max_db_epoch(),
        })
        .is_err()
    {
      self.inv_overflow.set(true);
    }
    if tx.try_send(msg).is_err() {
      self.inv_overflow.set(true);
    }
  }

  /// Records the storage TSO proving `(tenant_id, db_id)` exists.
  pub(crate) fn record_db_created(&self, tenant_id: TenantId, db_id: DatabaseId, create_ts: Tso) {
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.exist_ts = entry.exist_ts.max(create_ts);
  }

  /// Whether a `DatabaseDropped` invalidation at `drop_ts` is causally older
  /// than a recreation already observed in storage.
  pub(crate) fn is_stale_db_drop(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    drop_ts: Tso,
  ) -> bool {
    drop_ts != Tso::ZERO
      && self
        .db_state
        .borrow()
        .get(&(tenant_id, db_id))
        .is_some_and(|state| state.exist_ts >= drop_ts)
  }

  /// Loads one database on demand, returning whether it was cold.
  ///
  /// The caller must own no `dir` borrow across the await. The resident view is
  /// replaced only after the full snapshot has been read, so concurrent tasks of
  /// this core never observe an empty directory mid-load.
  pub async fn ensure_db_loaded(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if self.db_loaded(tenant_id, db_id) {
      return Ok(false);
    }
    let start_inv_gen = self.begin_db_load(tenant_id, db_id);
    let (loaded, read_ts) =
      catalog_store::load_database(&self.catalog, tenant_id, db_id, budget).await?;
    // Hand the core to concurrent tasks before publishing: an invalidation
    // delivered while this snapshot was in flight must be observed by the
    // generation fence instead of being overwritten by the stale read.
    hio::yield_now().await;
    let Some(loaded) = loaded else {
      self.finish_missing_db(tenant_id, db_id, start_inv_gen, read_ts);
      return Ok(false);
    };
    self.apply_loaded_db(tenant_id, db_id, loaded, start_inv_gen)?;
    Ok(true)
  }

  /// Evicts a scope whose storage read found no database row.
  ///
  /// A drop that happened across the read already evicted the scope and
  /// advanced its generation. Evicting again would destroy a database that a
  /// newer generation recreated, so the eviction only runs when the captured
  /// generation is still current and no newer existence TSO was recorded.
  fn finish_missing_db(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    start_inv_gen: u64,
    missing_ts: Tso,
  ) {
    let should_evict = self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .is_some_and(|state| {
        state.inv_gen == start_inv_gen && (missing_ts == Tso::ZERO || state.exist_ts < missing_ts)
      });
    if should_evict {
      self.evict_db_scope_at(tenant_id, db_id, missing_ts);
    }
  }

  /// Populates the tenant database name index used by `pg_database`.
  ///
  /// Only the named tenant is scanned, never the whole cluster. Returns
  /// `true` when the list was fetched from catalog storage.
  pub async fn ensure_tenant_dbs_loaded(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if self.dir.borrow().tenant_dbs_loaded(tenant_id) {
      return Ok(false);
    }
    let db_li = self.catalog.list_database_li(tenant_id, budget).await?;
    self.dir.borrow_mut().apply_tenant_dbs(tenant_id, db_li);
    Ok(true)
  }

  /// Atomically replaces the resident view of one database with `loaded`.
  ///
  /// The snapshot is fully read before this runs and no await separates the
  /// swaps below, so a concurrent task never observes a partially applied
  /// database. `start_inv_gen` is the generation captured before the storage
  /// read; an invalidation that arrived meanwhile keeps the scope stale.
  fn apply_loaded_db(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    loaded: LoadedDb,
    start_inv_gen: u64,
  ) -> Result<()> {
    {
      let state = self.db_state.borrow();
      let Some(entry) = state.get(&(tenant_id, db_id)) else {
        // A drop evicted the scope while the snapshot was in flight.
        return Ok(());
      };
      if entry
        .applied_inv_gen
        .is_some_and(|applied| start_inv_gen < applied)
      {
        // A newer generation already published its own snapshot first.
        return Ok(());
      }
      if entry.applied_inv_gen == Some(start_inv_gen) && loaded.read_ts <= entry.exist_ts {
        // Another load of the same generation published a snapshot at least as
        // new as this one; this older concurrent result must not roll it back.
        return Ok(());
      }
      if entry
        .evicted_inv_gen
        .is_some_and(|evicted| start_inv_gen < evicted)
        && (entry.dropped_ts == Tso::ZERO || loaded.read_ts <= entry.dropped_ts)
      {
        // A drop at or after this snapshot's read TSO evicted the scope; block resurrection.
        return Ok(());
      }
    }
    let old_table_id_li: Vec<u64> = self
      .dir
      .borrow()
      .table_id_li(tenant_id, db_id)
      .into_iter()
      .map(|table_id| table_id.get())
      .collect();
    let changed_seq_li = self.changed_sequence_li(tenant_id, db_id, &loaded);
    // Resolve the affected sequence keys against the outgoing resident view:
    // a removed or rebound sequence is no longer resolvable after the swap.
    let seq_invalidation_li = self.sequence_invalidation_li(tenant_id, db_id, &changed_seq_li);
    {
      let mut dir = self.dir.borrow_mut();
      dir.apply_db_loaded(tenant_id, db_id, &loaded);
    }
    {
      // Old table stores may hold a descriptor superseded by this snapshot.
      let mut store = self.table_store.borrow_mut();
      for table_id in &old_table_id_li {
        store.remove(&TableId::new(*table_id));
      }
    }
    // Sequence invalidation runs immediately after the directory swap and
    // before plugin restoration: a failed plugin restore must only leave the
    // plugin scope stale, never keep an old AutoId window or local cursor.
    self.invalidate_sequence_li(tenant_id, db_id, &seq_invalidation_li);
    self
      .acl
      .borrow_mut()
      .apply_db_loaded(tenant_id, db_id, &loaded.acl);
    {
      let dir = self.dir.borrow();
      self.tier2.restore_db_state(
        tenant_id,
        db_id,
        &old_table_id_li,
        &loaded,
        RestoreHooks {
          resolve_schema: |schema_id| {
            dir
              .schema_by_id(tenant_id, db_id, schema_id)
              .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
          },
          expression_of: |table_id, col_id| {
            dir
              .table_by_id(tenant_id, db_id, TableId::new(table_id))
              .and_then(|table| table.meta.column(col_id))
              .is_none_or(|col| col.pg_type != SqlType::TsVector)
          },
          build_hnsw: |snapshot: &HnswEntrySnapshot| {
            let spec = KvHnsw {
              phys_table_id: snapshot.phys_table_id,
              index_id: IndexId::new(snapshot.index_id),
              scope_id: snapshot.scope_id,
            };
            KvHnswIndex::new(self.kv_backend(), spec, snapshot.metric, 4096).ok()
          },
        },
      );
    }
    {
      let mut reg = self.plugin_reg.borrow_mut();
      if let Err(err) = self.plugin_host.restore_db_ext_li(
        tenant_id,
        db_id,
        &loaded.extension_li,
        &loaded.c_func_li,
        &mut reg,
      ) {
        drop(reg);
        // The restore cleared the scope, so the next entry point must read a
        // fresh snapshot instead of trusting the partially applied one.
        self.mark_db_stale(tenant_id, db_id, 0, None);
        return Err(Error::Session(err.message.to_string()));
      }
    }
    self.advance_db_epoch(tenant_id, db_id, loaded.catalog_epoch);
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.applied_inv_gen = Some(start_inv_gen);
    entry.exist_ts = entry.exist_ts.max(loaded.read_ts);
    if loaded.read_ts > entry.dropped_ts {
      // This snapshot was read after the known drop, so it is a live
      // generation again; it must not stay a trim-eligible tombstone.
      entry.dropped_ts = Tso::ZERO;
    }
    entry.loaded = entry.inv_gen == start_inv_gen;
    Ok(())
  }

  /// Sequences of the resident scope that were removed or whose spec changed.
  ///
  /// The comparison uses the resident sequence entries directly, so no
  /// parallel signature cache is needed to survive a stale invalidation.
  fn changed_sequence_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    loaded: &LoadedDb,
  ) -> Vec<(SchemaId, LocalHipStr<'static>)> {
    let dir = self.dir.borrow();
    if dir.sequence_li(tenant_id, db_id).next().is_none() {
      return Vec::new();
    }
    // Key the fresh specs by schema and name: a rename or a cross-schema move
    // is a miss here even though every numeric field kept its old value.
    let mut next_map: HashMap<(SchemaId, &str), SequenceSpecSig> = HashMap::default();
    for entry in &loaded.sequence_li {
      next_map.insert(
        (entry.meta.schema_id, entry.meta.name.as_str()),
        SequenceSpecSig::from_entry(entry),
      );
    }
    dir
      .sequence_li(tenant_id, db_id)
      .filter(|entry| {
        next_map
          .get(&(entry.meta.schema_id, entry.meta.name.as_str()))
          .is_none_or(|next| *next != SequenceSpecSig::from_entry(entry))
      })
      .map(|entry| (entry.meta.schema_id, entry.meta.name.clone()))
      .collect()
  }

  /// Resolves the allocation key of every changed or removed sequence.
  ///
  /// The outgoing resident view is still in place, so a serial sequence still
  /// resolves through its owning table and a removed sequence still exposes its
  /// `pg_oid`. A sequence whose owning table already vanished falls back to its
  /// independent `(0, pg_oid)` key and logs the mismatch instead of silently
  /// skipping the invalidation.
  fn sequence_invalidation_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    changed_seq_li: &[(SchemaId, LocalHipStr<'static>)],
  ) -> Vec<SequenceInvalidation> {
    if changed_seq_li.is_empty() {
      return Vec::new();
    }
    let dir = self.dir.borrow();
    let mut out = Vec::with_capacity(changed_seq_li.len());
    for (schema_id, name) in changed_seq_li {
      let Some(entry) = dir.sequence_in(tenant_id, db_id, *schema_id, name.as_str()) else {
        continue;
      };
      let pg_oid = entry.meta.pg_oid.get();
      let mut table_key = None;
      let key = if entry.binds_column_auto_id
        && let Some((table_id, col_id)) = entry.owned_by
      {
        match dir.table_by_id(tenant_id, db_id, table_id) {
          Some(table) => match auto_id_key_for_column(&table.meta, col_id) {
            Ok((key, _)) => {
              table_key = Some(key.column_table_id());
              Ok(key)
            }
            Err(err) => {
              log::warn!(
                "auto-id key of sequence {name} in table {} stayed unresolved: {err}",
                table_id.get()
              );
              AutoIdKey::column(tenant_id.get(), db_id.get(), 0, pg_oid)
            }
          },
          None => {
            log::warn!(
              "owning table {} of sequence {name} left the resident view",
              table_id.get()
            );
            AutoIdKey::column(tenant_id.get(), db_id.get(), 0, pg_oid)
          }
        }
      } else {
        AutoIdKey::column(tenant_id.get(), db_id.get(), 0, pg_oid)
      };
      let Ok(key) = key else {
        continue;
      };
      out.push(SequenceInvalidation {
        schema_id: *schema_id,
        name: name.clone(),
        key,
        table_key,
      });
    }
    out
  }

  /// Drops the durable-cursor caches of the sequences a reload changed.
  ///
  /// Only the changed sequence windows and their owning tables are evicted;
  /// every unchanged sequence keeps both its `AutoIdCache` window and its local
  /// last value, so a single remote `ALTER SEQUENCE` never shakes the whole
  /// database.
  fn invalidate_sequence_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    item_li: &[SequenceInvalidation],
  ) {
    if item_li.is_empty() {
      return;
    }
    let mut sequence = self.sequence.borrow_mut();
    for item in item_li {
      self.auto_id.0.invalidate(item.key);
      if let Some(table_key) = item.table_key {
        self
          .auto_id
          .0
          .invalidate_table(tenant_id.get(), db_id.get(), table_key);
      }
      sequence.invalidate_seq(tenant_id, db_id, item.schema_id, item.name.as_str());
    }
  }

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
      let mut state = self.db_state.borrow_mut();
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
      let table_key = match self.dir.borrow().table_by_id(tenant_id, db_id, table_id) {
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
        .auto_id
        .0
        .invalidate_table(tenant_id.get(), db_id.get(), table_key);
      let _ = self
        .sys_id
        .invalidate_table(tenant_id.get(), db_id.get(), table_key);
    }
    self.lock_wake.signal();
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
    self.catalog.cache().remove_db(tenant_id.get(), db_id.get());
    let table_id_li = self.dir.borrow().table_id_li(tenant_id, db_id);
    self.dir.borrow_mut().evict_db(tenant_id, db_id);
    self.acl.borrow_mut().clear_db(tenant_id, db_id);
    {
      let mut store = self.table_store.borrow_mut();
      for table_id in &table_id_li {
        store.remove(table_id);
      }
    }
    self.sequence.borrow_mut().clear_db(tenant_id, db_id);
    self.tier2.evict_db_scope(tenant_id, db_id);
    for table_id in &table_id_li {
      self.tier2.evict_table(tenant_id, db_id, table_id.get());
    }
    {
      // An empty restore removes both extensions and C handlers of the scope.
      let mut reg = self.plugin_reg.borrow_mut();
      self
        .plugin_host
        .clear_db_ext_scope(tenant_id, db_id, &mut reg);
    }
    self.auto_id.0.invalidate_db(tenant_id.get(), db_id.get());
    let _ = self.sys_id.invalidate_db(tenant_id.get(), db_id.get());
    {
      let mut state = self.db_state.borrow_mut();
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
    let mut state = self.db_state.borrow_mut();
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
