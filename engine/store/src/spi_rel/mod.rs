//! Per-core `!Send` `anydb_spi_rel` bridge backed by any `anydb_spi_kv::KvStore`.
//!
//! All colocated table rows and secondary index entries share the leading
//! shard prefix `b's' || u8(shard_len) || shard || u64_be(table_id)` so single
//! shard mutations and index maintenance remain co-located.

mod cap;
mod cdc;
mod codec;
mod key;
mod txn;

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  DatabaseMeta, DdlJobSpec, DdlJobState, DdlProgress, IndexState, RelCatalog, RelErr, RelResult,
  SchemaFence, SchemaState, TableMeta, TableSchema,
};
use anydb_spi_type::{ColId, DatabaseId, JobId, OrgId, SchemaId, SchemaVer, TableId, TenantId, Tso};
use ihash::{HashMap, HashMapExt, HashSet};

pub use codec::{decode_spi_row, encode_spi_row};
pub use key::encode_spi_key_col;
pub use txn::{KvRelScan, KvRelTable, KvRelTxn};

pub(crate) struct DdlJobRecord {
  pub job_id: JobId,
  pub spec: DdlJobSpec,
  pub state: DdlJobState,
  pub schema_state: SchemaState,
  pub processed_row: u64,
  pub fence: SchemaFence,
}

pub(crate) struct AutoIdSlot {
  pub next: i64,
  pub cap: i64,
}

#[derive(Default)]
pub(crate) struct TxnOverlay {
  pub write_map: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Single-threaded catalog and sequence state shared by one engine clone group.
pub(crate) struct CatalogState {
  schema_ver: SchemaVer,
  database_map: HashMap<DatabaseId, DatabaseMeta>,
  table_map: HashMap<TableId, TableMeta>,
  static_map: HashMap<TableId, &'static TableSchema>,
  table_shard_map: HashMap<TableId, HashSet<Vec<u8>>>,
  ddl_job_map: HashMap<JobId, DdlJobRecord>,
  next_job_id: u64,
  autoid_map: HashMap<(TableId, ColId), AutoIdSlot>,
  in_flight_fence_li: Vec<SchemaFence>,
  fail_fence: bool,
  overlay_map: HashMap<Tso, TxnOverlay>,
}

impl CatalogState {
  fn new() -> Self {
    Self {
      schema_ver: SchemaVer::new(1),
      database_map: HashMap::new(),
      table_map: HashMap::new(),
      static_map: HashMap::new(),
      table_shard_map: HashMap::new(),
      ddl_job_map: HashMap::new(),
      next_job_id: 1,
      autoid_map: HashMap::new(),
      in_flight_fence_li: Vec::new(),
      fail_fence: false,
      overlay_map: HashMap::new(),
    }
  }

  pub(crate) fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self
      .table_map
      .get(&table)
      .cloned()
      .ok_or_else(|| RelErr::NotFound(format!("table {table}").into()))
  }

  pub(crate) fn record_shard(&mut self, table: TableId, shard: &[u8]) {
    let set = self.table_shard_map.entry(table).or_default();
    if !set.contains(shard) {
      set.insert(shard.to_vec());
    }
  }

  pub(crate) fn shard_li_for(&self, table: TableId) -> Vec<Vec<u8>> {
    match self.table_shard_map.get(&table) {
      Some(set) if !set.is_empty() => set.iter().cloned().collect(),
      _ => vec![Vec::new()],
    }
  }

  pub(crate) fn stage_overlay_put(&mut self, ts: Tso, key: Vec<u8>, val: Vec<u8>) {
    self
      .overlay_map
      .entry(ts)
      .or_default()
      .write_map
      .insert(key, Some(val));
  }

  pub(crate) fn stage_overlay_delete(&mut self, ts: Tso, key: Vec<u8>) {
    self
      .overlay_map
      .entry(ts)
      .or_default()
      .write_map
      .insert(key, None);
  }

  pub(crate) fn drop_overlay(&mut self, ts: Tso) {
    self.overlay_map.remove(&ts);
  }

  pub(crate) fn check_autoid_budget(
    &mut self,
    table: TableId,
    col: ColId,
    budget: u32,
  ) -> RelResult<(i64, i64)> {
    let slot = self.autoid_map.entry((table, col)).or_insert(AutoIdSlot {
      next: 1,
      cap: i64::MAX,
    });
    if budget == 0 {
      return Ok((slot.next, slot.next));
    }
    let start = slot.next;
    let end_wide = i128::from(start) + i128::from(budget);
    let max_exclusive = i128::from(slot.cap) + 1;
    if end_wide > max_exclusive || end_wide > i128::from(i64::MAX) {
      return Err(RelErr::AutoIdExhausted);
    }
    let end = end_wide as i64;
    slot.next = end;
    Ok((start, end))
  }

  pub(crate) fn check_fence(&self, fence: SchemaFence) -> RelResult<()> {
    if self.fail_fence {
      return Err(RelErr::SchemaFence("injected fence failure".into()));
    }
    if let Some(meta) = self.table_map.get(&fence.table)
      && fence.ver < meta.version
    {
      return Err(RelErr::SchemaFence(
        format!(
          "table {} fence {} lags behind {}",
          fence.table, fence.ver, meta.version
        )
        .into(),
      ));
    }
    if self
      .in_flight_fence_li
      .iter()
      .any(|active| active.table == fence.table && active.ver < fence.ver)
    {
      return Err(RelErr::SchemaFence(
        format!(
          "table {} still has active transaction below fence {}",
          fence.table, fence.ver
        )
        .into(),
      ));
    }
    Ok(())
  }

  pub(crate) fn apply_ddl_state(&mut self, table: TableId, spec: &DdlJobSpec, next: SchemaState) {
    let Some(meta) = self.table_map.get_mut(&table) else {
      return;
    };
    if let Some(idx_spec) = &spec.index {
      let idx_state = match next {
        SchemaState::Absent => IndexState::Absent,
        SchemaState::DeleteOnly => IndexState::DeleteOnly,
        SchemaState::WriteOnly => IndexState::WriteOnly,
        SchemaState::WriteReorg => IndexState::WriteReorg,
        SchemaState::Public => IndexState::Public,
      };
      if let Some(existing) = meta
        .index_li
        .iter_mut()
        .find(|idx| idx.index_id == idx_spec.index_id)
      {
        existing.state = idx_state;
      } else {
        let mut added = idx_spec.clone();
        added.state = idx_state;
        meta.index_li.push(added);
      }
    }
    if let Some(col_spec) = &spec.column {
      if let Some(existing) = meta
        .column_li
        .iter_mut()
        .find(|col| col.col_id == col_spec.col_id)
      {
        existing.state = next;
      } else {
        let mut added = col_spec.clone();
        added.state = next;
        meta.column_li.push(added);
      }
    }
    meta.version = SchemaVer::new(meta.version.get().saturating_add(1));
    self.schema_ver = SchemaVer::new(self.schema_ver.get().saturating_add(1));
  }

  pub(crate) fn alloc_job_id(&mut self, preferred: Option<JobId>) -> RelResult<JobId> {
    if let Some(id) = preferred {
      return Ok(id);
    }
    let raw = self.next_job_id;
    self.next_job_id = self.next_job_id.saturating_add(1);
    JobId::new(raw).ok_or_else(|| RelErr::Internal("zero job id overflow".into()))
  }

  pub(crate) fn job_progress(rec: &DdlJobRecord) -> DdlProgress {
    DdlProgress {
      job_id: rec.job_id,
      state: rec.state,
      schema_state: rec.schema_state,
      processed_row: rec.processed_row,
      total_row: rec.spec.total_row,
      fence: rec.fence,
      done: rec.state == DdlJobState::Done,
    }
  }

  pub(crate) fn default_fence(&self, table: TableId) -> SchemaFence {
    if let Some(meta) = self.table_map.get(&table) {
      SchemaFence::new(
        TenantId::ROOT,
        meta.db_id,
        meta.schema_id,
        meta.table_id,
        meta.version,
      )
    } else {
      SchemaFence::new(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        table,
        self.schema_ver,
      )
    }
  }
}

/// Per-core `!Send` relational engine implementing `anydb_spi_rel` over `KvStore`.
#[derive(Clone)]
pub struct KvRelEngine<S> {
  kv: S,
  state: Rc<RefCell<CatalogState>>,
}

impl<S: KvStore + Clone> KvRelEngine<S> {
  /// Builds a new engine layered over `kv`.
  pub fn new(kv: S) -> Self {
    Self {
      kv,
      state: Rc::new(RefCell::new(CatalogState::new())),
    }
  }

  /// Borrows the underlying KV backend.
  #[inline]
  pub fn kv(&self) -> &S {
    &self.kv
  }

  /// Registers or replaces a database descriptor in the engine catalog.
  pub fn register_database(&self, db: DatabaseMeta) {
    self.state.borrow_mut().database_map.insert(db.db_id, db);
  }

  /// Registers or replaces a table descriptor and advances the schema version.
  pub fn register_table(&self, meta: TableMeta) {
    let mut state = self.state.borrow_mut();
    state.table_map.insert(meta.table_id, meta);
    state.schema_ver = SchemaVer::new(state.schema_ver.get().saturating_add(1));
  }

  /// Registers a compile-time reserved static table schema.
  pub fn register_static_table(&self, schema: &'static TableSchema) {
    self
      .state
      .borrow_mut()
      .static_map
      .insert(schema.table_id, schema);
  }

  /// Compiles a [`KvRelTable`] physical key layout handle for `table`.
  pub fn table_handle(&self, table: TableId) -> RelResult<KvRelTable> {
    Ok(KvRelTable::new(self.state.borrow().table_meta(table)?))
  }

  /// Overrides the global catalog schema version.
  pub fn set_schema_ver(&self, ver: SchemaVer) {
    self.state.borrow_mut().schema_ver = ver;
  }

  /// Fault injection knob forcing `await_fence` and DDL `Public` promotion to fail.
  pub fn set_fail_fence(&self, fail: bool) {
    self.state.borrow_mut().fail_fence = fail;
  }

  /// Registers an active transaction fence for deterministic stale-fence testing.
  pub fn add_in_flight_fence(&self, fence: SchemaFence) {
    self.state.borrow_mut().in_flight_fence_li.push(fence);
  }

  /// Removes a previously registered in-flight transaction fence.
  pub fn release_in_flight_fence(&self, fence: SchemaFence) {
    self
      .state
      .borrow_mut()
      .in_flight_fence_li
      .retain(|item| *item != fence);
  }

  /// Configures the inclusive upper cap of an auto-increment slot for exhaustion testing.
  pub fn set_autoid_cap(&self, table: TableId, col: ColId, next: i64, cap: i64) {
    self
      .state
      .borrow_mut()
      .autoid_map
      .insert((table, col), AutoIdSlot { next, cap });
  }

  /// Opens a snapshot-isolated relational transaction pinned to `table`'s schema version.
  pub async fn begin(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema: SchemaId,
    table: TableId,
  ) -> RelResult<KvRelTxn<S>> {
    let ver = {
      let state = self.state.borrow();
      state
        .table_map
        .get(&table)
        .map(|meta| meta.version)
        .unwrap_or(state.schema_ver)
    };
    let fence = SchemaFence::new(tenant, db, schema, table, ver);
    let kv_txn = self.kv.begin(None).await?;
    Ok(KvRelTxn::new(Rc::clone(&self.state), kv_txn, fence))
  }
}

impl<S: KvStore + Clone> RelCatalog for KvRelEngine<S> {
  async fn table_meta(&self, db: DatabaseId, id: TableId) -> RelResult<TableMeta> {
    let meta = self.state.borrow().table_meta(id)?;
    if meta.db_id != db {
      return Err(RelErr::NotFound(format!("table {id} in db {db}").into()));
    }
    Ok(meta)
  }

  async fn lookup(
    &self,
    db: DatabaseId,
    _schema: &str,
    name: &str,
  ) -> RelResult<Option<TableMeta>> {
    Ok(
      self
        .state
        .borrow()
        .table_map
        .values()
        .find(|meta| meta.db_id == db && meta.name == name)
        .cloned(),
    )
  }

  async fn list_table(&self, db: DatabaseId) -> RelResult<Vec<TableMeta>> {
    Ok(
      self
        .state
        .borrow()
        .table_map
        .values()
        .filter(|meta| meta.db_id == db)
        .cloned()
        .collect(),
    )
  }

  async fn list_database(&self, org: OrgId) -> RelResult<Vec<DatabaseMeta>> {
    Ok(
      self
        .state
        .borrow()
        .database_map
        .values()
        .filter(|db| db.org_id == org)
        .cloned()
        .collect(),
    )
  }

  fn static_schema(&self, id: TableId) -> Option<&'static TableSchema> {
    self.state.borrow().static_map.get(&id).copied()
  }

  fn schema_ver(&self) -> SchemaVer {
    self.state.borrow().schema_ver
  }
}
