//! Shared single-threaded deterministic state backing [`crate::MemRelEngine`].

use anydb_spi_rel::{
  DdlJobSpec, DdlJobState, DdlProgress, Handle, RelErr, RelResult, SchemaFence, SchemaState,
  TableMeta, TableSchema, DatabaseMeta,
};
use anydb_spi_type::{ColId, DatabaseId, JobId, OrgId, SchemaId, SchemaVer, TableId, TenantId, Tso};
use ihash::{HashMap, HashMapExt, HashSet};

/// One in-flight online DDL job managed by [`RelState`].
pub struct DdlJobRecord {
  pub job_id: JobId,
  pub spec: DdlJobSpec,
  pub state: DdlJobState,
  pub schema_state: SchemaState,
  pub processed_row: u64,
  pub fence: SchemaFence,
}

/// Auto-increment range tracker for one `(TableId, ColId)` pair.
pub struct AutoIdSlot {
  pub next: i64,
  pub cap: i64,
}

/// Uncommitted KV overlay staged by one active [`crate::MemRelTxn`].
#[derive(Default)]
pub struct TxnOverlay {
  pub write_map: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Per-core `!Send` mutable engine state shared via `Rc<RefCell<RelState>>`.
pub struct RelState {
  pub schema_ver: SchemaVer,
  pub database_map: HashMap<DatabaseId, DatabaseMeta>,
  pub table_map: HashMap<TableId, TableMeta>,
  pub static_map: HashMap<TableId, &'static TableSchema>,
  pub table_shard_map: HashMap<TableId, HashSet<Vec<u8>>>,
  pub ddl_job_map: HashMap<JobId, DdlJobRecord>,
  pub next_job_id: u64,
  pub next_outbox_id: u64,
  pub autoid_map: HashMap<(TableId, ColId), AutoIdSlot>,
  pub in_flight_fence_li: Vec<SchemaFence>,
  pub fail_fence: bool,
  pub overlay_map: HashMap<Tso, TxnOverlay>,
}

impl RelState {
  pub fn new() -> Self {
    Self {
      schema_ver: SchemaVer::new(1),
      database_map: HashMap::new(),
      table_map: HashMap::new(),
      static_map: HashMap::new(),
      table_shard_map: HashMap::new(),
      ddl_job_map: HashMap::new(),
      next_job_id: 1,
      next_outbox_id: 1,
      autoid_map: HashMap::new(),
      in_flight_fence_li: Vec::new(),
      fail_fence: false,
      overlay_map: HashMap::new(),
    }
  }

  pub fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self
      .table_map
      .get(&table)
      .cloned()
      .ok_or_else(|| RelErr::NotFound(format!("table {table}").into()))
  }

  pub fn record_shard(&mut self, table: TableId, shard: &[u8]) {
    let set = self.table_shard_map.entry(table).or_default();
    if !set.contains(shard) {
      set.insert(shard.to_vec());
    }
  }

  pub fn shard_li_for(&self, table: TableId) -> Vec<Vec<u8>> {
    match self.table_shard_map.get(&table) {
      Some(set) if !set.is_empty() => set.iter().cloned().collect(),
      _ => vec![Vec::new()],
    }
  }

  pub fn next_outbox_id(&mut self) -> u64 {
    let id = self.next_outbox_id;
    self.next_outbox_id = self.next_outbox_id.saturating_add(1);
    id
  }

  pub fn stage_overlay_put(&mut self, ts: Tso, key: Vec<u8>, val: Vec<u8>) {
    self
      .overlay_map
      .entry(ts)
      .or_default()
      .write_map
      .insert(key, Some(val));
  }

  pub fn stage_overlay_delete(&mut self, ts: Tso, key: Vec<u8>) {
    self
      .overlay_map
      .entry(ts)
      .or_default()
      .write_map
      .insert(key, None);
  }

  pub fn drop_overlay(&mut self, ts: Tso) {
    self.overlay_map.remove(&ts);
  }

  pub fn check_fence(&self, fence: SchemaFence) -> RelResult<()> {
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

  pub fn apply_ddl_state(&mut self, table: TableId, spec: &DdlJobSpec, next: SchemaState) {
    let Some(meta) = self.table_map.get_mut(&table) else {
      return;
    };
    if let Some(idx_spec) = &spec.index {
      let idx_state = match next {
        SchemaState::Absent => anydb_spi_rel::IndexState::Absent,
        SchemaState::DeleteOnly => anydb_spi_rel::IndexState::DeleteOnly,
        SchemaState::WriteOnly => anydb_spi_rel::IndexState::WriteOnly,
        SchemaState::WriteReorg => anydb_spi_rel::IndexState::WriteReorg,
        SchemaState::Public => anydb_spi_rel::IndexState::Public,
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

  pub fn alloc_job_id(&mut self, preferred: Option<JobId>) -> RelResult<JobId> {
    if let Some(id) = preferred {
      return Ok(id);
    }
    let raw = self.next_job_id;
    self.next_job_id = self.next_job_id.saturating_add(1);
    JobId::new(raw).ok_or_else(|| RelErr::Internal("zero job id overflow".into()))
  }

  pub fn job_progress(rec: &DdlJobRecord) -> DdlProgress {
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

  pub fn default_fence(&self, table: TableId) -> SchemaFence {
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

  pub fn db_li_for_org(&self, org: OrgId) -> Vec<DatabaseMeta> {
    self
      .database_map
      .values()
      .filter(|db| db.org_id == org)
      .cloned()
      .collect()
  }

  pub fn table_li_for_db(&self, db: DatabaseId) -> Vec<TableMeta> {
    self
      .table_map
      .values()
      .filter(|meta| meta.db_id == db)
      .cloned()
      .collect()
  }

  pub fn lookup_table(&self, db: DatabaseId, name: &str) -> Option<TableMeta> {
    self
      .table_map
      .values()
      .find(|meta| meta.db_id == db && meta.name == name)
      .cloned()
  }

  pub fn check_autoid_budget(&mut self, table: TableId, col: ColId, budget: u32) -> RelResult<(i64, i64)> {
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

  pub fn extract_handle_bytes(handle: &Handle) -> &[u8] {
    handle.as_slice()
  }
}
