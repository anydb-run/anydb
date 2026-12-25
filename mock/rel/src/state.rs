//! Shared single-threaded deterministic state backing [`crate::MemRelEngine`].

use std::{
  cell::RefCell,
  collections::BTreeSet,
  rc::{Rc, Weak},
};

use anydb_mock_kv::MemKvTxn;
use anydb_spi_rel::{DatabaseMeta, IdRange, RelErr, RelResult, TableMeta, TableSchema};
use anydb_spi_type::{ColId, DatabaseId, OrgId, SchemaVer, TableId, Tso};
use ihash::{HashMap, HashMapExt, HashSet};

/// Auto-increment range tracker for one `(TableId, ColId)` pair.
pub struct AutoIdSlot {
  pub next: i64,
  pub cap: i64,
}

pub(crate) type KvTxnCell = RefCell<Option<MemKvTxn>>;

/// RAII guard temporarily checking out [`MemKvTxn`] across `.await` without holding a `RefCell`
/// borrow and restoring it on drop or cancellation.
pub(crate) struct ActiveKv<'a> {
  cell: &'a KvTxnCell,
  inner: Option<MemKvTxn>,
}

impl<'a> ActiveKv<'a> {
  pub(crate) fn take(cell: &'a KvTxnCell) -> RelResult<Self> {
    let inner = cell
      .borrow_mut()
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    Ok(Self {
      cell,
      inner: Some(inner),
    })
  }

  pub(crate) fn as_ref(&self) -> RelResult<&MemKvTxn> {
    self
      .inner
      .as_ref()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))
  }
}

impl Drop for ActiveKv<'_> {
  fn drop(&mut self) {
    if let Some(kv) = self.inner.take() {
      *self.cell.borrow_mut() = Some(kv);
    }
  }
}

/// Per-transaction handle and pending shards staged by an active [`crate::MemRelTxn`].
#[derive(Default)]
pub struct TxnOverlay {
  pub kv_txn: Option<Weak<KvTxnCell>>,
  pub shard_set: BTreeSet<(TableId, Vec<u8>)>,
}

/// Per-core `!Send` mutable engine state shared via `Rc<RefCell<RelState>>`.
pub struct RelState {
  pub schema_ver: SchemaVer,
  pub database_map: HashMap<DatabaseId, DatabaseMeta>,
  pub table_map: HashMap<TableId, TableMeta>,
  pub static_map: HashMap<TableId, &'static TableSchema>,
  pub table_shard_map: HashMap<TableId, HashSet<Vec<u8>>>,
  pub autoid_map: HashMap<(TableId, ColId), AutoIdSlot>,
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
      autoid_map: HashMap::new(),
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

  pub fn shard_li_for(&self, table: TableId, ts: Tso) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    if let Some(set) = self.table_shard_map.get(&table) {
      out.extend(set.iter().cloned());
    }
    if let Some(overlay) = self.overlay_map.get(&ts) {
      for (tbl, shard) in &overlay.shard_set {
        if *tbl == table && !out.iter().any(|existing| existing == shard) {
          out.push(shard.clone());
        }
      }
    }
    if out.is_empty() {
      out.push(Vec::new());
    }
    out
  }

  pub fn register_overlay(&mut self, ts: Tso, kv_txn: Weak<KvTxnCell>) {
    self.overlay_map.entry(ts).or_default().kv_txn = Some(kv_txn);
  }

  pub fn overlay_kv_txn(&self, ts: Tso) -> Option<Rc<KvTxnCell>> {
    self
      .overlay_map
      .get(&ts)
      .and_then(|overlay| overlay.kv_txn.as_ref()?.upgrade())
  }

  pub fn stage_overlay_shard(&mut self, ts: Tso, table: TableId, shard: &[u8]) {
    self
      .overlay_map
      .entry(ts)
      .or_default()
      .shard_set
      .insert((table, shard.to_vec()));
  }

  pub fn commit_overlay(&mut self, ts: Tso) {
    if let Some(overlay) = self.overlay_map.remove(&ts) {
      for (table, shard) in overlay.shard_set {
        self.record_shard(table, &shard);
      }
    }
  }

  pub fn drop_overlay(&mut self, ts: Tso) {
    self.overlay_map.remove(&ts);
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

  pub fn check_autoid_budget(
    &mut self,
    table: TableId,
    col: ColId,
    budget: u32,
  ) -> RelResult<IdRange> {
    let slot = self.autoid_map.entry((table, col)).or_insert(AutoIdSlot {
      next: 1,
      cap: i64::MAX,
    });
    let range = IdRange::new(slot.next, budget)?;
    if budget == 0 {
      return Ok(range);
    }
    let max_exclusive = i128::from(slot.cap) + 1;
    if i128::from(range.end()) > max_exclusive {
      return Err(RelErr::AutoIdExhausted);
    }
    slot.next = range.end();
    Ok(range)
  }
}
