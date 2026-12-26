//! Deterministic in-memory `!Send` test double implementing `anydb_spi_rel`.
//!
//! Backed directly by [`MemKvStore`] so snapshots, conflict checks, rollbacks,
//! and CDC streams share one atomic MVCC store.

#![forbid(unsafe_code)]

mod cap;
mod codec;
pub mod conformance;
mod key;
mod state;
mod txn;

use std::{cell::RefCell, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  DatabaseMeta, RelCatalog, RelErr, RelResult, SchemaFence, TableMeta, TableSchema,
};
use anydb_spi_type::{ColId, DatabaseId, OrgId, SchemaId, SchemaVer, TableId, TenantId};
pub use codec::{decode_row, encode_row, try_encode_key_col};
pub use key::shard_prefix_of;
use state::{AutoIdSlot, RelState};
pub use txn::{MemRelScan, MemRelTable, MemRelTxn};

/// Deterministic single-threaded relational engine double backed by [`MemKvStore`].
#[derive(Clone)]
pub struct MemRelEngine {
  kv: MemKvStore,
  state: Rc<RefCell<RelState>>,
}

impl Default for MemRelEngine {
  fn default() -> Self {
    Self::new()
  }
}

impl MemRelEngine {
  /// Constructs a new engine backed by a fresh [`MemKvStore`].
  pub fn new() -> Self {
    Self::with_kv(MemKvStore::new())
  }

  /// Constructs a new engine sharing an existing [`MemKvStore`].
  pub fn with_kv(kv: MemKvStore) -> Self {
    Self {
      kv,
      state: Rc::new(RefCell::new(RelState::new())),
    }
  }

  /// Borrows the underlying [`MemKvStore`].
  #[inline]
  pub fn kv(&self) -> &MemKvStore {
    &self.kv
  }

  /// Registers a database descriptor in the mock catalog.
  pub fn register_database(&self, db: DatabaseMeta) {
    self.state.borrow_mut().database_map.insert(db.db_id, db);
  }

  /// Registers or replaces a table descriptor in the mock catalog.
  pub fn register_table(&self, meta: TableMeta) {
    let mut state = self.state.borrow_mut();
    state.table_map.insert(meta.table_id, meta);
    state.schema_ver = SchemaVer::new(state.schema_ver.get().saturating_add(1));
  }

  /// Registers a compile-time static table descriptor.
  pub fn register_static_table(&self, schema: &'static TableSchema) {
    self
      .state
      .borrow_mut()
      .static_map
      .insert(schema.table_id, schema);
  }

  /// Builds a [`MemRelTable`] key layout handle for `table`.
  pub fn table_handle(&self, table: TableId) -> RelResult<MemRelTable> {
    Ok(MemRelTable::new(self.state.borrow().table_meta(table)?))
  }

  /// Overrides the global catalog schema version.
  pub fn set_schema_ver(&self, ver: SchemaVer) {
    self.state.borrow_mut().schema_ver = ver;
  }

  /// Configures the inclusive upper cap of an auto-increment slot for exhaustion testing.
  pub fn set_autoid_cap(&self, table: TableId, col: ColId, next: i64, cap: i64) {
    self
      .state
      .borrow_mut()
      .autoid_map
      .insert((table, col), AutoIdSlot { next, cap });
  }

  /// Opens a new snapshot-isolated transaction pinned to the current fence of `table`.
  pub async fn begin(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema: SchemaId,
    table: TableId,
  ) -> RelResult<MemRelTxn> {
    let ver = {
      let state = self.state.borrow();
      state
        .table_map
        .get(&table)
        .map_or(state.schema_ver, |m| m.version)
    };
    let fence = SchemaFence::new(tenant, db, schema, table, ver);
    let kv_txn = self.kv.begin(None).await?;
    Ok(MemRelTxn::new(
      self.kv.clone(),
      Rc::clone(&self.state),
      kv_txn,
      fence,
    ))
  }
}

impl RelCatalog for MemRelEngine {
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
    Ok(self.state.borrow().lookup_table(db, name))
  }

  async fn list_table(&self, db: DatabaseId) -> RelResult<Vec<TableMeta>> {
    Ok(self.state.borrow().table_li_for_db(db))
  }

  async fn list_database(&self, org: OrgId) -> RelResult<Vec<DatabaseMeta>> {
    Ok(self.state.borrow().db_li_for_org(org))
  }

  fn static_schema(&self, id: TableId) -> Option<&'static TableSchema> {
    self.state.borrow().static_map.get(&id).copied()
  }

  fn schema_ver(&self) -> SchemaVer {
    self.state.borrow().schema_ver
  }
}
