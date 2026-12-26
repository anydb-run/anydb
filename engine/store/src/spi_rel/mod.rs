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

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  DatabaseMeta, RelCatalog, RelErr, RelResult, SchemaFence, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TableId, TenantId};
pub use cap::MAX_LOOKUP_HANDLES;
pub use codec::{decode_spi_row, encode_spi_row};
use ihash::{HashMap, HashMapExt};
pub use key::{
  DecodedKey, decode_kv_key, rel_colocated_domain_range, rel_table_range, try_encode_spi_key_col,
};
pub use txn::{KvRelScan, KvRelTable, KvRelTxn};

#[derive(Clone, Default)]
pub(crate) struct TxnOverlay {
  pub write_map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Shareable catalog metadata cloned copy-on-write across [`KvRelCatalogTemplate`] instances.
#[derive(Clone)]
pub(crate) struct CatalogMeta {
  schema_ver: SchemaVer,
  database_map: HashMap<DatabaseId, DatabaseMeta>,
  org_db_map: HashMap<OrgId, Vec<DatabaseId>>,
  pub(crate) table_map: HashMap<TableId, TableMeta>,
  table_name_map: HashMap<DatabaseId, HashMap<Box<str>, TableId>>,
  db_table_map: HashMap<DatabaseId, Vec<TableId>>,
  pub(crate) static_map: HashMap<TableId, &'static TableSchema>,
}

impl CatalogMeta {
  fn new() -> Self {
    Self {
      schema_ver: SchemaVer::new(1),
      database_map: HashMap::new(),
      org_db_map: HashMap::new(),
      table_map: HashMap::new(),
      table_name_map: HashMap::new(),
      db_table_map: HashMap::new(),
      static_map: HashMap::new(),
    }
  }

  fn with_static_capacity(table_cap: usize) -> Self {
    Self {
      schema_ver: SchemaVer::new(1),
      database_map: HashMap::new(),
      org_db_map: HashMap::new(),
      table_map: HashMap::with_capacity(table_cap),
      table_name_map: HashMap::with_capacity(usize::from(table_cap > 0)),
      db_table_map: HashMap::with_capacity(usize::from(table_cap > 0)),
      static_map: HashMap::with_capacity(table_cap),
    }
  }

  fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self
      .table_map
      .get(&table)
      .cloned()
      .ok_or_else(|| RelErr::NotFound(format!("table {table}").into()))
  }

  fn register_database(&mut self, db: DatabaseMeta) {
    let db_id = db.db_id;
    let org_id = db.org_id;
    if let Some(old) = self.database_map.get(&db_id)
      && old.org_id != org_id
      && let Some(id_li) = self.org_db_map.get_mut(&old.org_id)
    {
      id_li.retain(|id| *id != db_id);
      if id_li.is_empty() {
        self.org_db_map.remove(&old.org_id);
      }
    }
    let id_li = self.org_db_map.entry(org_id).or_default();
    if !id_li.contains(&db_id) {
      id_li.push(db_id);
    }
    self.database_map.insert(db_id, db);
  }

  fn register_table(&mut self, meta: TableMeta) {
    let table_id = meta.table_id;
    let db_id = meta.db_id;
    if let Some(old) = self.table_map.get(&table_id) {
      if (old.db_id != db_id || old.name != meta.name)
        && let Some(by_name) = self.table_name_map.get_mut(&old.db_id)
      {
        by_name.remove(old.name.as_str());
        if by_name.is_empty() {
          self.table_name_map.remove(&old.db_id);
        }
      }
      if old.db_id != db_id
        && let Some(id_li) = self.db_table_map.get_mut(&old.db_id)
      {
        id_li.retain(|id| *id != table_id);
        if id_li.is_empty() {
          self.db_table_map.remove(&old.db_id);
        }
      }
    }
    self
      .table_name_map
      .entry(db_id)
      .or_default()
      .insert(Box::from(meta.name.as_str()), table_id);
    let id_li = self.db_table_map.entry(db_id).or_default();
    if !id_li.contains(&table_id) {
      id_li.push(table_id);
    }
    self.table_map.insert(table_id, meta);
    self.schema_ver = SchemaVer::new(self.schema_ver.get().saturating_add(1));
  }
}

/// Single-threaded catalog and uncommitted index overlay state shared by one engine clone group.
pub(crate) struct CatalogState {
  pub(crate) meta: Rc<CatalogMeta>,
  next_txn_id: u64,
  overlay_map: HashMap<u64, TxnOverlay>,
}

impl CatalogState {
  fn from_meta(meta: Rc<CatalogMeta>) -> Self {
    Self {
      meta,
      next_txn_id: 1,
      overlay_map: HashMap::new(),
    }
  }

  fn new() -> Self {
    Self::from_meta(Rc::new(CatalogMeta::new()))
  }

  pub(crate) fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self.meta.table_meta(table)
  }

  pub(crate) fn alloc_txn_id(&mut self) -> u64 {
    let id = self.next_txn_id;
    self.next_txn_id = self.next_txn_id.wrapping_add(1).max(1);
    id
  }

  pub(crate) fn stage_overlay_put(&mut self, txn_id: u64, key: Vec<u8>, val: Vec<u8>) {
    self
      .overlay_map
      .entry(txn_id)
      .or_default()
      .write_map
      .insert(key, Some(val));
  }

  pub(crate) fn stage_overlay_delete(&mut self, txn_id: u64, key: Vec<u8>) {
    self
      .overlay_map
      .entry(txn_id)
      .or_default()
      .write_map
      .insert(key, None);
  }

  pub(crate) fn drop_overlay(&mut self, txn_id: u64) {
    self.overlay_map.remove(&txn_id);
  }
}

/// Reusable static-table catalog template constructed once per core and
/// instantiated over any [`KvStore`] handle without rebuilding descriptors.
#[derive(Clone)]
pub struct KvRelCatalogTemplate {
  meta: Rc<CatalogMeta>,
}

impl KvRelCatalogTemplate {
  /// Builds a template from pre-compiled `(TableSchema, TableMeta)` static pairs.
  #[must_use]
  pub fn from_static_tables(entries: &[(&'static TableSchema, TableMeta)]) -> Self {
    let mut meta = CatalogMeta::with_static_capacity(entries.len());
    for (schema, table_meta) in entries {
      meta.static_map.insert(schema.table_id, *schema);
      meta.register_table(table_meta.clone());
    }
    Self {
      meta: Rc::new(meta),
    }
  }

  /// Instantiates a fresh [`KvRelEngine`] over `kv` sharing this template's catalog metadata.
  #[must_use]
  pub fn instantiate<S: KvStore + Clone>(&self, kv: S) -> KvRelEngine<S> {
    KvRelEngine {
      kv,
      state: Rc::new(RefCell::new(CatalogState::from_meta(Rc::clone(&self.meta)))),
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

  /// Builds a new engine pre-populated with static `(TableSchema, TableMeta)` pairs.
  pub fn with_static_tables(kv: S, entries: &[(&'static TableSchema, TableMeta)]) -> Self {
    KvRelCatalogTemplate::from_static_tables(entries).instantiate(kv)
  }

  /// Borrows the underlying KV backend.
  #[inline]
  pub fn kv(&self) -> &S {
    &self.kv
  }

  /// Registers or replaces a database descriptor in the engine catalog.
  pub fn register_database(&self, db: DatabaseMeta) {
    let mut state = self.state.borrow_mut();
    Rc::make_mut(&mut state.meta).register_database(db);
  }

  /// Registers or replaces a table descriptor and advances the schema version.
  pub fn register_table(&self, meta: TableMeta) {
    let mut state = self.state.borrow_mut();
    Rc::make_mut(&mut state.meta).register_table(meta);
  }

  /// Registers a compile-time reserved static table schema.
  pub fn register_static_table(&self, schema: &'static TableSchema) {
    let mut state = self.state.borrow_mut();
    Rc::make_mut(&mut state.meta)
      .static_map
      .insert(schema.table_id, schema);
  }

  /// Compiles a [`KvRelTable`] physical key layout handle for `table`.
  pub fn table_handle(&self, table: TableId) -> RelResult<KvRelTable> {
    Ok(KvRelTable::new(self.state.borrow().table_meta(table)?))
  }

  /// Overrides the global catalog schema version.
  pub fn set_schema_ver(&self, ver: SchemaVer) {
    let mut state = self.state.borrow_mut();
    Rc::make_mut(&mut state.meta).schema_ver = ver;
  }

  /// Opens a snapshot-isolated relational transaction pinned to `table`'s schema version.
  pub async fn begin(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema: SchemaId,
    table: TableId,
  ) -> RelResult<KvRelTxn<S>> {
    let (ver, txn_id) = {
      let mut state = self.state.borrow_mut();
      let ver = state
        .meta
        .table_map
        .get(&table)
        .map_or(state.meta.schema_ver, |meta| meta.version);
      let txn_id = state.alloc_txn_id();
      (ver, txn_id)
    };
    let fence = SchemaFence::new(tenant, db, schema, table, ver);
    let kv_txn = self.kv.begin(None).await?;
    Ok(KvRelTxn::new(
      self.kv.clone(),
      Rc::clone(&self.state),
      kv_txn,
      txn_id,
      fence,
    ))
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
    let state = self.state.borrow();
    Ok(
      state
        .meta
        .table_name_map
        .get(&db)
        .and_then(|by_name| by_name.get(name))
        .and_then(|id| state.meta.table_map.get(id))
        .cloned(),
    )
  }

  async fn list_table(&self, db: DatabaseId) -> RelResult<Vec<TableMeta>> {
    let state = self.state.borrow();
    let Some(id_li) = state.meta.db_table_map.get(&db) else {
      return Ok(Vec::new());
    };
    Ok(
      id_li
        .iter()
        .filter_map(|id| state.meta.table_map.get(id).cloned())
        .collect(),
    )
  }

  async fn list_database(&self, org: OrgId) -> RelResult<Vec<DatabaseMeta>> {
    let state = self.state.borrow();
    let Some(id_li) = state.meta.org_db_map.get(&org) else {
      return Ok(Vec::new());
    };
    Ok(
      id_li
        .iter()
        .filter_map(|id| state.meta.database_map.get(id).cloned())
        .collect(),
    )
  }

  fn static_schema(&self, id: TableId) -> Option<&'static TableSchema> {
    self.state.borrow().meta.static_map.get(&id).copied()
  }

  fn schema_ver(&self) -> SchemaVer {
    self.state.borrow().meta.schema_ver
  }
}
