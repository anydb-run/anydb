//! Per-core `!Send` `anydb_spi_rel` bridge backed by any `anydb_spi_kv::KvStore`.
//!
//! All colocated table rows and secondary index entries share the leading
//! shard prefix `b's' || u8(shard_len) || shard || u64_be(table_id)` so single
//! shard mutations and index maintenance remain co-located.

mod codec;
mod key;
mod txn;

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{CdcOp, CdcSource, KvStore};
use anydb_spi_rel::{
  CdcBuf, DatabaseMeta, OutboxEntry, RelCatalog, RelCdc, RelErr, RelResult, SchemaFence,
  TableMeta, TableSchema,
};
use anydb_spi_type::{CommitTs, DatabaseId, OrgId, SchemaId, SchemaVer, TableId, TenantId};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

pub use codec::{decode_spi_row, encode_spi_row};
use codec::decode_outbox;
pub use key::encode_spi_key_col;
use key::{DecodedKey, OUTBOX_TAG, decode_kv_key};
pub use txn::{KvRelScan, KvRelTable, KvRelTxn};

/// Single-threaded catalog and sequence state shared by one engine clone group.
pub(crate) struct CatalogState {
  schema_ver: SchemaVer,
  database_map: HashMap<DatabaseId, DatabaseMeta>,
  table_map: HashMap<TableId, TableMeta>,
  static_map: HashMap<TableId, &'static TableSchema>,
  next_outbox_id: u64,
}

impl CatalogState {
  fn new() -> Self {
    Self {
      schema_ver: SchemaVer::new(1),
      database_map: HashMap::new(),
      table_map: HashMap::new(),
      static_map: HashMap::new(),
      next_outbox_id: 1,
    }
  }

  pub(crate) fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self
      .table_map
      .get(&table)
      .cloned()
      .ok_or_else(|| RelErr::NotFound(format!("table {table}").into()))
  }

  pub(crate) fn next_outbox_id(&mut self) -> u64 {
    let id = self.next_outbox_id;
    self.next_outbox_id = self.next_outbox_id.saturating_add(1);
    id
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

impl<S: KvStore + Clone + CdcSource> RelCdc for KvRelEngine<S> {
  async fn poll_into(&self, after: CommitTs, limit: usize, out: &mut CdcBuf) -> RelResult<usize> {
    out.clear();
    if limit == 0 {
      return Ok(0);
    }
    let event_li = self.kv.poll_cdc(after.get(), usize::MAX, None).await?;
    let mut written = 0usize;
    let mut max_ts = after;
    for ev in event_li {
      if written >= limit {
        break;
      }
      let ev_ts = CommitTs::new(ev.commit_ts);
      match decode_kv_key(&ev.key) {
        Some(DecodedKey::Row {
          table,
          shard,
          handle,
        }) => {
          match (ev.op, ev.val) {
            (CdcOp::Put, Some(val)) => out.push_row_put(table, shard, handle, &val)?,
            (CdcOp::Delete, _) | (CdcOp::Put, None) => out.push_row_delete(table, shard, handle)?,
          }
          written += 1;
          if ev_ts > max_ts {
            max_ts = ev_ts;
          }
        }
        Some(DecodedKey::Index {
          table,
          index,
          key,
          handle,
        }) => {
          match (ev.op, ev.val) {
            (CdcOp::Put, Some(val)) => {
              let effective_handle = if handle.is_empty() {
                val.as_slice()
              } else {
                handle
              };
              out.push_index_put(table, index, key, effective_handle, &val)?;
            }
            (CdcOp::Delete, _) | (CdcOp::Put, None) => {
              out.push_index_delete(table, index, key, handle)?;
            }
          }
          written += 1;
          if ev_ts > max_ts {
            max_ts = ev_ts;
          }
        }
        Some(DecodedKey::Outbox { .. }) | None => {}
      }
    }
    out.set_commit_ts(max_ts);
    Ok(written)
  }

  async fn poll_outbox(&self, now_ms: u64, limit: usize) -> RelResult<Vec<OutboxEntry>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let event_li = self.kv.poll_cdc(HlcTs::new(0, 0), usize::MAX, None).await?;
    let mut out = Vec::new();
    for ev in event_li {
      if ev.op != CdcOp::Put || ev.key.first() != Some(&OUTBOX_TAG) {
        continue;
      }
      if let Some(DecodedKey::Outbox { id }) = decode_kv_key(&ev.key)
        && let Some(val) = ev.val
        && let Some(item) = decode_outbox(&val)
        && item.deliver_after_ms <= now_ms
      {
        out.push(OutboxEntry {
          id,
          commit_ts: CommitTs::new(ev.commit_ts),
          item,
        });
        if out.len() >= limit {
          break;
        }
      }
    }
    Ok(out)
  }
}
