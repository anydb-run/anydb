//! Mail control plane backed by `anydb_spi_rel` static tables and object storage.

use std::{
  borrow::Cow,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder, RowRange,
  ShardKey, SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, OrgId, RowCodec, RowRef, RowScratch, SchemaId, SchemaVer, TableId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};

use crate::{
  error::{Error, Result},
  model::MAIL_SCHEMA_LI,
  model_infra::{MailAllocRow, MailAllocRowKey},
};

const DEFAULT_DB_ID: DatabaseId = DatabaseId::new(1);
const DEFAULT_SCHEMA_ID: SchemaId = SchemaId::new(1);
const SCAN_BATCH_SIZE: usize = 256;

/// Converts a static [`TableSchema`] into a mutable [`TableMeta`] descriptor.
pub fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DEFAULT_DB_ID,
    schema_id: DEFAULT_SCHEMA_ID,
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Registers all static mail control-plane schemas plus `global_name` (252) on `rel`.
pub fn register_mail_schemas<S: KvStore + Clone>(rel: &KvRelEngine<S>) {
  for schema in MAIL_SCHEMA_LI {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel.register_static_table(&GLOBAL_NAME_SCHEMA);
  rel.register_table(schema_to_table_meta(&GLOBAL_NAME_SCHEMA));
}

/// Per-core mail control plane over a `KvRelEngine` and object store.
pub struct MailPlane<S: KvStore + Clone, O: ObjStore> {
  pub(crate) rel: KvRelEngine<S>,
  pub(crate) obj: O,
}

impl<S: KvStore + Clone, O: ObjStore + Clone> Clone for MailPlane<S, O> {
  fn clone(&self) -> Self {
    Self {
      rel: self.rel.clone(),
      obj: self.obj.clone(),
    }
  }
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Constructs all 15 static mail tables over `store` and `obj`.
  pub fn new(store: S, obj: O) -> Result<Self> {
    let rel = KvRelEngine::new(store);
    register_mail_schemas(&rel);
    Ok(Self { rel, obj })
  }

  /// Wraps an existing `KvRelEngine`, ensuring all mail static schemas are registered.
  pub fn from_rel(rel: KvRelEngine<S>, obj: O) -> Self {
    register_mail_schemas(&rel);
    Self { rel, obj }
  }

  /// Borrows the underlying relational engine.
  #[inline]
  pub fn rel(&self) -> &KvRelEngine<S> {
    &self.rel
  }

  /// Borrows the underlying KV store.
  #[inline]
  pub fn store(&self) -> &S {
    self.rel.kv()
  }

  /// Borrows the underlying object store.
  #[inline]
  pub fn obj(&self) -> &O {
    &self.obj
  }

  pub(crate) async fn begin_for(
    &self,
    tenant_id: TenantId,
    table_id: TableId,
  ) -> Result<KvRelTxn<S>> {
    Ok(
      self
        .rel
        .begin(tenant_id, DEFAULT_DB_ID, DEFAULT_SCHEMA_ID, table_id)
        .await?,
    )
  }

  /// Allocates one monotonic identifier under `category` in `mail_alloc` (249).
  pub async fn alloc_id(&self, category: &str) -> Result<u64> {
    if category.is_empty() {
      return Err(Error::InvalidArgument("empty allocator category"));
    }
    let mut txn = self.begin_for(TenantId::ROOT, MailAllocRow::TABLE).await?;
    let key = MailAllocRowKey {
      category: category.to_owned(),
    };
    let next = match MailAllocRow::get(&txn, &key).await? {
      Some(row) => row.next_id.max(1),
      None => 1,
    };
    let updated = MailAllocRow {
      category: category.to_owned(),
      next_id: next.saturating_add(1),
    };
    MailAllocRow::put(&mut txn, &updated).await?;
    txn.commit().await?;
    Ok(next)
  }

  /// Scans every row of static table `R` inside `shard` on `txn`.
  pub(crate) async fn scan_shard_rows<R: RelStaticTable<Key: Sized>>(
    &self,
    txn: &KvRelTxn<S>,
    shard: &ShardKey,
  ) -> Result<Vec<R>> {
    let mut scan = txn
      .scan(R::TABLE, &RowRange::all_in_shard(shard.clone(), usize::MAX))
      .await?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    let mut scratch = RowScratch::new();
    loop {
      let count = scan.next_batch(&mut batch, SCAN_BATCH_SIZE).await?;
      if count == 0 {
        break;
      }
      for raw in batch.iter() {
        scratch.clear();
        let decoded = SpiRowCodec
          .decode_row(&[], raw.val, &[], &mut scratch)
          .map_err(|_| Error::InvalidRow("rel row decode"))?;
        let mut col_li = Vec::with_capacity(decoded.len());
        let mut datum_li = Vec::with_capacity(decoded.len());
        for (col_id, datum) in decoded.iter() {
          col_li.push(col_id);
          datum_li.push(datum);
        }
        let row_ref = RowRef::new(&col_li, &datum_li);
        out.push(R::decode(&row_ref)?);
      }
    }
    Ok(out)
  }

  pub(crate) fn encode_row_bytes<R: RelRow>(row: &R) -> (Vec<u8>, Vec<u8>)
  where
    R::Key: anydb_spi_rel::RelKey,
  {
    use anydb_spi_rel::RelKey;
    let handle = row.key().to_handle().into_vec();
    let mut val = Vec::new();
    let mut builder = RowBuilder::new(&mut val);
    row.encode(&mut builder);
    (handle, val)
  }
}

/// Returns current UNIX epoch time in milliseconds.
pub fn current_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(duration) => duration
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(duration.subsec_millis())),
    Err(_) => 0,
  }
}
