//! Per-core DNS control plane over `rel` static tables.

use std::borrow::Cow;

use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelErr, RelStaticTable, RelTxn, TableMeta, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TableId, TenantId};
use anydb_store::KvRelEngine;

use crate::{
  error::{Error, Result},
  model::{DNS_SCHEMA_LI, DnsAllocRow, DnsAllocRowKey},
};

/// Internal allocator table id.
pub const DNS_ALLOC_TABLE: TableId = sys_table_id::DNS_ALLOC;

const ALLOC_MAX_RETRY: usize = 8;

/// Converts a compile-time static [`TableSchema`] into a [`TableMeta`] descriptor.
#[must_use]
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
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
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

/// Registers DNS static table schemas (`16`, `17`, `248`) and `global_name` (`252`).
pub fn register_dns_schemas<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
  for schema in DNS_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
  engine.register_static_table(&GLOBAL_NAME_SCHEMA);
  engine.register_table(schema_to_table_meta(&GLOBAL_NAME_SCHEMA));
}

/// Per-core authoritative DNS control plane backed by [`KvRelEngine`].
#[derive(Clone)]
pub struct DnsPlane<S: KvStore + Clone> {
  pub(crate) rel: KvRelEngine<S>,
}

impl<S: KvStore + Clone> DnsPlane<S> {
  /// Constructs a DNS control plane over a KV store with all DNS static schemas mounted.
  pub fn new(store: S) -> Result<Self> {
    let rel = KvRelEngine::new(store);
    register_dns_schemas(&rel);
    Ok(Self { rel })
  }

  /// Wraps an existing [`KvRelEngine`] and mounts all DNS static schemas.
  pub fn from_rel(rel: KvRelEngine<S>) -> Self {
    register_dns_schemas(&rel);
    Self { rel }
  }

  /// Borrows the underlying [`KvRelEngine`].
  #[inline]
  #[must_use]
  pub fn rel(&self) -> &KvRelEngine<S> {
    &self.rel
  }

  /// Borrows the underlying KV store.
  #[inline]
  #[must_use]
  pub fn store(&self) -> &S {
    self.rel.kv()
  }

  /// Allocates a monotonic id for one category inside `dns_alloc` (table 248).
  pub async fn alloc_id(&self, category: &str) -> Result<u64> {
    let key = DnsAllocRowKey {
      category: category.to_owned(),
    };
    for attempt in 0..ALLOC_MAX_RETRY {
      let mut txn = self
        .rel
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          DNS_ALLOC_TABLE,
        )
        .await?;
      let next = match DnsAllocRow::get(&txn, &key).await? {
        Some(row) => row.next_id.saturating_add(1),
        None => 1,
      };
      let row = DnsAllocRow {
        category: category.to_owned(),
        next_id: next,
      };
      DnsAllocRow::put(&mut txn, &row).await?;
      match txn.commit().await {
        Ok(_) => return Ok(next),
        Err(RelErr::Kv(err))
          if matches!(*err, anydb_spi_kv::KvErr::Conflict) && attempt + 1 < ALLOC_MAX_RETRY =>
        {
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict)
  }
}
