//! Per-core DNS control plane over `rel` static tables.

use anydb_rel_sys::{GLOBAL_NAME_SCHEMA, schema_to_table_meta as rel_schema_to_table_meta};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelErr, RelStaticTable, RelTxn, TableMeta, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TableId, TenantId};
use anydb_store::KvRelEngine;

use crate::{
  error::{Error, Result},
  model::{DNS_SCHEMA_LI, DnsAllocCategory, DnsAllocRow, DnsAllocRowKey},
};

/// Internal allocator table id.
pub const DNS_ALLOC_TABLE: TableId = sys_table_id::DNS_ALLOC;

const ALLOC_MAX_RETRY: usize = 8;

/// Converts a compile-time static [`TableSchema`] into a [`TableMeta`] descriptor.
#[must_use]
pub fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let mut meta = rel_schema_to_table_meta(schema);
  meta.db_id = DatabaseId::new(1);
  meta.schema_id = SchemaId::new(1);
  meta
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
  pub async fn alloc_id(&self, category: DnsAllocCategory) -> Result<u64> {
    let code = category.code();
    let key = DnsAllocRowKey { category: code };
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
        category: code,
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
