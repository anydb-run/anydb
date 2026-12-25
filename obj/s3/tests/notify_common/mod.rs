use std::borrow::Cow;

use anydb_mock_kv::spi::MemKvStore;
use anydb_obj_s3::BucketRegisterCtx;
use anydb_rel_sys::{RESOURCE_SCHEMA, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA};
use anydb_spi_rel::{ColumnMeta, IndexMeta, TableMeta, TableSchema};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;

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

pub fn reg_ctx<'a>(caller: &'a AuthSession, owner: TenantId, now_ms: u64) -> BucketRegisterCtx<'a> {
  BucketRegisterCtx {
    caller,
    owner,
    namespace: "default",
    now_ms,
  }
}

pub fn setup_notify_engine() -> KvRelEngine<MemKvStore> {
  let engine = KvRelEngine::new(MemKvStore::new());
  for schema in [&TENANT_SCHEMA, &RESOURCE_SCHEMA, &TRIGGER_RULE_SCHEMA] {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
  engine
}
