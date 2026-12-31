use anydb_mock_kv::spi::MemKvStore;
use anydb_obj_s3::BucketRegisterCtx;
use anydb_spi_rel::{RESOURCE_SCHEMA, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_store::KvRelEngine;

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
    engine.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
  engine
}
