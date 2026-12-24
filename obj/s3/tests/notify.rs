use std::borrow::Cow;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_obj_s3::{
  BucketEventReq, BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_DELETE, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_REMOVED_DELETE, ensure_bucket_resource, stage_bucket_event,
};
use anydb_rel_sys::{RESOURCE_SCHEMA, ResourceRow, TRIGGER_RULE_SCHEMA, TriggerRuleRecord};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelStaticTable, RelTxn, TableMeta, TableSchema,
};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, OrgId, PrincipalId, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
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

#[hio::test]
async fn bucket_notification_projects_into_rel_tables_and_stages_events() {
  let engine = KvRelEngine::new(MemKvStore::new());
  for schema in [&RESOURCE_SCHEMA, &TRIGGER_RULE_SCHEMA] {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }

  let session = AuthSession {
    tenant_id: TenantId::ROOT,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let config = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotificationRule {
      id: "r1".to_owned(),
      prefix: "certs/".to_owned(),
      event_li: vec![
        EVENT_OBJECT_CREATED.to_owned(),
        EVENT_OBJECT_REMOVED_DELETE.to_owned(),
      ],
      target_fn_path: "/ops/cert/dispatch".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };

  let mut txn = engine
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      ResourceRow::TABLE,
    )
    .await
    .expect("begin");

  let ctx = BucketRegisterCtx {
    caller: &session,
    owner: TenantId::ROOT,
    namespace: "default",
    now_ms: 10,
  };
  assert!(config.register(&engine, &mut txn, &ctx).await.is_err());

  let bucket_row =
    ensure_bucket_resource(&engine, &mut txn, TenantId::ROOT, "default", "assets", 10)
      .await
      .expect("ensure bucket");
  assert_eq!(bucket_row.name, "assets");
  assert_eq!(bucket_row.engine_id, EngineId::S3.get());

  let ctx20 = BucketRegisterCtx {
    caller: &session,
    owner: TenantId::ROOT,
    namespace: "default",
    now_ms: 20,
  };
  let rule_li = config
    .register(&engine, &mut txn, &ctx20)
    .await
    .expect("register");
  assert_eq!(rule_li.len(), 3);
  txn.commit().await.expect("commit");

  let read_txn = engine
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("read txn");
  let mut loaded = Vec::new();
  for rule in &rule_li {
    let row = TriggerRuleRecord::get(&read_txn, &rule.key())
      .await
      .expect("get rule")
      .expect("rule present");
    loaded.push(row);
  }
  let mut prefixes: Vec<&str> = loaded
    .iter()
    .map(|rule| rule.source_prefix.as_str())
    .collect();
  prefixes.sort_unstable();
  assert_eq!(
    prefixes,
    vec![
      "s3/assets/certs/*#complete_multipart",
      "s3/assets/certs/*#delete",
      "s3/assets/certs/*#put",
    ]
  );
  assert!(
    loaded
      .iter()
      .all(|rule| rule.scope == EventScope::SelfOnly as u8
        && rule.max_depth == 2
        && rule.max_attempts == 3
        && rule.base_backoff_ms == 100)
  );
  let mut invalid_cfg = config.clone();
  invalid_cfg.rule_li[0].max_attempts = 0;
  assert!(invalid_cfg.validate().is_err());
  let masks: u64 = loaded.iter().fold(0, |acc, r| acc | r.event_mask);
  assert_eq!(
    masks,
    EVENT_MASK_PUT | EVENT_MASK_COMPLETE_MULTIPART | EVENT_MASK_DELETE
  );

  let mut emitter = MockEventEmit::new();
  emitter.add_rule(
    TenantId::ROOT,
    EngineId::S3,
    false,
    MockTriggerRule::new(TenantId::ROOT, 2).with_source_prefix("s3/assets/certs/"),
  );
  let mut sink = MockEventTxnSink::new();
  let trigger_ctx = TriggerCtx::new(99);
  let staged = stage_bucket_event(
    &emitter,
    &mut sink,
    BucketEventReq {
      tenant_id: TenantId::ROOT,
      bucket: "assets",
      object_key: "certs/a.pem",
      event_kind: "put",
      payload: b"pem".to_vec(),
      ctx: &trigger_ctx,
      commit_ts: 30,
    },
  )
  .expect("stage");
  assert_eq!(staged, 1);
  assert_eq!(sink.put_li().len(), 1);
}
