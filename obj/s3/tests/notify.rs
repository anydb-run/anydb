use std::borrow::Cow;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_obj_s3::{
  BucketEventReq, BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_DELETE, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED_DELETE, Error, ensure_bucket_resource,
  stage_bucket_event,
};
use anydb_rel_sys::{
  RESOURCE_SCHEMA, ResourceRow, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA, TenantRow, TenantRowKey,
  TriggerRuleRecord,
};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  TableMeta, TableSchema, decode_static_row_with,
};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, OrgId, PrincipalId, RowScratch, SchemaId, SchemaVer, TenantId,
};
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
  for schema in [&TENANT_SCHEMA, &RESOURCE_SCHEMA, &TRIGGER_RULE_SCHEMA] {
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

  TenantRow::put(
    &mut txn,
    &TenantRow {
      tenant_id: TenantId::ROOT.get(),
      parent_id: TenantId::ROOT.get(),
      name: "root".to_owned(),
      engine_mask: EngineMask::ALL.raw(),
      epoch: 1,
      created_ms: 10,
      updated_ms: 10,
      ..TenantRow::default()
    },
  )
  .await
  .expect("seed root tenant");

  let ctx = reg_ctx(&session, TenantId::ROOT, 10);
  assert_eq!(
    config.register(&engine, &mut txn, &ctx).await.unwrap_err(),
    Error::NotFound
  );

  let bucket_row =
    ensure_bucket_resource(&engine, &mut txn, TenantId::ROOT, "default", "assets", 10)
      .await
      .expect("ensure bucket");
  assert_eq!(bucket_row.name, "assets");
  assert_eq!(bucket_row.engine_id, EngineId::S3.get());

  let ctx20 = reg_ctx(&session, TenantId::ROOT, 20);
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
        && rule.target_path == "ops/cert/dispatch"
        && rule.max_depth == 2
        && rule.max_attempts == 3
        && rule.base_backoff_ms == 100)
  );
  let tenant_row = TenantRow::get(
    &read_txn,
    &TenantRowKey {
      tenant_id: TenantId::ROOT.get(),
    },
  )
  .await
  .expect("get tenant")
  .expect("tenant present");
  let s3_mask = EngineMask::one(EngineId::S3).expect("s3 mask").raw();
  assert_ne!(tenant_row.has_local_rule_mask & s3_mask, 0);
  assert_eq!(tenant_row.epoch, 2);
  assert_eq!(tenant_row.updated_ms, 20);
  let mut invalid_cfg = config.clone();
  invalid_cfg.rule_li[0].max_attempts = 0;
  assert_eq!(
    invalid_cfg.validate().unwrap_err(),
    Error::InvalidArg("max_attempts must be >= 1")
  );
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
    MockTriggerRule::new(TenantId::ROOT, 2).with_source_prefix("s3/assets/certs/*#put"),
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
  assert_eq!(
    emitter.envelope_li()[0].source_path,
    "s3/assets/certs/a.pem"
  );
  assert_eq!(emitter.envelope_li()[0].event_kind, "put");

  // Non-matching prefix or event kind produces zero staged events.
  let mismatched_kind = stage_bucket_event(
    &emitter,
    &mut sink,
    BucketEventReq {
      tenant_id: TenantId::ROOT,
      bucket: "assets",
      object_key: "certs/a.pem",
      event_kind: "delete",
      payload: b"pem".to_vec(),
      ctx: &trigger_ctx,
      commit_ts: 31,
    },
  )
  .expect("mismatched kind");
  assert_eq!(mismatched_kind, 0);
  let mismatched_prefix = stage_bucket_event(
    &emitter,
    &mut sink,
    BucketEventReq {
      tenant_id: TenantId::ROOT,
      bucket: "assets",
      object_key: "other/a.pem",
      event_kind: "put",
      payload: b"pem".to_vec(),
      ctx: &trigger_ctx,
      commit_ts: 32,
    },
  )
  .expect("mismatched prefix");
  assert_eq!(mismatched_prefix, 0);

  // Exact-path pattern matches only when `source_path` omits the `#{kind}` suffix.
  let mut exact_emitter = MockEventEmit::new();
  exact_emitter.add_rule(
    TenantId::ROOT,
    EngineId::S3,
    false,
    MockTriggerRule::new(TenantId::ROOT, 2).with_source_prefix("s3/assets/certs/exact.pem#put"),
  );
  let mut exact_sink = MockEventTxnSink::new();
  assert_eq!(
    stage_bucket_event(
      &exact_emitter,
      &mut exact_sink,
      BucketEventReq {
        tenant_id: TenantId::ROOT,
        bucket: "assets",
        object_key: "/certs/exact.pem",
        event_kind: "put",
        payload: b"exact".to_vec(),
        ctx: &trigger_ctx,
        commit_ts: 33,
      },
    )
    .expect("exact match"),
    1
  );
  assert_eq!(
    exact_emitter.envelope_li()[0].source_path,
    "s3/assets/certs/exact.pem"
  );
  assert_eq!(
    stage_bucket_event(
      &exact_emitter,
      &mut exact_sink,
      BucketEventReq {
        tenant_id: TenantId::ROOT,
        bucket: "assets",
        object_key: "certs/exact.pem",
        event_kind: "delete",
        payload: b"exact".to_vec(),
        ctx: &trigger_ctx,
        commit_ts: 34,
      },
    )
    .expect("exact wrong kind"),
    0
  );

  // `has_rules == false` short-circuits immediately and returns 0.
  let empty_emitter = MockEventEmit::new();
  let mut empty_sink = MockEventTxnSink::new();
  assert_eq!(
    stage_bucket_event(
      &empty_emitter,
      &mut empty_sink,
      BucketEventReq {
        tenant_id: TenantId::ROOT,
        bucket: "assets",
        object_key: "certs/a.pem",
        event_kind: "put",
        payload: b"pem".to_vec(),
        ctx: &trigger_ctx,
        commit_ts: 35,
      },
    )
    .expect("no rules"),
    0
  );
  assert!(empty_sink.put_li().is_empty());

  // Boundary checks: caller != owner rejected, missing bucket rejected, empty rule_li on empty bucket keeps epoch unchanged.
  let mut boundary_txn = engine
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      ResourceRow::TABLE,
    )
    .await
    .expect("boundary txn");
  let wrong_caller = AuthSession {
    tenant_id: TenantId::new(99).expect("t99"),
    ..session.clone()
  };
  assert!(matches!(
    config
      .register(
        &engine,
        &mut boundary_txn,
        &reg_ctx(&wrong_caller, TenantId::ROOT, 40)
      )
      .await,
    Err(Error::Notify(_))
  ));
  let missing_bucket_cfg = BucketNotificationConfig {
    bucket: "no-such-bucket".to_owned(),
    rule_li: config.rule_li.clone(),
  };
  assert!(matches!(
    missing_bucket_cfg
      .register(&engine, &mut boundary_txn, &ctx20)
      .await,
    Err(Error::NotFound)
  ));
  ensure_bucket_resource(
    &engine,
    &mut boundary_txn,
    TenantId::ROOT,
    "default",
    "empty-bkt",
    41,
  )
  .await
  .expect("ensure empty bucket");
  let empty_rules_cfg = BucketNotificationConfig {
    bucket: "empty-bkt".to_owned(),
    rule_li: Vec::new(),
  };
  let empty_res = empty_rules_cfg
    .register(&engine, &mut boundary_txn, &ctx20)
    .await
    .expect("empty rule_li on ruleless bucket allowed");
  assert!(empty_res.is_empty());
  let tenant_after = TenantRow::get(
    &boundary_txn,
    &TenantRowKey {
      tenant_id: TenantId::ROOT.get(),
    },
  )
  .await
  .unwrap()
  .unwrap();
  assert_eq!(tenant_after.epoch, 2);
  let _ = boundary_txn.rollback().await;
}

async fn collect_tenant_rules<T: RelTxn>(txn: &T, tenant_id: TenantId) -> Vec<TriggerRuleRecord> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let range = RowRange::all_in_shard(shard, 1024);
  let mut scan = txn
    .scan(TriggerRuleRecord::TABLE, &range)
    .await
    .expect("scan");
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, 1024).await.expect("next") > 0 {
    for raw in batch.iter() {
      let row: TriggerRuleRecord = decode_static_row_with(raw.val, &mut scratch).expect("decode");
      out.push(row);
    }
  }
  out
}

fn reg_ctx<'a>(caller: &'a AuthSession, owner: TenantId, now_ms: u64) -> BucketRegisterCtx<'a> {
  BucketRegisterCtx {
    caller,
    owner,
    namespace: "default",
    now_ms,
  }
}

fn setup_notify_engine() -> KvRelEngine<MemKvStore> {
  let engine = KvRelEngine::new(MemKvStore::new());
  for schema in [&TENANT_SCHEMA, &RESOURCE_SCHEMA, &TRIGGER_RULE_SCHEMA] {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
  engine
}

#[hio::test]
async fn bucket_notification_rejects_invalid_targets_and_missing_tenant_row() {
  let engine = setup_notify_engine();
  let t2 = TenantId::new(2).expect("t2");
  let session = AuthSession {
    tenant_id: t2,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };

  let mut txn = engine
    .begin(t2, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE)
    .await
    .expect("begin");
  ensure_bucket_resource(&engine, &mut txn, t2, "default", "assets", 10)
    .await
    .expect("ensure bucket");

  for bad_path in [
    "",
    "/",
    "///",
    "ops/cert",
    "/ops/cert/",
    "/ops//cert",
    "/.",
    "/..",
    "/ops/./cert",
    "/ops/../cert",
    "/@",
    "/ops/@v1",
    "/ops\\cert",
    "/ops/cert\n",
    "/ops/\x00cert",
    "/ops/\x7fcert",
    "/ops/cert ",
  ] {
    let cfg = BucketNotificationConfig {
      bucket: "assets".to_owned(),
      rule_li: vec![BucketNotificationRule {
        id: "bad".to_owned(),
        prefix: String::new(),
        event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
        target_fn_path: bad_path.to_owned(),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      }],
    };
    assert_eq!(
      cfg.validate().unwrap_err(),
      Error::InvalidArg("invalid notification target function path"),
      "validate should reject `{bad_path:?}`"
    );
    assert_eq!(
      cfg
        .register(&engine, &mut txn, &reg_ctx(&session, t2, 20))
        .await
        .unwrap_err(),
      Error::InvalidArg("invalid notification target function path"),
      "register should reject `{bad_path:?}`"
    );
  }

  // Missing TenantRow returns `Error::NotFound` for both non-empty and empty `rule_li`.
  let valid_cfg = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotificationRule {
      id: "ok".to_owned(),
      prefix: "certs/".to_owned(),
      event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
      target_fn_path: "/ops/cert".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };
  let ctx = reg_ctx(&session, t2, 20);
  assert!(matches!(
    valid_cfg.register(&engine, &mut txn, &ctx).await,
    Err(Error::NotFound)
  ));
  let empty_cfg = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: Vec::new(),
  };
  assert!(matches!(
    empty_cfg.register(&engine, &mut txn, &ctx).await,
    Err(Error::NotFound)
  ));
  let _ = txn.rollback().await;
}

#[hio::test]
async fn bucket_notification_register_replaces_and_clears_idempotently() {
  let engine = setup_notify_engine();
  let t1 = TenantId::ROOT;
  let pg_mask = EngineMask::one(EngineId::PG).expect("pg mask").raw();
  let s3_mask = EngineMask::one(EngineId::S3).expect("s3 mask").raw();
  let session = AuthSession {
    tenant_id: t1,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };

  // Seed tenant, two prefix-adjacent buckets (`assets` and `assets-backup`), and a PG rule.
  let mut txn = engine
    .begin(t1, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE)
    .await
    .expect("begin");
  TenantRow::put(
    &mut txn,
    &TenantRow {
      tenant_id: t1.get(),
      parent_id: t1.get(),
      name: "root".to_owned(),
      engine_mask: EngineMask::ALL.raw(),
      epoch: 1,
      has_local_rule_mask: pg_mask,
      created_ms: 10,
      updated_ms: 10,
      ..TenantRow::default()
    },
  )
  .await
  .expect("seed tenant");
  TriggerRuleRecord::put(
    &mut txn,
    &TriggerRuleRecord {
      rule_id: 9_001,
      tenant_id: t1.get(),
      scope: EventScope::SelfOnly as u8,
      engine_mask: pg_mask,
      source_prefix: "pg/db#write".to_owned(),
      event_mask: 1,
      target_path: "ops/pg".to_owned(),
      max_depth: 2,
      timeout_ms: 5_000,
      max_attempts: 3,
      base_backoff_ms: 100,
      enabled: true,
      created_ms: 10,
    },
  )
  .await
  .expect("seed pg rule");
  ensure_bucket_resource(&engine, &mut txn, t1, "default", "assets", 10)
    .await
    .expect("ensure assets");
  ensure_bucket_resource(&engine, &mut txn, t1, "default", "assets-backup", 10)
    .await
    .expect("ensure assets-backup");

  let backup_cfg = BucketNotificationConfig {
    bucket: "assets-backup".to_owned(),
    rule_li: vec![BucketNotificationRule {
      id: "backup-put".to_owned(),
      prefix: "snap/".to_owned(),
      event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
      target_fn_path: "/ops/backup".to_owned(),
      max_attempts: 2,
      base_backoff_ms: 50,
      max_depth: 2,
    }],
  };
  let initial_assets_cfg = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotificationRule {
      id: "r1".to_owned(),
      prefix: "certs/".to_owned(),
      event_li: vec![EVENT_OBJECT_CREATED.to_owned()],
      target_fn_path: "/ops/cert/dispatch".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };
  backup_cfg
    .register(&engine, &mut txn, &reg_ctx(&session, t1, 20))
    .await
    .expect("register backup");
  initial_assets_cfg
    .register(&engine, &mut txn, &reg_ctx(&session, t1, 25))
    .await
    .expect("register assets v1");
  txn.commit().await.expect("commit v1");

  // Re-registering `assets` replaces its 2 old rules with 1 new rule without touching `assets-backup` or PG.
  let replaced_assets_cfg = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotificationRule {
      id: "r2".to_owned(),
      prefix: "archive/".to_owned(),
      event_li: vec![EVENT_OBJECT_REMOVED_DELETE.to_owned()],
      target_fn_path: "/ops/cert/cleanup".to_owned(),
      max_attempts: 4,
      base_backoff_ms: 200,
      max_depth: 3,
    }],
  };
  let mut txn2 = engine
    .begin(t1, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE)
    .await
    .expect("begin v2");
  let replaced = replaced_assets_cfg
    .register(&engine, &mut txn2, &reg_ctx(&session, t1, 30))
    .await
    .expect("replace assets");
  assert_eq!(replaced.len(), 1);
  assert_eq!(replaced[0].source_prefix, "s3/assets/archive/*#delete");
  assert_eq!(replaced[0].target_path, "ops/cert/cleanup");
  txn2.commit().await.expect("commit v2");

  let read_txn = engine
    .begin(
      t1,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("read v2");
  let rules_v2 = collect_tenant_rules(&read_txn, t1).await;
  let mut prefixes_v2: Vec<&str> = rules_v2.iter().map(|r| r.source_prefix.as_str()).collect();
  prefixes_v2.sort_unstable();
  assert_eq!(
    prefixes_v2,
    vec![
      "pg/db#write",
      "s3/assets-backup/snap/*#put",
      "s3/assets/archive/*#delete",
    ]
  );
  let tenant_v2 = TenantRow::get(
    &read_txn,
    &TenantRowKey {
      tenant_id: t1.get(),
    },
  )
  .await
  .expect("get tenant")
  .expect("tenant");
  assert_eq!(tenant_v2.epoch, 4);
  assert_eq!(tenant_v2.updated_ms, 30);
  assert_eq!(tenant_v2.has_local_rule_mask, pg_mask | s3_mask);
  read_txn.rollback().await.expect("rollback read v2");

  // Clearing `assets` keeps `S3` bit active because `assets-backup` still has an S3 rule.
  let mut txn3 = engine
    .begin(t1, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE)
    .await
    .expect("begin v3");
  let cleared_assets = BucketNotificationConfig {
    bucket: "assets".to_owned(),
    rule_li: Vec::new(),
  }
  .register(&engine, &mut txn3, &reg_ctx(&session, t1, 40))
  .await
  .expect("clear assets");
  assert!(cleared_assets.is_empty());
  txn3.commit().await.expect("commit v3");

  let read_txn3 = engine
    .begin(
      t1,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("read v3");
  let rules_v3 = collect_tenant_rules(&read_txn3, t1).await;
  assert_eq!(rules_v3.len(), 2);
  let tenant_v3 = TenantRow::get(
    &read_txn3,
    &TenantRowKey {
      tenant_id: t1.get(),
    },
  )
  .await
  .expect("get tenant v3")
  .expect("tenant v3");
  assert_eq!(tenant_v3.epoch, 5);
  assert_eq!(tenant_v3.updated_ms, 40);
  assert_eq!(tenant_v3.has_local_rule_mask, pg_mask | s3_mask);
  read_txn3.rollback().await.expect("rollback read v3");

  // Clearing `assets-backup` removes the last S3 rule, clearing the S3 bit while keeping PG.
  let mut txn4 = engine
    .begin(t1, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE)
    .await
    .expect("begin v4");
  let clear_backup = BucketNotificationConfig {
    bucket: "assets-backup".to_owned(),
    rule_li: Vec::new(),
  };
  assert!(
    clear_backup
      .register(&engine, &mut txn4, &reg_ctx(&session, t1, 50))
      .await
      .expect("clear backup")
      .is_empty()
  );
  // Repeating empty clear on an already-empty bucket must not advance `epoch` or `updated_ms`.
  assert!(
    clear_backup
      .register(&engine, &mut txn4, &reg_ctx(&session, t1, 60))
      .await
      .expect("idempotent empty clear")
      .is_empty()
  );
  txn4.commit().await.expect("commit v4");

  let read_txn4 = engine
    .begin(
      t1,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("read v4");
  let rules_v4 = collect_tenant_rules(&read_txn4, t1).await;
  assert_eq!(rules_v4.len(), 1);
  assert_eq!(rules_v4[0].source_prefix, "pg/db#write");
  let tenant_v4 = TenantRow::get(
    &read_txn4,
    &TenantRowKey {
      tenant_id: t1.get(),
    },
  )
  .await
  .expect("get tenant v4")
  .expect("tenant v4");
  assert_eq!(tenant_v4.epoch, 6);
  assert_eq!(tenant_v4.updated_ms, 50);
  assert_eq!(tenant_v4.has_local_rule_mask, pg_mask);
  read_txn4.rollback().await.expect("rollback read v4");
}

#[hio::test]
async fn bucket_notification_register_uses_tenant_index_and_batches_auto_id() {
  use std::cell::{Cell, RefCell};

  use anydb_spi_rel::{Handle, IdRange, IndexRange, RelAutoId, RelErr, RelIndex};
  use anydb_spi_type::{ColId, Datum, IndexId, TableId};

  struct CountingEngine<'a> {
    inner: &'a KvRelEngine<MemKvStore>,
    trigger_lookup_calls: Cell<usize>,
    trigger_lookup_handles: Cell<usize>,
    fetch_range_calls: Cell<usize>,
    fetch_range_budgets: RefCell<Vec<u32>>,
  }

  impl RelIndex for CountingEngine<'_> {
    async fn lookup<T: RelTxn>(
      &self,
      txn: &T,
      table: TableId,
      index: IndexId,
      key_li: &[Datum<'_>],
    ) -> Result<Vec<Handle>, RelErr> {
      let handles = self.inner.lookup(txn, table, index, key_li).await?;
      if table == TriggerRuleRecord::TABLE {
        self
          .trigger_lookup_calls
          .set(self.trigger_lookup_calls.get() + 1);
        self
          .trigger_lookup_handles
          .set(self.trigger_lookup_handles.get() + handles.len());
      }
      Ok(handles)
    }

    async fn range<T: RelTxn>(
      &self,
      txn: &T,
      table: TableId,
      index: IndexId,
      range: &IndexRange,
    ) -> Result<Vec<Handle>, RelErr> {
      self.inner.range(txn, table, index, range).await
    }
  }

  impl RelAutoId for CountingEngine<'_> {
    async fn fetch_range<T: RelTxn>(
      &self,
      txn: &mut T,
      table: TableId,
      col: ColId,
      budget: u32,
    ) -> Result<IdRange, RelErr> {
      if table == TriggerRuleRecord::TABLE {
        self.fetch_range_calls.set(self.fetch_range_calls.get() + 1);
        self.fetch_range_budgets.borrow_mut().push(budget);
      }
      self.inner.fetch_range(txn, table, col, budget).await
    }
  }

  let kv = MemKvStore::new();
  let engine = KvRelEngine::new(kv.clone());
  for schema in [&TENANT_SCHEMA, &RESOURCE_SCHEMA, &TRIGGER_RULE_SCHEMA] {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
  let owner = TenantId::new(7).expect("owner");
  let s3_mask = EngineMask::one(EngineId::S3).expect("s3 mask").raw();
  let session = AuthSession {
    tenant_id: owner,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };

  let mut seed_txn = engine
    .begin(
      owner,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("seed txn");
  TenantRow::put(
    &mut seed_txn,
    &TenantRow {
      tenant_id: owner.get(),
      parent_id: TenantId::ROOT.get(),
      name: "owner".to_owned(),
      engine_mask: EngineMask::ALL.raw(),
      epoch: 1,
      created_ms: 10,
      updated_ms: 10,
      ..TenantRow::default()
    },
  )
  .await
  .expect("seed owner");
  ensure_bucket_resource(&engine, &mut seed_txn, owner, "default", "media", 10)
    .await
    .expect("seed bucket");

  // Seed 500 rules for other tenants plus 3 rules for `owner` (including 1 disabled rule).
  for i in 0..500_u64 {
    let other_tid = 100 + i;
    TriggerRuleRecord::put(
      &mut seed_txn,
      &TriggerRuleRecord {
        rule_id: 10_000 + i,
        tenant_id: other_tid,
        scope: EventScope::SelfOnly as u8,
        engine_mask: s3_mask,
        source_prefix: format!("s3/media/other-{i}/*#put"),
        event_mask: EVENT_MASK_PUT,
        target_path: "ops/other".to_owned(),
        max_depth: 2,
        timeout_ms: 5_000,
        max_attempts: 2,
        base_backoff_ms: 50,
        enabled: true,
        created_ms: 10,
      },
    )
    .await
    .expect("seed other rule");
  }
  for (idx, enabled) in [(1_u64, true), (2_u64, true), (3_u64, false)] {
    TriggerRuleRecord::put(
      &mut seed_txn,
      &TriggerRuleRecord {
        rule_id: idx,
        tenant_id: owner.get(),
        scope: EventScope::SelfOnly as u8,
        engine_mask: s3_mask,
        source_prefix: format!("s3/media/old-{idx}/*#put"),
        event_mask: EVENT_MASK_PUT,
        target_path: "ops/old".to_owned(),
        max_depth: 2,
        timeout_ms: 5_000,
        max_attempts: 2,
        base_backoff_ms: 50,
        enabled,
        created_ms: 10,
      },
    )
    .await
    .expect("seed owner rule");
  }
  seed_txn.commit().await.expect("commit seed");

  let cfg = BucketNotificationConfig {
    bucket: "media".to_owned(),
    rule_li: vec![
      BucketNotificationRule {
        id: "r1".to_owned(),
        prefix: "img/".to_owned(),
        event_li: vec![
          EVENT_OBJECT_CREATED.to_owned(),
          EVENT_OBJECT_REMOVED_DELETE.to_owned(),
        ],
        target_fn_path: "/ops/img".to_owned(),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      },
      BucketNotificationRule {
        id: "r2".to_owned(),
        prefix: "vid/".to_owned(),
        event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
        target_fn_path: "/ops/vid".to_owned(),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      },
    ],
  };

  let mut txn = engine
    .begin(
      owner,
      DatabaseId::new(1),
      SchemaId::new(1),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("reg txn");
  let scans_before = kv.scan_limit_li().len();
  let counting_rel = CountingEngine {
    inner: &engine,
    trigger_lookup_calls: Cell::new(0),
    trigger_lookup_handles: Cell::new(0),
    fetch_range_calls: Cell::new(0),
    fetch_range_budgets: RefCell::new(Vec::new()),
  };

  let registered = cfg
    .register(&counting_rel, &mut txn, &reg_ctx(&session, owner, 30))
    .await
    .expect("register indexed");
  let new_scan_limits = kv.scan_limit_li()[scans_before..].to_vec();
  assert_eq!(registered.len(), 4);
  assert_eq!(
    counting_rel.trigger_lookup_calls.get(),
    2,
    "must look up owner rules via idx_trigger_rule_tenant_enabled (true/false)"
  );
  assert!(
    counting_rel.trigger_lookup_handles.get() <= 10,
    "expected O(owner_rules) index handles, got {}",
    counting_rel.trigger_lookup_handles.get()
  );
  assert_eq!(counting_rel.trigger_lookup_handles.get(), 3);
  assert!(
    !new_scan_limits.contains(&1024),
    "must not issue RULE_SCAN_PAGE (1024) full-shard scan: {new_scan_limits:?}"
  );
  assert_eq!(
    counting_rel.fetch_range_calls.get(),
    1,
    "expected single batched fetch_range for 4 expanded rules"
  );
  assert_eq!(*counting_rel.fetch_range_budgets.borrow(), vec![4]);
  for w in registered.windows(2) {
    assert_eq!(w[1].rule_id, w[0].rule_id + 1);
  }
  txn.commit().await.expect("commit reg");
}
