mod notify_common;

use anydb_mock_kv::spi::MemKvStore;
use anydb_obj_s3::{
  BucketNotificationConfig, BucketNotificationRule, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED_DELETE, ensure_bucket_resource,
};
use anydb_spi_rel::{
  RESOURCE_SCHEMA, RelRow, RelScan, RelStaticTable, RelTxn, ResourceRow, RowBatch, RowRange,
  ShardKey, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA, TenantRow, TenantRowKey, TriggerRuleRecord,
  decode_static_row_with,
};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, PrincipalId, RowScratch, SchemaId, TenantId,
};
use anydb_store::KvRelEngine;
use notify_common::{reg_ctx, setup_notify_engine};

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

  use anydb_spi_rel::{Handle, IdRange, IndexRange, RelAutoId, RelErr, RelIndex, ShardKey};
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
      shard: &ShardKey,
      index: IndexId,
      key_li: &[Datum<'_>],
    ) -> Result<Vec<Handle>, RelErr> {
      let handles = self.inner.lookup(txn, table, shard, index, key_li).await?;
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
    engine.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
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
  assert_eq!(
    new_scan_limits.len(),
    2,
    "must not issue extra table scans beyond the two indexed lookups: {new_scan_limits:?}"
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
