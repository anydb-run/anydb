mod notify_common;

use anydb_mock_kv::spi::MemKvStore;
use anydb_obj_s3::{
  BucketNotifyDecl, BucketNotifyDeclConfig, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED_DELETE, NotifyTargetKind, S3KeyFilter,
  encode_s3_literal_pattern, ensure_bucket_resource,
};
use anydb_spi_rel::{
  RESOURCE_SCHEMA, RelRow, RelScan, RelStaticTable, RelTxn, ResourceRow, RowBatch, RowRange,
  ShardKey, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA, TenantRow, TenantRowKey, TriggerRuleRecord,
  decode_static_row_at,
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
      let row: TriggerRuleRecord = decode_static_row_at(
        TriggerRuleRecord::TABLE,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )
      .expect("decode");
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
      is_alert_rule: false,
    },
  )
  .await
  .expect("seed pg rule");
  let assets_bkt = ensure_bucket_resource(&engine, &mut txn, t1, "default", "assets", 10)
    .await
    .expect("ensure assets");
  let backup_bkt = ensure_bucket_resource(&engine, &mut txn, t1, "default", "assets-backup", 10)
    .await
    .expect("ensure assets-backup");

  let backup_filter = S3KeyFilter {
    prefix: "snap/".to_owned(),
    suffix: String::new(),
  };
  let backup_cfg = BucketNotifyDeclConfig {
    bucket: "assets-backup".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "backup-put".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: backup_filter.clone(),
      event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
      target_fn_path: "/ops/backup".to_owned(),
      max_attempts: 2,
      base_backoff_ms: 50,
      max_depth: 2,
    }],
  };
  let initial_assets_cfg = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "r1".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: S3KeyFilter {
        prefix: "certs/".to_owned(),
        suffix: String::new(),
      },
      event_li: vec![EVENT_OBJECT_CREATED.to_owned()],
      target_fn_path: "/ops/cert/dispatch".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };
  let backup_rules = backup_cfg
    .register_for_bucket(
      &engine,
      &mut txn,
      &reg_ctx(&session, t1, 20),
      (backup_bkt.resource_id, backup_bkt.incarnation),
      &[],
    )
    .await
    .expect("register backup");
  let assets_rule_ids: Vec<u64> = initial_assets_cfg
    .register_for_bucket(
      &engine,
      &mut txn,
      &reg_ctx(&session, t1, 25),
      (assets_bkt.resource_id, assets_bkt.incarnation),
      &[],
    )
    .await
    .expect("register assets v1")
    .iter()
    .map(|rule| rule.rule_id)
    .collect();
  let backup_rule_ids: Vec<u64> = backup_rules.iter().map(|rule| rule.rule_id).collect();
  txn.commit().await.expect("commit v1");

  let replaced_filter = S3KeyFilter {
    prefix: "archive/".to_owned(),
    suffix: String::new(),
  };
  let replaced_assets_cfg = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "r2".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: replaced_filter.clone(),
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
    .register_for_bucket(
      &engine,
      &mut txn2,
      &reg_ctx(&session, t1, 30),
      (assets_bkt.resource_id, assets_bkt.incarnation),
      &assets_rule_ids,
    )
    .await
    .expect("replace assets");
  assert_eq!(replaced.len(), 1);
  assert_eq!(
    replaced[0].source_prefix,
    encode_s3_literal_pattern("assets", &replaced_filter, "delete")
  );
  assert_eq!(replaced[0].target_path, "ops/cert/cleanup");
  let assets_rule_ids: Vec<u64> = replaced.iter().map(|rule| rule.rule_id).collect();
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
  let mut expected_v2 = [
    "pg/db#write".to_owned(),
    encode_s3_literal_pattern("assets-backup", &backup_filter, "put"),
    encode_s3_literal_pattern("assets", &replaced_filter, "delete"),
  ];
  expected_v2.sort_unstable();
  let expected_v2_refs: Vec<&str> = expected_v2.iter().map(String::as_str).collect();
  assert_eq!(prefixes_v2, expected_v2_refs);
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
  let cleared_assets = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: Vec::new(),
  }
  .register_for_bucket(
    &engine,
    &mut txn3,
    &reg_ctx(&session, t1, 40),
    (assets_bkt.resource_id, assets_bkt.incarnation),
    &assets_rule_ids,
  )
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
  let clear_backup = BucketNotifyDeclConfig {
    bucket: "assets-backup".to_owned(),
    rule_li: Vec::new(),
  };
  assert!(
    clear_backup
      .register_for_bucket(
        &engine,
        &mut txn4,
        &reg_ctx(&session, t1, 50),
        (backup_bkt.resource_id, backup_bkt.incarnation),
        &backup_rule_ids,
      )
      .await
      .expect("clear backup")
      .is_empty()
  );
  assert!(
    clear_backup
      .register_for_bucket(
        &engine,
        &mut txn4,
        &reg_ctx(&session, t1, 60),
        (backup_bkt.resource_id, backup_bkt.incarnation),
        &[],
      )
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

  use anydb_spi_kv::CommitRes;
  use anydb_spi_rel::{
    Handle, IdRange, IndexRange, PutMode, RelAutoId, RelErr, RelIndex, RelResult, RowBuf, RowBytes,
    SchemaFence,
  };
  use anydb_spi_type::{ColId, Datum, IndexId, TableId, Tso};
  use anydb_store::KvRelTxn;

  struct CountingEngine<'a> {
    inner: &'a KvRelEngine<MemKvStore>,
    fetch_range_calls: Cell<usize>,
    fetch_range_budgets: RefCell<Vec<u32>>,
  }

  struct CountingTxn {
    inner: KvRelTxn<MemKvStore>,
    trigger_lookup_calls: Cell<usize>,
    trigger_lookup_handles: Cell<usize>,
  }

  impl RelTxn for CountingTxn {
    type Scan<'a> = <KvRelTxn<MemKvStore> as RelTxn>::Scan<'a>;

    fn start_ts(&self) -> Tso {
      self.inner.start_ts()
    }

    async fn get(
      &self,
      table: TableId,
      shard: &ShardKey,
      handle: &Handle,
      col_li: &[ColId],
    ) -> RelResult<Option<RowBuf>> {
      self.inner.get(table, shard, handle, col_li).await
    }

    async fn scan(&self, table: TableId, range: &RowRange) -> RelResult<Self::Scan<'_>> {
      self.inner.scan(table, range).await
    }

    async fn put(
      &mut self,
      table: TableId,
      shard: &ShardKey,
      row: RowBytes<'_>,
      mode: PutMode,
    ) -> RelResult<()> {
      self.inner.put(table, shard, row, mode).await
    }

    async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
      self.inner.delete(table, shard, handle).await
    }

    fn schema_fence(&self) -> SchemaFence {
      self.inner.schema_fence()
    }

    async fn commit(self) -> RelResult<CommitRes> {
      self.inner.commit().await
    }

    async fn rollback(self) -> RelResult<()> {
      self.inner.rollback().await
    }
  }

  impl RelIndex for CountingTxn {
    async fn lookup(
      &self,
      table: TableId,
      shard: &ShardKey,
      index: IndexId,
      key_li: &[Datum<'_>],
    ) -> Result<Vec<Handle>, RelErr> {
      let handles = self.inner.lookup(table, shard, index, key_li).await?;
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

    async fn range(
      &self,
      table: TableId,
      index: IndexId,
      range: &IndexRange,
    ) -> Result<Vec<Handle>, RelErr> {
      self.inner.range(table, index, range).await
    }
  }

  impl RelAutoId for CountingEngine<'_> {
    async fn fetch_range(
      &self,
      table: TableId,
      col: ColId,
      budget: u32,
    ) -> Result<IdRange, RelErr> {
      if table == TriggerRuleRecord::TABLE {
        self.fetch_range_calls.set(self.fetch_range_calls.get() + 1);
        self.fetch_range_budgets.borrow_mut().push(budget);
      }
      self.inner.fetch_range(table, col, budget).await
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
  let media_bkt = ensure_bucket_resource(&engine, &mut seed_txn, owner, "default", "media", 10)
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
        is_alert_rule: false,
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
        is_alert_rule: false,
      },
    )
    .await
    .expect("seed owner rule");
  }
  seed_txn.commit().await.expect("commit seed");

  let cfg = BucketNotifyDeclConfig {
    bucket: "media".to_owned(),
    rule_li: vec![
      BucketNotifyDecl {
        id: "r1".to_owned(),
        target_kind: NotifyTargetKind::CloudFunction,
        filter: S3KeyFilter {
          prefix: "img/".to_owned(),
          suffix: String::new(),
        },
        event_li: vec![
          EVENT_OBJECT_CREATED.to_owned(),
          EVENT_OBJECT_REMOVED_DELETE.to_owned(),
        ],
        target_fn_path: "/ops/img".to_owned(),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      },
      BucketNotifyDecl {
        id: "r2".to_owned(),
        target_kind: NotifyTargetKind::CloudFunction,
        filter: S3KeyFilter {
          prefix: "vid/".to_owned(),
          suffix: String::new(),
        },
        event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
        target_fn_path: "/ops/vid".to_owned(),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      },
    ],
  };

  let inner = engine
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

    fetch_range_calls: Cell::new(0),
    fetch_range_budgets: RefCell::new(Vec::new()),
  };

  let mut txn = CountingTxn {
    inner,
    trigger_lookup_calls: Cell::new(0),
    trigger_lookup_handles: Cell::new(0),
  };
  let registered = cfg
    .register_for_bucket(
      &counting_rel,
      &mut txn,
      &reg_ctx(&session, owner, 30),
      (media_bkt.resource_id, media_bkt.incarnation),
      &[1, 2, 3],
    )
    .await
    .expect("register indexed");
  let new_scan_limits = kv.scan_limit_li()[scans_before..].to_vec();
  assert_eq!(registered.len(), 6);
  assert_eq!(
    txn.trigger_lookup_calls.get(),
    2,
    "must look up owner rules via idx_trigger_rule_tenant_enabled (true/false)"
  );
  assert!(
    txn.trigger_lookup_handles.get() <= 10,
    "expected O(owner_rules) index handles, got {}",
    txn.trigger_lookup_handles.get()
  );
  assert_eq!(txn.trigger_lookup_handles.get(), 3);
  assert_eq!(
    new_scan_limits.len(),
    2,
    "must not issue extra table scans beyond the two indexed lookups: {new_scan_limits:?}"
  );
  assert_eq!(
    counting_rel.fetch_range_calls.get(),
    1,
    "expected single batched fetch_range for 6 expanded rules"
  );
  assert_eq!(*counting_rel.fetch_range_budgets.borrow(), vec![6]);
  for w in registered.windows(2) {
    assert_eq!(w[1].rule_id, w[0].rule_id + 1);
  }
  txn.commit().await.expect("commit reg");
}
