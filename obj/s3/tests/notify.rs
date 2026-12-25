mod notify_common;

use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_obj_s3::{
  BucketEventReq, BucketNotificationConfig, BucketNotificationRule, EVENT_MASK_COMPLETE_MULTIPART,
  EVENT_MASK_DELETE, EVENT_MASK_PUT, EVENT_OBJECT_CREATED, EVENT_OBJECT_CREATED_PUT,
  EVENT_OBJECT_REMOVED_DELETE, Error, ensure_bucket_resource, stage_bucket_event,
};
use anydb_rel_sys::{ResourceRow, TenantRow, TenantRowKey, TriggerRuleRecord};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, SchemaId, TenantId};
use notify_common::{reg_ctx, setup_notify_engine};

#[hio::test]
async fn bucket_notification_projects_into_rel_tables_and_stages_events() {
  let engine = setup_notify_engine();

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

  for bad_bucket in ["ab", "my_bucket", "a..b", "127.0.0.1"] {
    let bad_cfg = BucketNotificationConfig {
      bucket: bad_bucket.to_owned(),
      rule_li: Vec::new(),
    };
    assert_eq!(
      bad_cfg.validate().unwrap_err(),
      Error::InvalidArg("invalid bucket name"),
      "validate should reject `{bad_bucket}`"
    );
  }
  let _ = txn.rollback().await;
}
