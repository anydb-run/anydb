#[path = "notify/decl.rs"]
mod decl;
mod notify_common;

use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_obj_s3::{
  BucketEventReq, BucketNotifyDecl, BucketNotifyDeclConfig, EVENT_MASK_COMPLETE_MULTIPART,
  EVENT_MASK_COPY, EVENT_MASK_DELETE, EVENT_MASK_POST, EVENT_MASK_PUT, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_REMOVED_DELETE, Error, NotifyTargetKind, S3KeyFilter, encode_s3_literal_pattern,
  ensure_bucket_resource, lookup_bucket_resource, stage_bucket_event,
};
use anydb_spi_rel::{
  RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, RelRow, RelStaticTable, RelTxn, ResourceRow, TenantRow, TenantRowKey,
  TriggerRuleRecord,
};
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
  let filter = S3KeyFilter {
    prefix: "certs/".to_owned(),
    suffix: String::new(),
  };
  let config = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "r1".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: filter.clone(),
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
    config
      .register_for_bucket(&engine, &mut txn, &ctx, (1, 1), &[])
      .await
      .unwrap_err(),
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
    .register_for_bucket(
      &engine,
      &mut txn,
      &ctx20,
      (bucket_row.resource_id, bucket_row.incarnation),
      &[],
    )
    .await
    .expect("register");
  assert_eq!(rule_li.len(), 5);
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
  let expected_prefixes: Vec<String> = ["complete_multipart", "copy", "delete", "post", "put"]
    .iter()
    .map(|kind| encode_s3_literal_pattern("assets", &filter, kind))
    .collect();
  let expected_refs: Vec<&str> = expected_prefixes.iter().map(String::as_str).collect();
  assert_eq!(prefixes, expected_refs);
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
    EVENT_MASK_PUT
      | EVENT_MASK_POST
      | EVENT_MASK_COPY
      | EVENT_MASK_COMPLETE_MULTIPART
      | EVENT_MASK_DELETE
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

  // Exact-path pattern matches verbatim object keys without stripping leading slashes.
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
        payload: b"slash-prefix".to_vec(),
        ctx: &trigger_ctx,
        commit_ts: 32,
      },
    )
    .expect("leading slash must not collapse"),
    0
  );
  assert_eq!(
    stage_bucket_event(
      &exact_emitter,
      &mut exact_sink,
      BucketEventReq {
        tenant_id: TenantId::ROOT,
        bucket: "assets",
        object_key: "certs/exact.pem",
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
      .register_for_bucket(
        &engine,
        &mut boundary_txn,
        &reg_ctx(&wrong_caller, TenantId::ROOT, 40),
        (bucket_row.resource_id, bucket_row.incarnation),
        &[],
      )
      .await,
    Err(Error::Notify(_))
  ));
  let missing_bucket_cfg = BucketNotifyDeclConfig {
    bucket: "no-such-bucket".to_owned(),
    rule_li: config.rule_li.clone(),
  };
  assert!(matches!(
    missing_bucket_cfg
      .register_for_bucket(&engine, &mut boundary_txn, &ctx20, (1, 1), &[])
      .await,
    Err(Error::NotFound)
  ));
  let empty_bkt = ensure_bucket_resource(
    &engine,
    &mut boundary_txn,
    TenantId::ROOT,
    "default",
    "empty-bkt",
    41,
  )
  .await
  .expect("ensure empty bucket");
  let empty_rules_cfg = BucketNotifyDeclConfig {
    bucket: "empty-bkt".to_owned(),
    rule_li: Vec::new(),
  };
  let empty_res = empty_rules_cfg
    .register_for_bucket(
      &engine,
      &mut boundary_txn,
      &ctx20,
      (empty_bkt.resource_id, empty_bkt.incarnation),
      &[],
    )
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
async fn notification_lookup_only_sees_active_resources() {
  let engine = setup_notify_engine();
  let owner = TenantId::ROOT;
  let mut txn = engine
    .begin(
      owner,
      DatabaseId::new(1),
      SchemaId::new(1),
      ResourceRow::TABLE,
    )
    .await
    .unwrap();
  let mut row = ensure_bucket_resource(&engine, &mut txn, owner, "default", "active-test", 1)
    .await
    .unwrap();
  assert_eq!(row.state, RESOURCE_STATE_ACTIVE);
  for state in [
    RESOURCE_STATE_PROVISIONING,
    RESOURCE_STATE_RETIRING,
    RESOURCE_STATE_RETIRED,
    RESOURCE_STATE_ACTIVE,
  ] {
    row.state = state;
    ResourceRow::put(&mut txn, &row).await.unwrap();
    let found = lookup_bucket_resource(&txn, owner, "default", "active-test")
      .await
      .unwrap();
    assert_eq!(found.is_some(), state == RESOURCE_STATE_ACTIVE);
  }
  txn.rollback().await.unwrap();
}
