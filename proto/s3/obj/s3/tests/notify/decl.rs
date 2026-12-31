use anydb_mock_proto::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
use anydb_obj_s3::{
  BucketEventReq, BucketNotifyDecl, BucketNotifyDeclConfig, EVENT_MASK_COPY, EVENT_MASK_DELETE,
  EVENT_MASK_DELETE_MARKER_CREATED, EVENT_MASK_POST, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_CREATED_COPY, EVENT_OBJECT_CREATED_POST, EVENT_OBJECT_CREATED_PUT,
  EVENT_OBJECT_REMOVED, EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED, Error, NotifyTargetKind,
  S3KeyFilter, encode_s3_literal_pattern, ensure_bucket_resource, stage_bucket_event,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, ResourceRow, TenantRow};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, SchemaId, TenantId};

use super::notify_common::{reg_ctx, setup_notify_engine};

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
  let bkt = ensure_bucket_resource(&engine, &mut txn, t2, "default", "assets", 10)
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
    let cfg = BucketNotifyDeclConfig {
      bucket: "assets".to_owned(),
      rule_li: vec![BucketNotifyDecl {
        id: "bad".to_owned(),
        target_kind: NotifyTargetKind::CloudFunction,
        filter: S3KeyFilter::default(),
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
        .register_for_bucket(
          &engine,
          &mut txn,
          &reg_ctx(&session, t2, 20),
          (bkt.resource_id, bkt.incarnation),
          &[],
        )
        .await
        .unwrap_err(),
      Error::InvalidArg("invalid notification target function path"),
      "register should reject `{bad_path:?}`"
    );
  }

  // Missing TenantRow returns `Error::NotFound` for both non-empty and empty `rule_li`.
  let valid_cfg = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "ok".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: S3KeyFilter {
        prefix: "certs/".to_owned(),
        suffix: String::new(),
      },
      event_li: vec![EVENT_OBJECT_CREATED_PUT.to_owned()],
      target_fn_path: "/ops/cert".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };
  let ctx = reg_ctx(&session, t2, 20);
  assert!(matches!(
    valid_cfg
      .register_for_bucket(
        &engine,
        &mut txn,
        &ctx,
        (bkt.resource_id, bkt.incarnation),
        &[],
      )
      .await,
    Err(Error::NotFound)
  ));
  let empty_cfg = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: Vec::new(),
  };
  assert!(matches!(
    empty_cfg
      .register_for_bucket(
        &engine,
        &mut txn,
        &ctx,
        (bkt.resource_id, bkt.incarnation),
        &[7],
      )
      .await,
    Err(Error::NotFound)
  ));

  for bad_bucket in ["ab", "my_bucket", "a..b", "127.0.0.1"] {
    let bad_cfg = BucketNotifyDeclConfig {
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

#[hio::test]
async fn literal_decl_config_preserves_suffix_double_slash_leading_slash_and_hash() {
  let suffix_only = S3KeyFilter {
    prefix: String::new(),
    suffix: ".jpg".to_owned(),
  };
  assert!(suffix_only.matches_key("x.jpg"));
  assert!(!suffix_only.matches_key("x.txt"));

  let double_slash = S3KeyFilter {
    prefix: "a//b".to_owned(),
    suffix: String::new(),
  };
  assert!(double_slash.matches_key("a//b.jpg"));
  assert!(!double_slash.matches_key("a/b.jpg"));

  let leading_slash = S3KeyFilter {
    prefix: "/x".to_owned(),
    suffix: String::new(),
  };
  assert!(leading_slash.matches_key("/x"));
  assert!(!leading_slash.matches_key("x"));

  let hash_filter = S3KeyFilter {
    prefix: "a#b/".to_owned(),
    suffix: ".jpg".to_owned(),
  };
  assert!(hash_filter.matches_key("a#b/c.jpg"));
  assert!(!hash_filter.matches_key("a#b/c.txt"));
  assert_eq!(
    encode_s3_literal_pattern("assets", &hash_filter, "put"),
    "s3k/assets/6123622f:2e6a7067#put"
  );

  let bad_ctrl = S3KeyFilter {
    prefix: "a\\b".to_owned(),
    suffix: String::new(),
  };
  assert_eq!(
    bad_ctrl.validate().unwrap_err(),
    Error::InvalidArg("invalid notification prefix")
  );

  let engine = setup_notify_engine();
  let session = AuthSession {
    tenant_id: TenantId::ROOT,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let mut txn = engine
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      ResourceRow::TABLE,
    )
    .await
    .unwrap();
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
  .unwrap();
  let bkt = ensure_bucket_resource(&engine, &mut txn, TenantId::ROOT, "default", "assets", 10)
    .await
    .unwrap();
  let cfg = BucketNotifyDeclConfig {
    bucket: "assets".to_owned(),
    rule_li: vec![BucketNotifyDecl {
      id: "photos".to_owned(),
      target_kind: NotifyTargetKind::CloudFunction,
      filter: S3KeyFilter {
        prefix: "a//b".to_owned(),
        suffix: ".jpg".to_owned(),
      },
      event_li: vec![
        EVENT_OBJECT_CREATED.to_owned(),
        EVENT_OBJECT_CREATED_PUT.to_owned(),
      ],
      target_fn_path: "/ops/photos".to_owned(),
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
    }],
  };
  let rules = cfg
    .register_for_bucket(
      &engine,
      &mut txn,
      &reg_ctx(&session, TenantId::ROOT, 20),
      (bkt.resource_id, bkt.incarnation),
      &[],
    )
    .await
    .unwrap();
  assert_eq!(rules.len(), 4, "overlapping Put event should deduplicate");
  for kind in ["put", "post", "copy", "complete_multipart"] {
    assert!(
      rules.iter().any(|r| {
        r.source_prefix == encode_s3_literal_pattern("assets", &cfg.rule_li[0].filter, kind)
      }),
      "missing deduplicated rule for {kind}"
    );
  }
  txn.rollback().await.unwrap();
}

#[hio::test]
async fn fd1_18_distinguishes_created_and_removed_kinds_and_deduplicates() {
  let engine = setup_notify_engine();
  let session = AuthSession {
    tenant_id: TenantId::ROOT,
    principal_id: PrincipalId::new(1).expect("principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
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
  .expect("seed tenant");
  let bkt = ensure_bucket_resource(&engine, &mut txn, TenantId::ROOT, "default", "media", 10)
    .await
    .expect("ensure bucket");

  let mk_decl = |id: &str, event_li: Vec<String>, target_fn_path: &str| BucketNotifyDecl {
    id: id.to_owned(),
    target_kind: NotifyTargetKind::CloudFunction,
    filter: S3KeyFilter {
      prefix: "in/".to_owned(),
      suffix: String::new(),
    },
    event_li,
    target_fn_path: target_fn_path.to_owned(),
    max_attempts: 2,
    base_backoff_ms: 50,
    max_depth: 2,
  };
  let cfg = BucketNotifyDeclConfig {
    bucket: "media".to_owned(),
    rule_li: vec![
      mk_decl(
        "copy-only",
        vec![EVENT_OBJECT_CREATED_COPY.to_owned()],
        "/ops/copy",
      ),
      mk_decl(
        "post-and-removed",
        vec![
          EVENT_OBJECT_CREATED_POST.to_owned(),
          EVENT_OBJECT_REMOVED.to_owned(),
          EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED.to_owned(),
        ],
        "/ops/post-rm",
      ),
    ],
  };
  let rules = cfg
    .register_for_bucket(
      &engine,
      &mut txn,
      &reg_ctx(&session, TenantId::ROOT, 20),
      (bkt.resource_id, bkt.incarnation),
      &[],
    )
    .await
    .expect("register");
  assert_eq!(rules.len(), 4, "copy(1) + post(1) + removed(2) = 4");
  let mask_all = rules.iter().fold(0_u64, |acc, r| acc | r.event_mask);
  assert_eq!(
    mask_all,
    EVENT_MASK_COPY | EVENT_MASK_POST | EVENT_MASK_DELETE | EVENT_MASK_DELETE_MARKER_CREATED
  );

  // Mock emitter enforces literal operation separation on staging.
  let mut emitter = MockEventEmit::new();
  for prefix in ["s3/media/in/*#copy", "s3/media/in/*#delete_marker_created"] {
    emitter.add_rule(
      TenantId::ROOT,
      EngineId::S3,
      false,
      MockTriggerRule::new(TenantId::ROOT, 2).with_source_prefix(prefix),
    );
  }
  let mut sink = MockEventTxnSink::new();
  let trigger_ctx = TriggerCtx::new(77);
  for (kind, expected) in [
    ("put", 0usize),
    ("post", 0),
    ("copy", 1),
    ("delete", 0),
    ("delete_marker_created", 1),
  ] {
    let staged = stage_bucket_event(
      &emitter,
      &mut sink,
      BucketEventReq {
        tenant_id: TenantId::ROOT,
        bucket: "media",
        object_key: "in/file.bin",
        event_kind: kind,
        payload: b"{}".to_vec(),
        ctx: &trigger_ctx,
        commit_ts: 30,
      },
    )
    .expect("stage");
    assert_eq!(staged, expected, "unexpected match count for kind {kind}");
  }
  txn.rollback().await.expect("rollback");
}
