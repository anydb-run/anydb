use anydb_mock_kv::spi::MemKvStore;
use anydb_obj_s3::{
  BucketNotificationConfig, BucketNotificationRule, EVENT_OBJECT_CREATED,
  EVENT_OBJECT_REMOVED_DELETE,
};
use anydb_tenant::TenantPlane;
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_spi_tenant::{AuthSession, CapMask, EventEmitSpi, EventScope, TriggerCtx};

#[hio::test]
async fn bucket_notification_projects_into_trigger_rules() {
  let store = MemKvStore::new();
  let plane = TenantPlane::new(store).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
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
      max_retry: 0,
      base_backoff_ms: 0,
      max_depth: 2,
    }],
  };
  let rule_li = config
    .register(&plane, &session, TenantId::ROOT)
    .await
    .expect("register");
  assert_eq!(rule_li.len(), 3);
  assert!(plane.has_rules(TenantId::ROOT, EngineId::S3, false));
  let loaded = plane.load_rules(TenantId::ROOT).await.expect("rules");
  let mut patterns: Vec<&str> = loaded
    .iter()
    .map(|rule| rule.source_pattern.as_str())
    .collect();
  patterns.sort_unstable();
  assert_eq!(
    patterns,
    vec![
      "s3/assets/certs/*#complete_multipart",
      "s3/assets/certs/*#delete",
      "s3/assets/certs/*#put",
    ]
  );
  assert!(loaded.iter().all(|rule| rule.scope == 0 && rule.max_depth == 2));
  assert_eq!(EventScope::SelfOnly, EventScope::SelfOnly);
}
