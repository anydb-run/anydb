//! Regression tests ensuring `register_rule` and `RelAutoId` share one `rule_id` sequence.

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::TriggerRuleRecord;
use anydb_spi_rel::{RelAutoId, RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CapMask, EventScope};
use anydb_spi_type::{ColId, DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane};
use ihash::{HashSet, HashSetExt};

use super::common::{block_on, session};

async fn insert_s3_rule_via_rel_txn(
  plane: &TenantPlane<MemKvStore>,
  tenant_id: TenantId,
  rule_id: u64,
  source_prefix: &str,
  target_path: &str,
) {
  let s3_mask = EngineMask::one(EngineId::S3).expect("s3 mask").raw();
  let mut txn = plane
    .rel()
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("begin rel txn");
  TriggerRuleRecord::put(
    &mut txn,
    &TriggerRuleRecord {
      rule_id,
      tenant_id: tenant_id.get(),
      scope: 0,
      engine_mask: s3_mask,
      source_prefix: source_prefix.to_owned(),
      event_mask: 1,
      target_path: target_path.to_owned(),
      max_depth: 2,
      timeout_ms: 5_000,
      max_attempts: 3,
      base_backoff_ms: 100,
      enabled: true,
      created_ms: 1_000,
      is_alert_rule: false,
    },
  )
  .await
  .expect("put s3 trigger rule");
  txn.commit().await.expect("commit s3 trigger rule");
}

#[test]
fn trigger_rule_ids_share_rel_autoid_and_never_overwrite_existing_records() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t1", None)
      .await
      .expect("t1");
    let t2_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");

    // Simulate S3 notification insert_rules allocating via RelAutoId inside a RelTxn.
    let s3_range = plane
      .rel()
      .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 2)
      .await
      .expect("s3 fetch_range");
    assert_eq!(s3_range.len(), 2);
    let s3_id_1 = u64::try_from(s3_range.start()).expect("id 1");
    let s3_id_2 = s3_id_1 + 1;
    insert_s3_rule_via_rel_txn(&plane, t1, s3_id_1, "s3/bkt/events/*#put", "ops/s3-put").await;
    insert_s3_rule_via_rel_txn(
      &plane,
      t1,
      s3_id_2,
      "s3/bkt/events/*#complete_multipart",
      "ops/s3-mp",
    )
    .await;

    // Registering a generic rule on the same tenant must continue from the shared RelAutoId sequence.
    let t1_session = session(t1, 1, EngineId::S3, CapMask::ALL);
    let generic_1 = plane
      .register_rule(&RuleArgs {
        caller: &t1_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#put",
        target_fn_path: "ops/t1-global",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("generic rule 1");

    // Interleave a second RelAutoId batch and a cold TenantPlane instance over the same KV store.
    let s3_range_2 = plane
      .rel()
      .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 2)
      .await
      .expect("s3 second fetch_range");
    assert_eq!(s3_range_2.len(), 2);
    let s3_id_3 = u64::try_from(s3_range_2.start()).expect("id 3");
    let s3_id_4 = s3_id_3 + 1;
    insert_s3_rule_via_rel_txn(&plane, t1, s3_id_3, "s3/bkt/other/*#put", "ops/s3-other").await;

    let cold_plane = TenantPlane::new(store).expect("cold plane");
    let generic_2 = cold_plane
      .register_rule(&RuleArgs {
        caller: &t1_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/bkt/events/*#put",
        target_fn_path: "ops/t1-prefix",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("generic rule 2");
    let t2_session = session(t2, 1, EngineId::S3, CapMask::ALL);
    let t2_rule = cold_plane
      .register_rule(&RuleArgs {
        caller: &t2_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#put",
        target_fn_path: "ops/t2-global",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("t2 rule");

    let allocated = [
      s3_id_1,
      s3_id_2,
      generic_1.rule_id,
      s3_id_3,
      s3_id_4,
      generic_2.rule_id,
      t2_rule.rule_id,
    ];
    let mut seen = HashSet::new();
    for &id in &allocated {
      assert!(id >= 1);
      assert!(seen.insert(id), "duplicate rule_id {id} in {allocated:?}");
    }
    assert_eq!(generic_1.rule_id, s3_id_2 + 1);
    assert_eq!(s3_id_3, generic_1.rule_id + 1);
    assert_eq!(generic_2.rule_id, s3_id_4 + 1);
    assert_eq!(t2_rule.rule_id, generic_2.rule_id + 1);

    let watermark = cold_plane
      .rel()
      .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 0)
      .await
      .expect("watermark");
    let next_id = u64::try_from(watermark.start()).expect("watermark start");
    assert_eq!(next_id, t2_rule.rule_id + 1);

    // Pre-existing row at the next auto-id slot must fail with Conflict rather than overwriting.
    insert_s3_rule_via_rel_txn(
      &cold_plane,
      t1,
      next_id,
      "s3/bkt/manual/*#put",
      "ops/manual",
    )
    .await;
    let conflict = cold_plane
      .register_rule(&RuleArgs {
        caller: &t1_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#put",
        target_fn_path: "ops/t1-collision",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect_err("existing TriggerRuleRecord must never be overwritten");
    assert_eq!(conflict, Error::Conflict);

    let t1_rules = cold_plane.load_rules(t1).await.expect("load t1 rules");
    assert_eq!(t1_rules.len(), 6);
    for (expected_id, expected_target) in [
      (s3_id_1, "ops/s3-put"),
      (s3_id_2, "ops/s3-mp"),
      (generic_1.rule_id, "ops/t1-global"),
      (s3_id_3, "ops/s3-other"),
      (generic_2.rule_id, "ops/t1-prefix"),
      (next_id, "ops/manual"),
    ] {
      let found = t1_rules
        .iter()
        .find(|r| r.rule_id == expected_id)
        .expect("rule preserved");
      assert_eq!(found.target_path, expected_target);
    }
  }));
}
