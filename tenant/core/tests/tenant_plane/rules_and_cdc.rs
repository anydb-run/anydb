use core::time::Duration;
use std::{thread::sleep, time::Instant};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::TriggerRuleRecord;
use anydb_spi_kv::{CdcSource, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_proto::{EventEmitSpi, EventStageReq};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  CapMask, DEFAULT_MAX_DEPTH, EngineAuthSpi, EngineLoginReq, EventInput, EventScope,
  TenantDestroySpi, TenantErr, TriggerCtx,
};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane};
use hio_sync::AbortSource;

use super::common::{
  TestSink, block_on, drain_cdc, is_r03_outbox_key, outbox_entries, session, trigger_errors,
};

#[test]
fn trigger_rules_outbox_loop_breaker_and_truncation() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let root_session = session(TenantId::ROOT, 1, EngineId::SYS, CapMask::ALL);
    let child_session = session(child, 1, EngineId::PG, CapMask::ALL);
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &child_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/handle",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("rule");
    assert_eq!(rule.scope, 0);
    let meta = plane
      .load_tenant(child)
      .await
      .expect("meta")
      .expect("exists");
    assert!(EngineMask::from_raw(meta.has_local_rule_mask).contains(EngineId::PG));
    assert!(plane.has_rules(child, EngineId::PG, false));
    assert!(!plane.has_rules(child, EngineId::S3, false));
    plane
      .set_rule_enabled(child, rule.rule_id, false)
      .await
      .expect("disable rule");
    assert!(!plane.has_rules(child, EngineId::PG, false));
    plane
      .set_rule_enabled(child, rule.rule_id, true)
      .await
      .expect("enable rule");
    assert!(plane.has_rules(child, EngineId::PG, false));
    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };
    let before_ts = drain_cdc(&store).await;
    let mut sink = TestSink::default();
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx::new(77),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 1234,
          occurrence_id: 1,
          input: event.as_ref(),
        },
      )
      .expect("stage");
    assert_eq!(staged, 1);
    assert_eq!(sink.puts.len(), 1);
    let delta = store
      .poll_cdc(before_ts, 10, None)
      .await
      .expect("cdc delta");
    assert!(
      delta.event_li.is_empty(),
      "staging must not write directly to KV"
    );
    let entries = outbox_entries(&sink);
    assert_eq!(entries.len(), 1);
    let (outbox_row_key, entry, env) = &entries[0];
    assert_eq!(
      outbox_row_key,
      &anydb_tenant::outbox_key(child, entry.next_attempt_ms, entry.event_id).expect("outbox_key")
    );
    assert_eq!(entry.tenant_id, child.get());
    assert_eq!(env.runner_tenant_id, child.get());
    assert_eq!(entry.hop_depth, 1);
    assert_eq!(env.trace_id, 77);
    assert_eq!(env.inline_payload, b"row");
    assert!(!entry.truncated);
    let mut no_match = TestSink::default();
    let other_event = EventInput {
      event_kind: "read".to_owned(),
      ..event.clone()
    };
    assert_eq!(
      plane
        .stage_in_txn(
          &mut no_match,
          &TriggerCtx::new(1),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 1,
            occurrence_id: 2,
            input: other_event.as_ref(),
          },
        )
        .expect("stage"),
      0
    );
    let subtree_business = plane
      .register_rule(&RuleArgs {
        caller: &root_session,
        scope: EventScope::Subtree,
        engine_id: EngineId::PG,
        source_pattern: "pg/*",
        target_fn_path: "worker/x",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect_err("subtree only control plane");
    assert!(matches!(
      subtree_business,
      Error::Spi(TenantErr::PermissionDenied)
    ));
    let subtree_sys = plane
      .register_rule(&RuleArgs {
        caller: &root_session,
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/audit",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");
    assert_eq!(subtree_sys.scope, 1);
    let root_meta = plane
      .load_tenant(TenantId::ROOT)
      .await
      .expect("meta")
      .expect("root");
    assert!(root_meta.has_subtree_sys_rule);
    assert!(plane.has_rules(child, EngineId::SYS, true));
    let sys_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/tenant".to_owned(),
      event_kind: "create".to_owned(),
      payload: b"{}".to_vec(),
    };
    let mut sys_sink = TestSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut sys_sink,
          &TriggerCtx::new(91),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 2,
            occurrence_id: 3,
            input: sys_event.as_ref(),
          },
        )
        .expect("stage sys"),
      1
    );
    let sys_entries = outbox_entries(&sys_sink);
    assert_eq!(sys_entries.len(), 1);
    assert_eq!(sys_entries[0].2.runner_tenant_id, TenantId::ROOT.get());
    assert_eq!(sys_entries[0].1.tenant_id, child.get());
    let loop_rule = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/loop",
        target_fn_path: "worker/loop",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 1,
        is_alert_rule: false,
      })
      .await
      .expect("loop rule");
    let loop_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/loop".to_owned(),
      event_kind: "tick".to_owned(),
      payload: Vec::new(),
    };
    let mut loop_sink = TestSink::default();
    let _ = plane
      .stage_in_txn(
        &mut loop_sink,
        &TriggerCtx {
          trace_id: 5,
          hop_depth: 1,
        },
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 3,
          occurrence_id: 4,
          input: loop_event.as_ref(),
        },
      )
      .expect("stage loop");
    let errors = trigger_errors(&loop_sink);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].rule_id, loop_rule.rule_id);
    assert_eq!(errors[0].code, 1001);
    assert_eq!(errors[0].hop_depth, 1);
    assert!(errors[0].message.contains("LOOP_DEPTH_EXCEEDED"));
    let alert_rule = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/alert",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 0,
        is_alert_rule: true,
      })
      .await
      .expect("alert rule");
    assert!(alert_rule.is_alert_rule);
    assert_eq!(alert_rule.event_mask, 0);
    let alert_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/trigger_error".to_owned(),
      event_kind: "error".to_owned(),
      payload: Vec::new(),
    };
    let mut alert_sink = TestSink::default();
    let staged = plane
      .stage_in_txn(
        &mut alert_sink,
        &TriggerCtx::new(9),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 4,
          occurrence_id: 5,
          input: alert_event.as_ref(),
        },
      )
      .expect("stage alert");
    assert_eq!(staged, 1, "only the parent subtree audit rule may fire");
    let alert_entries = outbox_entries(&alert_sink);
    assert_eq!(alert_entries.len(), 1);
    assert_eq!(
      alert_entries[0].2.runner_tenant_id,
      TenantId::ROOT.get(),
      "alert rule on the origin tenant must not recurse"
    );
    assert!(trigger_errors(&alert_sink).is_empty());
    let big = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: vec![7u8; 17_000],
    };
    let mut big_sink = TestSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut big_sink,
          &TriggerCtx {
            trace_id: 11,
            hop_depth: DEFAULT_MAX_DEPTH - 1
          },
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 5,
            occurrence_id: 6,
            input: big.as_ref(),
          },
        )
        .expect("stage big"),
      1
    );
    let big_entries = outbox_entries(&big_sink);
    assert_eq!(big_entries.len(), 1);
    assert!(big_entries[0].1.truncated);
    assert!(big_entries[0].2.inline_payload.is_empty());
    assert!(!big_entries[0].2.locator.is_empty());
  }));
}

#[test]
fn atomic_five_item_bootstrap_idempotency_and_reset_root() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    assert!(!plane.is_bootstrap_completed().await.expect("pre check"));

    let root = plane
      .bootstrap_root_atomic("postgres", 1, b"init-hash", EngineMask::ALL)
      .await
      .expect("atomic init");
    assert_eq!(root.tenant_id, 1);
    assert!(plane.is_bootstrap_completed().await.expect("post check"));
    let dup = plane
      .bootstrap_root_atomic("postgres", 1, b"other", EngineMask::ALL)
      .await;
    assert!(matches!(dup, Err(Error::Conflict)));
    let idempotent = plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("idempotent");
    assert_eq!(idempotent.tenant_id, 1);
    plane
      .reset_root_credential(EngineId::PG, 2, b"recovered-hash")
      .await
      .expect("reset root cred");
    let creds = plane
      .credentials_of(TenantId::ROOT, 1, EngineId::PG)
      .await
      .expect("creds");
    assert_eq!(creds.len(), 1);
    assert_eq!(creds[0].kind, 2);
    assert_eq!(creds[0].secret, b"recovered-hash");
  }));
}

#[test]
fn rel_cdc_gate_sync_under_1ms_and_stale_over_50ms_fail_closed() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane_a = TenantPlane::new(store.clone()).expect("plane a");
    let plane_b = TenantPlane::new(store).expect("plane b");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane_a
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "parent-cdc",
        Some("parent-cdc"),
      )
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("id");
    let child_meta = plane_a
      .create_tenant(TenantId::ROOT, parent, "child-cdc", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let admin = session(parent, 1, EngineId::PG, CapMask::ALL);
    let alice = plane_a
      .create_principal(&admin, "alice", CapMask::EMPTY)
      .await
      .expect("alice");
    plane_a
      .bind_credential(&admin, alice.principal_id, EngineId::PG, 1, b"pw")
      .await
      .expect("cred");

    assert!(!plane_b.load_gate(child).await.expect("gate").suspended);
    let _ = plane_b.sync_gate_cdc().await.expect("initial sync");

    let start = Instant::now();
    plane_a
      .set_suspended(TenantId::ROOT, parent, true)
      .await
      .expect("suspend");
    let synced = plane_b.sync_gate_cdc().await.expect("cdc sync");
    let elapsed = start.elapsed();
    assert!(synced >= 1);
    assert!(plane_b.cached_gate(parent).suspended);
    assert!(plane_b.cached_gate(child).suspended);
    assert!(elapsed < Duration::from_millis(50));

    // Stale >= 50ms must fail closed on check_gate & resolve_auth until refreshed.
    sleep(Duration::from_millis(55));
    assert!(plane_b.gate_is_stale());
    assert!(plane_b.check_gate(child).suspended);
    let abort = AbortSource::new();
    let tok = abort.token();
    let req = EngineLoginReq {
      tenant_hint: Some("parent-cdc"),
      sni_host: None,
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    assert_eq!(
      plane_b.resolve_auth(&req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );

    let _ = plane_b.sync_gate_cdc().await.expect("refresh");
    assert!(!plane_b.gate_is_stale());
  }));
}

#[test]
fn tenant_destroy_spi_prepare_and_finish_cleans_tenant_data() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "destroy-me",
        Some("destroy-me"),
      )
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let token = plane
      .prepare_tenant_destroy(child, None)
      .await
      .expect("prepare");
    assert!(plane.cached_gate(child).suspended);
    plane
      .finish_tenant_destroy(child, token, None)
      .await
      .expect("finish");
    assert!(plane.load_tenant(child).await.expect("load").is_none());
  }));
}

#[test]
fn cdc_gate_invalidation_updates_remote_core_slots() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane_a = TenantPlane::new(store.clone()).expect("plane a");
    let plane_b = TenantPlane::new(store.clone()).expect("plane b");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("id");
    let child_meta = plane_a
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    assert!(!plane_b.load_gate(child).await.expect("gate").suspended);
    let after_ts = drain_cdc(&store).await;
    plane_a
      .set_suspended(TenantId::ROOT, parent, true)
      .await
      .expect("freeze");
    let page = store
      .poll_cdc(after_ts, 10, None)
      .await
      .expect("cdc events");
    assert_eq!(page.event_li.len(), 1);
    assert!(!plane_b.cached_gate(child).suspended);
    let applied = plane_b.apply_cdc(&page.event_li).await.expect("apply cdc");
    assert_eq!(applied, 1);
    assert!(plane_b.cached_gate(parent).suspended);
    assert!(plane_b.cached_gate(child).suspended);
  }));
}

#[test]
fn retiring_tenant_removes_r03_outbox_rows() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let victim_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "victim", None)
      .await
      .expect("victim");
    let victim = TenantId::new(victim_meta.tenant_id).expect("victim id");
    let survivor_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "survivor", None)
      .await
      .expect("survivor");
    let survivor = TenantId::new(survivor_meta.tenant_id).expect("survivor id");
    let victim_session = session(victim, 1, EngineId::PG, CapMask::ALL);
    plane
      .register_rule(&RuleArgs {
        caller: &victim_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/handle",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("victim rule");
    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"payload".to_vec(),
    };
    let mut sink_one = TestSink::default();
    let staged_one = plane
      .stage_in_txn(
        &mut sink_one,
        &TriggerCtx::new(42),
        &EventStageReq {
          origin_tenant_id: victim,
          occurred_ms: 1000,
          occurrence_id: 7,
          input: event.as_ref(),
        },
      )
      .expect("stage first");
    assert_eq!(staged_one, 1);
    let mut sink_two = TestSink::default();
    let staged_two = plane
      .stage_in_txn(
        &mut sink_two,
        &TriggerCtx::new(43),
        &EventStageReq {
          origin_tenant_id: victim,
          occurred_ms: 2000,
          occurrence_id: 8,
          input: event.as_ref(),
        },
      )
      .expect("stage second");
    assert_eq!(staged_two, 1);
    let (victim_key_one, victim_val_one) = sink_one.puts.pop().expect("first outbox put");
    let (victim_key_two, victim_val_two) = sink_two.puts.pop().expect("second outbox put");
    assert!(is_r03_outbox_key(&victim_key_one));
    assert!(is_r03_outbox_key(&victim_key_two));
    let survivor_key = anydb_tenant::outbox_key(survivor, 1000, 99).expect("survivor outbox_key");
    let survivor_val = victim_val_one.clone();
    let f_v1 = store.shard_fence(&victim_key_one).expect("fence v1");
    let f_s = store.shard_fence(&survivor_key).expect("fence s");
    let fence_li = if f_v1.shard == f_s.shard {
      vec![f_v1]
    } else {
      vec![f_v1, f_s]
    };
    store
      .write_batch(
        &fence_li,
        &[
          WriteItem {
            key: victim_key_one.clone(),
            op: WriteOp::Put(victim_val_one.clone()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: victim_key_two.clone(),
            op: WriteOp::Put(victim_val_two.clone()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: survivor_key.clone(),
            op: WriteOp::Put(survivor_val.clone()),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .expect("write outbox rows");
    assert_eq!(
      store
        .get(&victim_key_one, None, None)
        .await
        .expect("get first"),
      Some(victim_val_one)
    );
    assert_eq!(
      store
        .get(&victim_key_two, None, None)
        .await
        .expect("get second"),
      Some(victim_val_two)
    );
    assert_eq!(
      store
        .get(&survivor_key, None, None)
        .await
        .expect("get survivor"),
      Some(survivor_val.clone())
    );
    let deleted = plane
      .delete_tenant(TenantId::ROOT, victim, false)
      .await
      .expect("retire victim");
    assert!(deleted);
    assert!(
      store
        .get(&victim_key_one, None, None)
        .await
        .expect("get first after retire")
        .is_none(),
      "first retired tenant R03 outbox row must be deleted"
    );
    assert!(
      store
        .get(&victim_key_two, None, None)
        .await
        .expect("get second after retire")
        .is_none(),
      "second retired tenant R03 outbox row must be deleted"
    );
    assert_eq!(
      store
        .get(&survivor_key, None, None)
        .await
        .expect("get survivor after retire"),
      Some(survivor_val),
      "unrelated tenant R03 outbox row must remain"
    );
  }));
}

#[test]
fn fd1_17_event_mask_and_alert_identity_remain_orthogonal() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "fd117", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(meta.tenant_id).expect("tid");

    // Direct non-alert rule carrying S3 event mask bits (PUT..DELETE_MARKER_CREATED).
    let mut txn = plane
      .rel()
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        TriggerRuleRecord::TABLE,
      )
      .await
      .expect("begin");
    TriggerRuleRecord::put(
      &mut txn,
      &TriggerRuleRecord {
        rule_id: 700,
        tenant_id: tid.get(),
        scope: 0,
        engine_mask: EngineMask::one(EngineId::S3).expect("s3").raw(),
        source_prefix: String::from("s3/bkt/*#put"),
        event_mask: 0b11_1111,
        target_path: String::from("ops/s3"),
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
    .expect("put non-alert s3 rule");
    TriggerRuleRecord::put(
      &mut txn,
      &TriggerRuleRecord {
        rule_id: 701,
        tenant_id: tid.get(),
        scope: 0,
        engine_mask: EngineMask::one(EngineId::SYS).expect("sys").raw(),
        source_prefix: String::from("sys/*"),
        event_mask: 1 << 2,
        target_path: String::from("ops/sys_non_alert"),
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
    .expect("put non-alert sys rule");
    txn.commit().await.expect("commit");

    // Sync TenantRow.has_local_rule_mask and gate cache for directly seeded rules.
    for rule_id in [700, 701] {
      assert!(
        plane
          .set_rule_enabled(tid, rule_id, true)
          .await
          .expect("enable seeded rule")
      );
    }

    // Alert rule written through TenantPlane::register_rule leaves event_mask zero.
    let alert_rule = plane
      .register_rule(&RuleArgs {
        caller: &session(tid, 2, EngineId::SYS, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "ops/real_alert",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 0,
        is_alert_rule: true,
      })
      .await
      .expect("register alert");
    assert!(alert_rule.is_alert_rule);
    assert_eq!(alert_rule.event_mask, 0);

    let loaded = plane.load_rules(tid).await.expect("load rules");
    assert_eq!(loaded.len(), 3);
    assert_eq!(
      loaded
        .iter()
        .find(|r| r.rule_id == 700)
        .map(|r| (r.event_mask, r.is_alert_rule)),
      Some((0b11_1111, false))
    );

    // Non-alert S3 rule with non-zero event_mask stages OutboxEnvelope with is_alert_rule = false.
    let mut s3_sink = TestSink::default();
    let s3_ev = EventInput {
      engine_id: EngineId::S3,
      source_path: String::from("s3/bkt/k"),
      event_kind: String::from("put"),
      payload: b"ok".to_vec(),
    };
    let s3_staged = plane
      .stage_in_txn(
        &mut s3_sink,
        &TriggerCtx::new(50),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 10,
          occurrence_id: 50,
          input: s3_ev.as_ref(),
        },
      )
      .expect("stage s3");
    assert_eq!(s3_staged, 1);
    assert!(!outbox_entries(&s3_sink)[0].2.is_alert_rule);

    // On sys/trigger_error, only the true alert rule is suppressed; non-alert non-zero mask fires.
    let mut err_sink = TestSink::default();
    let err_ev = EventInput {
      engine_id: EngineId::SYS,
      source_path: String::from("sys/trigger_error"),
      event_kind: String::from("error"),
      payload: Vec::new(),
    };
    let err_staged = plane
      .stage_in_txn(
        &mut err_sink,
        &TriggerCtx::new(51),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 11,
          occurrence_id: 51,
          input: err_ev.as_ref(),
        },
      )
      .expect("stage err");
    assert_eq!(err_staged, 1);
    let entries = outbox_entries(&err_sink);
    assert_eq!(entries[0].1.rule_id, 701);
    assert!(!entries[0].2.is_alert_rule);
  }));
}
