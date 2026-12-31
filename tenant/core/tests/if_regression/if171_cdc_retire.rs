//! Regression tests for IF171 (remote-core CDC invalidation on tenant retirement).

use core::{
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::thread::sleep;

use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, ProtoErr};
use anydb_spi_tenant::{
  EngineAuthSpi, EngineLoginReq, EventInput, EventScope, TenantErr, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane};
use hio_sync::AbortSource;

use crate::helpers::{HookKvStore, TestSink, auth_lookup, block_on, session};

#[test]
fn if171_raw_apply_cdc_invalidates_retired_gate_meta_and_rules() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-raw-1", None)
      .await
      .expect("t1");
    let t2_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-raw-2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");
    let child_meta = hot
      .create_tenant(TenantId::ROOT, t1, "if171-raw-child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("child id");

    hot
      .register_rule(&RuleArgs {
        caller: &session(t1, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/t1",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("t1 rule");
    hot
      .register_rule(&RuleArgs {
        caller: &session(t1, 1, EngineId::SYS),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/sys",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("t1 sys rule");

    // Warm remote control plane B and verify initial gate + rule hits before retirement.
    let remote = TenantPlane::new(kv.clone()).expect("remote plane");
    remote.set_stale_limit(Duration::from_millis(25));
    remote.prepare_tenant(child).await.expect("warm child");
    remote.prepare_tenant(t2).await.expect("warm t2");
    let init_cursor = remote.sync_gate_cdc().await.expect("initial sync");
    let _ = init_cursor;

    let pg_event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };
    let mut pre_sink = TestSink::default();
    let pre_hits = remote
      .stage_in_txn(
        &mut pre_sink,
        &TriggerCtx::new(10),
        &EventStageReq {
          origin_tenant_id: t1,
          occurred_ms: 100,
          occurrence_id: 1,
          input: pg_event.as_ref(),
        },
      )
      .expect("pre stage");
    assert_eq!(pre_hits, 1);
    assert!(remote.has_rules(t1, EngineId::PG, false));
    assert!(remote.has_rules(child, EngineId::SYS, true));
    assert!(
      !remote
        .check_gate_fresh(t1)
        .expect("fresh")
        .blocks_engine(EngineId::PG)
    );

    // Drain prior CDC cursor, then retire child + t1 and suspend t2 on plane A.
    let mut after = CdcCursor::ZERO;
    loop {
      let page = kv.poll_cdc(after, 1024, None).await.expect("drain");
      after = page.next_cursor;
      if !page.has_more {
        break;
      }
    }
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, child, false)
        .await
        .expect("del child")
    );
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, t1, false)
        .await
        .expect("del t1")
    );
    let _ = hot
      .set_suspended(TenantId::ROOT, t2, true)
      .await
      .expect("freeze t2");

    let page = kv.poll_cdc(after, 1024, None).await.expect("poll raw cdc");
    sleep(Duration::from_millis(30));
    assert!(remote.gate_is_stale());

    // Fail on the 2nd tenant read inside apply_cdc: whole batch must roll back.
    kv.state.reset_counters();
    kv.state.fail_tenant_get_on_call.set(2);
    let err = remote
      .apply_cdc(&page.event_li)
      .await
      .expect_err("2nd tenant read fails");
    assert!(matches!(err, Error::Kv(_) | Error::Rel(_)));
    kv.state.fail_tenant_get_on_call.set(0);

    assert!(remote.gate_is_stale());
    assert!(remote.cached_tenant(t1).is_some());
    assert!(remote.has_rules(t1, EngineId::PG, false));
    assert!(!remote.cached_gate(child).suspended);

    // Retry cleanly: all deleted tenants are invalidated and t2 suspension is applied.
    let applied = remote
      .apply_cdc(&page.event_li)
      .await
      .expect("retry apply_cdc");
    assert_eq!(applied, 3);
    assert!(!remote.gate_is_stale());

    let t1_gate = remote.check_gate_fresh(t1).expect("fresh retired gate");
    assert!(t1_gate.suspended);
    assert!(t1_gate.blocks_engine(EngineId::PG));
    let child_gate = remote
      .check_gate_fresh(child)
      .expect("fresh retired child gate");
    assert!(child_gate.suspended);
    assert!(child_gate.blocks_engine(EngineId::PG));
    assert!(
      remote
        .check_gate_fresh(t2)
        .expect("fresh t2 gate")
        .suspended
    );

    assert!(remote.cached_tenant(t1).is_none());
    assert!(remote.cached_tenant(child).is_none());
    assert!(!remote.has_rules(t1, EngineId::PG, false));
    assert!(!remote.has_rules(t1, EngineId::SYS, true));
    assert!(!remote.has_rules(child, EngineId::SYS, true));

    let mut post_sink = TestSink::default();
    let post_stage = remote.stage_in_txn(
      &mut post_sink,
      &TriggerCtx::new(11),
      &EventStageReq {
        origin_tenant_id: t1,
        occurred_ms: 200,
        occurrence_id: 2,
        input: pg_event.as_ref(),
      },
    );
    assert!(matches!(post_stage, Err(ProtoErr::EmitFailed(_))));
    assert!(post_sink.puts.is_empty());

    let abort = AbortSource::new();
    let tok = abort.token();
    let t1_hint = format!("#{}", t1.get());
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some(&t1_hint),
      sni_host: None,
      principal_name: "root",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    assert_eq!(
      remote.resolve_auth(&req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );
  }));
}

#[test]
fn if171_sync_gate_cdc_invalidates_retired_gate_and_rolls_back_on_second_tenant_error_and_cancel() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-rel-1", None)
      .await
      .expect("t1");
    let t2_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-rel-2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");

    hot
      .register_rule(&RuleArgs {
        caller: &session(t1, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/orders#insert",
        target_fn_path: "worker/orders",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("t1 rule");

    // Warm remote control plane B and drain initial RelCdc cursor.
    let remote = TenantPlane::new(kv.clone()).expect("remote plane");
    remote.set_stale_limit(Duration::from_millis(25));
    remote.prepare_tenant(t1).await.expect("warm t1");
    remote.prepare_tenant(t2).await.expect("warm t2");
    let _ = remote.sync_gate_cdc().await.expect("initial rel sync");

    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/orders".to_owned(),
      event_kind: "insert".to_owned(),
      payload: b"order".to_vec(),
    };
    let mut pre_sink = TestSink::default();
    assert_eq!(
      remote
        .stage_in_txn(
          &mut pre_sink,
          &TriggerCtx::new(20),
          &EventStageReq {
            origin_tenant_id: t1,
            occurred_ms: 100,
            occurrence_id: 1,
            input: event.as_ref(),
          },
        )
        .expect("pre stage"),
      1
    );

    // Plane A deletes t1 and deletes t2 in the same upcoming RelCdc page.
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, t1, false)
        .await
        .expect("del t1")
    );
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, t2, false)
        .await
        .expect("del t2")
    );
    sleep(Duration::from_millis(30));
    assert!(remote.gate_is_stale());

    // 1. Error on 2nd tenant read: whole RelCdc page must NOT confirm cursor or invalidate t1.
    kv.state.reset_counters();
    kv.state.fail_tenant_get_on_call.set(2);
    let err = remote
      .sync_gate_cdc()
      .await
      .expect_err("2nd tenant read fails");
    assert!(matches!(err, Error::Kv(_) | Error::Rel(_)));
    kv.state.fail_tenant_get_on_call.set(0);

    assert!(remote.gate_is_stale());
    assert!(matches!(
      remote.check_gate_fresh(t1),
      Err(Error::GateBlocked)
    ));
    assert!(!remote.cached_gate(t1).suspended);
    assert_eq!(
      remote.cached_tenant(t1).map(|m| m.tenant_id),
      Some(t1.get())
    );
    assert!(remote.has_rules(t1, EngineId::PG, false));

    // 2. Cancellation on 2nd tenant read: drop Future mid-page, cursor & caches remain unconfirmed.
    kv.state.reset_counters();
    kv.state.suspend_tenant_get_on_call.set(2);
    {
      let mut fut = pin!(remote.sync_gate_cdc());
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    kv.state.suspend_tenant_get_on_call.set(0);

    assert!(remote.gate_is_stale());
    assert!(!remote.cached_gate(t1).suspended);
    assert_eq!(
      remote.cached_tenant(t1).map(|m| m.tenant_id),
      Some(t1.get())
    );
    assert!(remote.has_rules(t1, EngineId::PG, false));

    // 3. Retry cleanly: both deleted tenants are invalidated and old rules no longer match.
    let applied = remote.sync_gate_cdc().await.expect("retry rel sync");
    assert_eq!(applied, 2);
    assert!(!remote.gate_is_stale());

    let gate1 = remote.check_gate_fresh(t1).expect("fresh gate 1");
    let gate2 = remote.check_gate_fresh(t2).expect("fresh gate 2");
    assert!(gate1.suspended && gate1.blocks_engine(EngineId::PG));
    assert!(gate2.suspended && gate2.blocks_engine(EngineId::PG));
    assert!(remote.cached_tenant(t1).is_none());
    assert!(remote.cached_tenant(t2).is_none());
    assert!(!remote.has_rules(t1, EngineId::PG, false));

    let mut post_sink = TestSink::default();
    let post_stage = remote.stage_in_txn(
      &mut post_sink,
      &TriggerCtx::new(21),
      &EventStageReq {
        origin_tenant_id: t1,
        occurred_ms: 200,
        occurrence_id: 2,
        input: event.as_ref(),
      },
    );
    assert!(matches!(post_stage, Err(ProtoErr::EmitFailed(_))));
    assert!(post_sink.puts.is_empty());

    // Subsequent empty poll keeps both gates blocked and cursor stable.
    assert_eq!(remote.sync_gate_cdc().await.expect("empty rel sync"), 0);
    assert!(
      remote
        .check_gate_fresh(t1)
        .expect("still blocked")
        .suspended
    );
  }));
}

#[test]
fn if171_cdc_delete_without_rule_cache_duplicate_events_and_sibling_isolation() {
  block_on(Box::pin(async {
    use anydb_spi_tenant::LeaseRenewSpi;

    let kv = HookKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-norule-1", None)
      .await
      .expect("t1");
    let t2_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if171-norule-2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2");
    let child_meta = hot
      .create_tenant(TenantId::ROOT, t1, "if171-norule-child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("child");

    hot
      .register_rule(&RuleArgs {
        caller: &session(t2, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/keep#write",
        target_fn_path: "worker/keep",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("t2 rule");

    // Warm remote ONLY with `load_gate(child)` (populates gate_cache + meta_cache without rule_cache)
    // and prepare sibling t2 with an active connection lease.
    let remote = TenantPlane::new(kv.clone()).expect("remote plane");
    remote.set_stale_limit(Duration::from_millis(25));
    let _ = remote.load_gate(child).await.expect("load child gate only");
    let _ = remote.load_gate(t1).await.expect("load t1 gate only");
    remote.prepare_tenant(t2).await.expect("warm t2");
    let abort_t2 = AbortSource::new();
    let tok_t2 = abort_t2.token();
    let _lease_t2 = remote
      .acquire_conn_lease(&auth_lookup(t2, 1, EngineId::PG), None, &tok_t2)
      .await
      .expect("t2 lease");
    let _ = remote.sync_gate_cdc().await.expect("initial sync");

    // Drain raw CDC cursor, then suspend + delete child and delete t1 on hot.
    let mut after = CdcCursor::ZERO;
    loop {
      let page = kv.poll_cdc(after, 1024, None).await.expect("drain");
      after = page.next_cursor;
      if !page.has_more {
        break;
      }
    }
    let _ = hot
      .set_suspended(TenantId::ROOT, t1, true)
      .await
      .expect("suspend t1");
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, child, false)
        .await
        .expect("del child")
    );
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, t1, false)
        .await
        .expect("del t1")
    );
    let page = kv
      .poll_cdc(after, 1024, None)
      .await
      .expect("poll delete cdc");

    // Duplicate the CDC events in a single slice and also fail on 2nd tenant read first:
    // rollback must preserve t1/child and retry must retire both without disturbing t2.
    let mut dup_events = page.event_li.clone();
    dup_events.extend(page.event_li.clone());
    kv.state.reset_counters();
    kv.state.fail_tenant_get_on_call.set(2);
    assert!(matches!(
      remote.apply_cdc(&dup_events).await,
      Err(Error::Kv(_))
    ));
    kv.state.fail_tenant_get_on_call.set(0);
    assert!(remote.cached_tenant(t1).is_some());

    let applied = remote
      .apply_cdc(&dup_events)
      .await
      .expect("dedup apply_cdc");
    assert_eq!(applied, 2);
    // Applying the exact same duplicate delete batch again is idempotent (0 mutations, still blocked).
    assert_eq!(
      remote
        .apply_cdc(&dup_events)
        .await
        .expect("repeat apply_cdc"),
      0
    );

    assert!(remote.check_gate_fresh(t1).expect("t1 gate").suspended);
    assert!(
      remote
        .check_gate_fresh(child)
        .expect("child gate")
        .suspended
    );
    assert!(remote.cached_tenant(t1).is_none());
    assert!(remote.cached_tenant(child).is_none());
    assert!(matches!(remote.load_gate(t1).await, Err(Error::NotFound)));

    let abort = AbortSource::new();
    let tok = abort.token();
    let t1_hint = format!("#{}", t1.get());
    let auth_req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some(&t1_hint),
      sni_host: None,
      principal_name: "root",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    assert_eq!(
      remote.resolve_auth(&auth_req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );

    // Sibling t2's gate, rules, and active connection lease remain completely intact.
    assert!(!remote.check_gate_fresh(t2).expect("t2 gate").suspended);
    assert!(remote.has_rules(t2, EngineId::PG, false));
    assert_eq!(remote.lease_cnt(), 1);
  }));
}
