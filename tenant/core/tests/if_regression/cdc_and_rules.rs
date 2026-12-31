//! Regression tests for IF60, IF64, IF69, and IF70.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{thread::sleep, time::Instant};

use anydb_spi_proto::{EventEmitSpi, EventStageReq, ProtoErr};
use anydb_spi_tenant::{CapMask, EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane};

use crate::helpers::{HookKvStore, TestSink, block_on, join2, outbox_envelopes, session};

#[test]
fn if60_cdc_cursor_and_last_sync_do_not_advance_on_error_or_cancel() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t1", None)
      .await
      .expect("t1");
    let t2_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");

    let remote = TenantPlane::new(kv.clone()).expect("remote plane");
    remote.set_stale_limit(Duration::from_millis(25));
    let _ = remote.load_gate(t1).await.expect("warm t1 gate");
    let _ = remote.load_gate(t2).await.expect("warm t2 gate");
    let _ = remote.load_rules(t1).await.expect("warm t1 rules");
    let _ = remote.load_rules(t2).await.expect("warm t2 rules");
    let _ = remote.sync_gate_cdc().await.expect("initial sync");

    // Produce two tenant CDC changes before remote polls next:
    // t1 suspended = true, t2 rule registration (which updates t2 metadata row).
    let _ = hot
      .set_suspended(TenantId::ROOT, t1, true)
      .await
      .expect("freeze t1");
    hot
      .register_rule(&RuleArgs {
        caller: &session(t2, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/t2",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("t2 rule");

    sleep(Duration::from_millis(30));
    assert!(remote.gate_is_stale());

    // Fail the 2nd rule scan (for t2) while t1 + t2 are in the same CDC batch.
    kv.state.reset_counters();
    kv.state.fail_rule_scan_on_call.set(2);
    let err = remote.sync_gate_cdc().await.expect_err("mid-page error");
    assert!(matches!(err, Error::Kv(_) | Error::Rel(_)));
    kv.state.fail_rule_scan_on_call.set(0);

    // Cursor and last_cdc_sync must NOT have advanced: gate stays fail-closed and t2 has no rule yet.
    assert!(remote.gate_is_stale());
    assert!(matches!(
      remote.check_gate_fresh(t1),
      Err(Error::GateBlocked)
    ));
    assert!(!remote.has_rules(t2, EngineId::PG, false));

    // Now test Future cancellation mid-page while waiting on the 2nd rule scan.
    kv.state.reset_counters();
    kv.state.suspend_rule_scan_on_call.set(2);
    {
      let mut fut = pin!(remote.sync_gate_cdc());
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      // Drop `fut` intentionally to simulate task cancellation!
    }
    kv.state.suspend_rule_scan_on_call.set(0);
    assert!(remote.gate_is_stale());
    assert!(!remote.has_rules(t2, EngineId::PG, false));

    // Retry sync cleanly without error/cancel: applies both t1 freeze and t2 rule & refreshes freshness.
    let applied = remote.sync_gate_cdc().await.expect("retry sync");
    assert_eq!(applied, 2);
    assert!(!remote.gate_is_stale());
    assert!(remote.check_gate_fresh(t1).expect("fresh").suspended);
    assert!(remote.has_rules(t2, EngineId::PG, false));

    // Empty follow-up poll preserves state cleanly.
    let empty_applied = remote.sync_gate_cdc().await.expect("empty sync");
    assert_eq!(empty_applied, 0);
    assert!(remote.cached_gate(t1).suspended);
    assert!(remote.has_rules(t2, EngineId::PG, false));
  }));
}

#[test]
fn if64_rule_retry_policy_validation_and_outbox_propagation() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "c64", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");

    // max_attempts = 0 must be rejected at register_rule boundary.
    let zero_err = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/orders#insert",
        target_fn_path: "worker/zero",
        max_attempts: 0,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect_err("zero max_attempts rejected");
    assert!(matches!(zero_err, Error::Spi(_) | Error::InvalidRow(_)));

    let rule = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/orders#insert",
        target_fn_path: "worker/retry",
        max_attempts: 2,
        base_backoff_ms: 250,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("register rule");
    assert_eq!(rule.max_attempts, 2);
    assert_eq!(rule.base_backoff_ms, 250);

    // Verify both warm plane and freshly loaded cold plane carry (2, 250) into OutboxEnvelope.
    let cold = TenantPlane::new(kv).expect("cold plane");
    cold.prepare_tenant(child).await.expect("prepare");
    let loaded = cold.load_rules(child).await.expect("load rules");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].max_attempts, 2);
    assert_eq!(loaded[0].base_backoff_ms, 250);

    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/orders".to_owned(),
      event_kind: "insert".to_owned(),
      payload: b"body".to_vec(),
    };
    let mut sink = TestSink::default();
    let count = cold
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
    assert_eq!(count, 1);
    let env_li = outbox_envelopes(&sink);
    assert_eq!(env_li.len(), 1);
    assert_eq!(env_li[0].1.max_attempts, 2);
    assert_eq!(env_li[0].1.base_backoff_ms, 250);
  }));
}

#[test]
fn if69_paginated_rule_loading_at_1024_1025_2049_and_page_error_guard() {
  block_on(Box::pin(async {
    let started = Instant::now();
    for total in [1024usize, 1025, 2049] {
      let kv = HookKvStore::new();
      let hot = TenantPlane::new(kv.clone()).expect("hot");
      hot.bootstrap_root(EngineMask::ALL).await.expect("root");
      let child_meta = hot
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "bulk", None)
        .await
        .expect("child");
      let child = TenantId::new(child_meta.tenant_id).expect("id");
      let caller = session(child, 1, EngineId::PG);

      kv.state.reset_counters();
      for idx in 0..total {
        let is_last = idx + 1 == total;
        let source = if is_last {
          "pg/target#write"
        } else {
          "pg/other#noop"
        };
        let rule = hot
          .register_rule(&RuleArgs {
            caller: &caller,
            scope: EventScope::SelfOnly,
            engine_id: EngineId::PG,
            source_pattern: source,
            target_fn_path: "worker/target",
            max_attempts: 3,
            base_backoff_ms: 100,
            max_depth: 0,
            is_alert_rule: false,
          })
          .await
          .expect("register bulk rule");
        if !is_last {
          hot
            .set_rule_enabled(child, rule.rule_id, false)
            .await
            .expect("disable non-target");
        }
      }
      assert_eq!(
        kv.state.rule_scan_calls.get(),
        0,
        "coherent hot plane bulk rule setup must not scan rules per mutation"
      );

      // Check hot cache & cold load_rules both see all `total` rules and match only the last rule.
      kv.state.reset_counters();
      let cold = TenantPlane::new(kv.clone()).expect("cold");
      cold.prepare_tenant(child).await.expect("prepare");
      let loaded = cold.load_rules(child).await.expect("cold load rules");
      assert_eq!(loaded.len(), total, "must load all {total} rules");
      assert!(
        kv.state.max_rule_scan_limit.get() <= 1024,
        "scan page limit must stay bounded <= 1024"
      );
      assert!(cold.has_rules(child, EngineId::PG, false));

      let event = EventInput {
        engine_id: EngineId::PG,
        source_path: "pg/target".to_owned(),
        event_kind: "write".to_owned(),
        payload: b"ok".to_vec(),
      };
      for plane_ref in [&hot, &cold] {
        let mut sink = TestSink::default();
        let matched = plane_ref
          .stage_in_txn(
            &mut sink,
            &TriggerCtx::new(88),
            &EventStageReq {
              origin_tenant_id: child,
              occurred_ms: 500,
              occurrence_id: 2,
              input: event.as_ref(),
            },
          )
          .expect("stage");
        assert_eq!(matched, 1);
        assert_eq!(outbox_envelopes(&sink).len(), 1);
      }

      // For multi-page sets (>= 1025), page-2 error must NOT leave partial rules cached.
      if total > 1024 {
        let cold2 = TenantPlane::new(kv.clone()).expect("cold2");
        let _ = cold2.load_gate(child).await.expect("warm gate only");
        kv.state.reset_counters();
        kv.state.fail_rule_scan_on_call.set(2);
        assert!(matches!(cold2.load_rules(child).await, Err(Error::Kv(_))));
        kv.state.fail_rule_scan_on_call.set(0);

        let mut sink = TestSink::default();
        // Rule cache should still be unpopulated so staging does not fire on partial rules.
        let staged = cold2.stage_in_txn(
          &mut sink,
          &TriggerCtx::new(89),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 501,
            occurrence_id: 3,
            input: event.as_ref(),
          },
        );
        assert!(
          matches!(staged, Ok(0) | Err(ProtoErr::EmitFailed(_))),
          "partial cache must not serve incomplete rules: got {staged:?}"
        );
        assert_eq!(cold2.load_rules(child).await.expect("retry").len(), total);
      }
    }
    // Debug builds run this heavy pagination case concurrently with the rest of
    // the suite on weak cores, so allow extra scheduling jitter there.
    let budget = if cfg!(debug_assertions) {
      Duration::from_secs(5)
    } else {
      Duration::from_secs(2)
    };
    assert!(
      started.elapsed() < budget,
      "if69_paginated must stay near sub-second, elapsed={:?}",
      started.elapsed()
    );
  }));
}

#[test]
fn if70_concurrent_freeze_vs_rule_and_quota_never_loses_freeze() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane_a = TenantPlane::new(kv.clone()).expect("plane_a");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "iso", None)
      .await
      .expect("tenant");
    let target = TenantId::new(t_meta.tenant_id).expect("id");
    let plane_b = TenantPlane::new(kv.clone()).expect("plane_b");
    plane_b.prepare_tenant(target).await.expect("warm b");

    // Order 1: rule commit yields right before commit while set_suspended commits first.
    kv.state
      .yield_before_commit_table
      .set(Some(sys_table_id::TENANT.get()));
    let mut sess = session(target, 1, EngineId::PG);
    sess.cap_mask = CapMask::ALL;
    let rule_args = RuleArgs {
      caller: &sess,
      scope: EventScope::SelfOnly,
      engine_id: EngineId::PG,
      source_pattern: "pg/db#write",
      target_fn_path: "worker/f",
      max_attempts: 2,
      base_backoff_ms: 100,
      max_depth: 0,
      is_alert_rule: false,
    };
    let (res_rule, res_freeze) = join2(
      plane_a.register_rule(&rule_args),
      plane_b.set_suspended(TenantId::ROOT, target, true),
    )
    .await;
    kv.state.yield_before_commit_table.set(None);
    // Either one won and committed cleanly while loser returned Conflict; freeze MUST be durable.
    assert!(res_rule.is_ok() || res_freeze.is_ok());
    let fresh = TenantPlane::new(kv.clone()).expect("fresh");
    let meta = fresh
      .load_tenant(target)
      .await
      .expect("load")
      .expect("exists");
    if res_freeze.is_ok() {
      assert!(
        meta.suspended,
        "concurrent rule write must not overwrite frozen state"
      );
    }

    // Resume and test opposite commit order: quota update vs freeze.
    let _ = plane_b
      .set_suspended(TenantId::ROOT, target, false)
      .await
      .expect("unfreeze");
    kv.state
      .yield_before_commit_table
      .set(Some(sys_table_id::TENANT.get()));
    let (res_freeze2, res_quota) = join2(
      plane_a.set_suspended(TenantId::ROOT, target, true),
      plane_b.mutate_tenant(TenantId::ROOT, target, |m| m.child_limit = 7),
    )
    .await;
    kv.state.yield_before_commit_table.set(None);
    assert!(res_freeze2.is_ok() || res_quota.is_ok());
    let meta2 = fresh
      .load_tenant(target)
      .await
      .expect("load2")
      .expect("exists");
    if res_freeze2.is_ok() {
      assert!(
        meta2.suspended,
        "freeze must not be clobbered by quota mutation"
      );
    }

    // Failed rule commit must leave cached gate bits and rules untouched.
    let before_has_s3 = plane_a.has_rules(target, EngineId::S3, false);
    kv.state
      .fail_commit_once_on_table
      .set(Some(sys_table_id::TRIGGER_RULE.get()));
    let err = plane_a
      .register_rule(&RuleArgs {
        caller: &session(target, 1, EngineId::S3),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#put",
        target_fn_path: "worker/s3",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect_err("injected rule commit fail");
    assert!(matches!(err, Error::Kv(_) | Error::Rel(_)));
    assert_eq!(
      plane_a.has_rules(target, EngineId::S3, false),
      before_has_s3
    );
  }));
}
