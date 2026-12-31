//! Regression tests for IF67, IF115, and IF133 rule dispatch, validation, and cache coherence.

use anydb_spi_proto::{EventEmitSpi, EventStageReq, ProtoErr};
use anydb_spi_tenant::{EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane, validate_trigger_rule_row};

use crate::helpers::{HookKvStore, TestSink, block_on, join2, outbox_envelopes, session};

#[test]
fn if115_distinct_occurrence_id_preserves_events_and_exact_mail_rules_match() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if115-mail", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    let caller = session(tid, 1, EngineId::MAIL);

    // Register exact mail rules (no duplicate #kind on source_path) + wildcard rule.
    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/example.com/user#receive",
        target_fn_path: "worker/on-recv",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("exact receive rule");
    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/example.com/user#send",
        target_fn_path: "worker/on-send",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("exact send rule");
    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/other.example/dest@other.example#send",
        target_fn_path: "worker/on-fwd",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("exact fwd rule");
    plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::MAIL,
        source_pattern: "mail/*",
        target_fn_path: "worker/on-any",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("wildcard rule");

    let warm = TenantPlane::new(kv.clone()).expect("warm");
    warm.prepare_tenant(tid).await.expect("prepare");

    // Exact receive matches on-recv + wildcard (never on-send), wrong kind produces 0 exact match.
    let recv_input = EventInput {
      engine_id: EngineId::MAIL,
      source_path: "mail/example.com/user".to_owned(),
      event_kind: "receive".to_owned(),
      payload: b"in".to_vec(),
    };
    let mut recv_sink = TestSink::default();
    let recv_cnt = warm
      .stage_in_txn(
        &mut recv_sink,
        &TriggerCtx::new(10),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 1_700_000_000_000,
          occurrence_id: 101,
          input: recv_input.as_ref(),
        },
      )
      .expect("stage recv");
    assert_eq!(recv_cnt, 2);
    let recv_envs = outbox_envelopes(&recv_sink);
    assert!(
      recv_envs
        .iter()
        .any(|(_, e)| e.target_module == "worker/on-recv")
    );
    assert!(
      recv_envs
        .iter()
        .any(|(_, e)| e.target_module == "worker/on-any")
    );
    assert!(
      !recv_envs
        .iter()
        .any(|(_, e)| e.target_module == "worker/on-send")
    );

    // Frozen clock, identical trace_id/path/kind, 2 distinct outbox_ids -> 2 distinct event_ids!
    let send_input = EventInput {
      engine_id: EngineId::MAIL,
      source_path: "mail/example.com/user".to_owned(),
      event_kind: "send".to_owned(),
      payload: b"out".to_vec(),
    };
    let frozen_ms = 1_700_000_000_555;
    let shared_ctx = TriggerCtx {
      trace_id: 999,
      hop_depth: 1,
    };
    let mut send_sink = TestSink::default();
    let c1 = warm
      .stage_in_txn(
        &mut send_sink,
        &shared_ctx,
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: frozen_ms,
          occurrence_id: 201,
          input: send_input.as_ref(),
        },
      )
      .expect("send 1");
    let c2 = warm
      .stage_in_txn(
        &mut send_sink,
        &shared_ctx,
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: frozen_ms,
          occurrence_id: 202,
          input: send_input.as_ref(),
        },
      )
      .expect("send 2");
    assert_eq!(c1, 2);
    assert_eq!(c2, 2);
    let send_envs = outbox_envelopes(&send_sink);
    assert_eq!(send_envs.len(), 4);
    let send_rule_ids: Vec<u64> = send_envs
      .iter()
      .filter(|(_, e)| e.target_module == "worker/on-send")
      .map(|(entry, _)| entry.event_id)
      .collect();
    assert_eq!(send_rule_ids.len(), 2);
    assert_ne!(send_rule_ids[0], send_rule_ids[1]);

    // Retrying the exact same occurrence_id yields the exact same event_id.
    let mut retry_sink = TestSink::default();
    warm
      .stage_in_txn(
        &mut retry_sink,
        &shared_ctx,
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: frozen_ms,
          occurrence_id: 201,
          input: send_input.as_ref(),
        },
      )
      .expect("retry send 1");
    let retry_id = outbox_envelopes(&retry_sink)
      .into_iter()
      .find(|(_, e)| e.target_module == "worker/on-send")
      .map(|(entry, _)| entry.event_id)
      .expect("retry send entry");
    assert_eq!(retry_id, send_rule_ids[0]);

    // Forward exact rule matches without #send suffix on source_path.
    let fwd_input = EventInput {
      engine_id: EngineId::MAIL,
      source_path: "mail/other.example/dest@other.example".to_owned(),
      event_kind: "send".to_owned(),
      payload: b"fwd".to_vec(),
    };
    let mut fwd_sink = TestSink::default();
    assert_eq!(
      warm
        .stage_in_txn(
          &mut fwd_sink,
          &TriggerCtx::new(77),
          &EventStageReq {
            origin_tenant_id: tid,
            occurred_ms: frozen_ms,
            occurrence_id: 301,
            input: fwd_input.as_ref(),
          },
        )
        .expect("fwd"),
      2
    );
    let fwd_envs = outbox_envelopes(&fwd_sink);
    assert!(
      fwd_envs
        .iter()
        .any(|(_, e)| e.target_module == "worker/on-fwd")
    );
  }));
}

#[test]
fn if67_register_rule_rejects_undispatchable_target_paths_and_normalizes_valid_paths() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if67-rules", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    let caller = session(tid, 1, EngineId::PG);

    // Register one valid path with leading/trailing slashes -> canonicalized at write boundary.
    let valid_rule = plane
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/orders#insert",
        target_fn_path: "  /worker/clean/  ",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("valid canonicalizable path");
    assert_eq!(valid_rule.target_path, "worker/clean");

    let before_meta = plane.load_tenant(tid).await.expect("load").expect("tenant");
    for bad_path in [
      "",
      "   ",
      "/",
      "///",
      "  ///  ",
      "a/../b",
      "../secret",
      "a/./b",
      "a//b",
      "a\\b",
      "bad\npath",
      "bad\x7fpath",
    ] {
      let err = plane
        .register_rule(&RuleArgs {
          caller: &caller,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::S3,
          source_pattern: "s3/*#put",
          target_fn_path: bad_path,
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await
        .expect_err("invalid target_fn_path must be rejected");
      assert!(matches!(err, Error::InvalidRow(_)));

      let mut dml_row = valid_rule.clone();
      dml_row.target_path = bad_path.to_owned();
      assert!(matches!(
        validate_trigger_rule_row(&dml_row),
        Err(Error::InvalidRow(_))
      ));
    }

    // Rule count, gate bits, and outbox staging remain unchanged after rejected writes.
    assert_eq!(plane.load_rules(tid).await.expect("rules").len(), 1);
    let after_meta = plane
      .load_tenant(tid)
      .await
      .expect("load after")
      .expect("tenant");
    assert_eq!(
      after_meta.has_local_rule_mask,
      before_meta.has_local_rule_mask
    );
    assert!(!plane.has_rules(tid, EngineId::S3, false));

    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/orders".to_owned(),
      event_kind: "insert".to_owned(),
      payload: b"row".to_vec(),
    };
    let mut sink = TestSink::default();
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx::new(9),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 1000,
          occurrence_id: 1,
          input: event.as_ref(),
        },
      )
      .expect("stage");
    assert_eq!(staged, 1);
    let envs = outbox_envelopes(&sink);
    assert_eq!(envs.len(), 1);
    assert_eq!(envs[0].1.target_module, "worker/clean");
  }));
}

#[test]
fn if133_rule_mutations_avoid_full_scans_early_stop_and_keep_cache_coherent() {
  block_on(Box::pin(async {
    // 1. Consecutive enabled adds across 1024/1025/2049 boundaries trigger 0 rule scans,
    //    and cold-plane disables early-stop with linear total scanned rows.
    for total in [1024usize, 1025, 2049] {
      let kv = HookKvStore::new();
      let writer = TenantPlane::new(kv.clone()).expect("writer");
      writer.bootstrap_root(EngineMask::ALL).await.expect("root");
      let t_meta = writer
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "if133", None)
        .await
        .expect("tenant");
      let tid = TenantId::new(t_meta.tenant_id).expect("tid");
      let pg_caller = session(tid, 1, EngineId::PG);

      kv.state.reset_counters();
      let mut id_li = Vec::with_capacity(total);
      for idx in 0..total {
        let rule = writer
          .register_rule(&RuleArgs {
            caller: &pg_caller,
            scope: EventScope::SelfOnly,
            engine_id: EngineId::PG,
            source_pattern: if idx == 0 {
              "pg/first#write"
            } else {
              "pg/extra#write"
            },
            target_fn_path: "worker/pg",
            max_attempts: 2,
            base_backoff_ms: 50,
            max_depth: 0,
            is_alert_rule: false,
          })
          .await
          .expect("register");
        id_li.push(rule.rule_id);
      }
      assert_eq!(kv.state.rule_scan_calls.get(), 0);
      assert_eq!(kv.state.rule_scan_rows.get(), 0);
      assert!(writer.has_rules(tid, EngineId::PG, false));

      // A cold plane with NO rule_cache must NOT synthesize a partial baseline on write,
      // and must early-stop KV scans while keeping scanned rows linear in N.
      let cold_mut = TenantPlane::new(kv.clone()).expect("cold_mut");
      kv.state.reset_counters();
      let extra = cold_mut
        .register_rule(&RuleArgs {
          caller: &pg_caller,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::PG,
          source_pattern: "pg/cold#write",
          target_fn_path: "worker/pg",
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await
        .expect("cold register");
      assert_eq!(kv.state.rule_scan_calls.get(), 0);
      id_li.push(extra.rule_id);

      // Verify no partial baseline was synthesized into cold_mut's rule_cache.
      let mut partial_sink = TestSink::default();
      let stage_res = cold_mut.stage_in_txn(
        &mut partial_sink,
        &TriggerCtx::new(1),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 100,
          occurrence_id: 1,
          input: EventInput {
            engine_id: EngineId::PG,
            source_path: "pg/first".to_owned(),
            event_kind: "write".to_owned(),
            payload: Vec::new(),
          }
          .as_ref(),
        },
      );
      assert!(
        matches!(stage_res, Err(ProtoErr::EmitFailed(_))),
        "unloaded cache must remain absent instead of partial: {stage_res:?}"
      );

      // Disable all rules except id_li[0] on cold_mut (each hits id_li[0] on page 0 -> early stop!).
      kv.state.reset_counters();
      for &rid in &id_li[1..] {
        assert!(
          cold_mut
            .set_rule_enabled(tid, rid, false)
            .await
            .expect("disable")
        );
      }
      assert_eq!(kv.state.rule_scan_calls.get(), id_li.len() - 1);
      assert!(
        kv.state.rule_scan_rows.get() <= (id_li.len() - 1) * 8,
        "early-stop scan rows {} exceeded linear bound at total={total}",
        kv.state.rule_scan_rows.get()
      );
      assert!(cold_mut.has_rules(tid, EngineId::PG, false));

      // Removing an already disabled rule scans 0 rows.
      kv.state.reset_counters();
      assert!(
        cold_mut
          .remove_rule(tid, id_li[1])
          .await
          .expect("remove disabled")
      );
      assert_eq!(kv.state.rule_scan_calls.get(), 0);

      // Disabling the LAST enabled rule scans and clears the PG gate bit.
      kv.state.reset_counters();
      assert!(
        cold_mut
          .set_rule_enabled(tid, id_li[0], false)
          .await
          .expect("disable last")
      );
      assert!(kv.state.rule_scan_calls.get() >= 1);
      assert!(!cold_mut.has_rules(tid, EngineId::PG, false));

      // Re-enable one and verify cold reload + refresh_rule_flags agree.
      assert!(
        cold_mut
          .set_rule_enabled(tid, id_li[0], true)
          .await
          .expect("re-enable")
      );
      assert!(cold_mut.has_rules(tid, EngineId::PG, false));
      assert!(
        cold_mut
          .remove_rule(tid, id_li[0])
          .await
          .expect("remove last enabled")
      );
      assert!(!cold_mut.has_rules(tid, EngineId::PG, false));

      let verifier = TenantPlane::new(kv.clone()).expect("verifier");
      let meta_before = verifier
        .load_tenant(tid)
        .await
        .expect("load")
        .expect("meta");
      verifier.refresh_rule_flags(tid).await.expect("refresh");
      let meta_after = verifier
        .load_tenant(tid)
        .await
        .expect("load")
        .expect("meta");
      assert_eq!(
        meta_before.has_local_rule_mask,
        meta_after.has_local_rule_mask
      );
      assert_eq!(
        meta_before.has_subtree_sys_rule,
        meta_after.has_subtree_sys_rule
      );
    }

    // 2. Epoch drift invalidates stale cache, subtree SYS flag stays accurate, and concurrent
    //    register_rule vs set_rule_enabled conflict keeps gate consistent with full recompute.
    let kv = HookKvStore::new();
    let plane_a = TenantPlane::new(kv.clone()).expect("plane_a");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if133-conc", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");

    let r_pg = plane_a
      .register_rule(&RuleArgs {
        caller: &session(tid, 1, EngineId::PG),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/a#write",
        target_fn_path: "worker/pg",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("r_pg");
    let r_sys = plane_a
      .register_rule(&RuleArgs {
        caller: &session(tid, 1, EngineId::SYS),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*#create",
        target_fn_path: "worker/sys",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("r_sys");

    let plane_b = TenantPlane::new(kv.clone()).expect("plane_b");
    plane_b.prepare_tenant(tid).await.expect("warm b");

    // plane_b writes out-of-band relative to plane_a -> plane_a epoch drifts -> plane_a invalidates cache.
    let r_s3 = plane_b
      .register_rule(&RuleArgs {
        caller: &session(tid, 1, EngineId::S3),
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
      .expect("r_s3 on b");
    assert!(
      plane_a
        .set_rule_enabled(tid, r_pg.rule_id, false)
        .await
        .expect("disable pg on a")
    );
    assert!(!plane_a.has_rules(tid, EngineId::PG, false));
    assert!(plane_a.has_rules(tid, EngineId::S3, false));
    assert!(plane_a.has_rules(tid, EngineId::SYS, true));
    assert!(
      plane_a
        .load_tenant(tid)
        .await
        .expect("load")
        .expect("m")
        .has_subtree_sys_rule
    );

    // plane_a's stale rule_cache was invalidated (not kept partial), so staging fails closed until reload.
    let mut drift_sink = TestSink::default();
    assert!(matches!(
      plane_a.stage_in_txn(
        &mut drift_sink,
        &TriggerCtx::new(1),
        &EventStageReq {
          origin_tenant_id: tid,
          occurred_ms: 100,
          occurrence_id: 2,
          input: EventInput {
            engine_id: EngineId::S3,
            source_path: "s3/bucket".to_owned(),
            event_kind: "put".to_owned(),
            payload: Vec::new(),
          }
          .as_ref(),
        },
      ),
      Err(ProtoErr::EmitFailed(_))
    ));
    let _ = plane_a.load_rules(tid).await.expect("reload a");
    assert_eq!(plane_a.load_rules(tid).await.expect("len").len(), 3);

    // Concurrent race: register PG2 on plane_a vs remove S3 on plane_b.
    kv.state
      .yield_before_commit_table
      .set(Some(sys_table_id::TENANT.get()));
    let pg2_args = RuleArgs {
      caller: &session(tid, 1, EngineId::PG),
      scope: EventScope::SelfOnly,
      engine_id: EngineId::PG,
      source_pattern: "pg/b#write",
      target_fn_path: "worker/pg2",
      max_attempts: 2,
      base_backoff_ms: 50,
      max_depth: 0,
      is_alert_rule: false,
    };
    let (res_add, res_rem) = join2(
      plane_a.register_rule(&pg2_args),
      plane_b.remove_rule(tid, r_s3.rule_id),
    )
    .await;
    kv.state.yield_before_commit_table.set(None);
    assert!(
      (res_add.is_ok() && matches!(res_rem, Err(Error::Conflict)))
        || (matches!(res_add, Err(Error::Conflict)) && res_rem.is_ok()),
      "concurrent tenant rule mutation must resolve with one winner and one Conflict: add={res_add:?} rem={res_rem:?}"
    );

    // Removing the last Subtree+SYS rule clears has_subtree_sys_rule, matching full recompute.
    let remover = TenantPlane::new(kv.clone()).expect("remover");
    assert!(
      remover
        .remove_rule(tid, r_sys.rule_id)
        .await
        .expect("remove sys")
    );
    let actual_meta = remover
      .load_tenant(tid)
      .await
      .expect("load")
      .expect("actual");
    assert!(!actual_meta.has_subtree_sys_rule);
    remover
      .refresh_rule_flags(tid)
      .await
      .expect("full recompute");
    let recomputed = remover
      .load_tenant(tid)
      .await
      .expect("load")
      .expect("recomputed");
    assert_eq!(
      actual_meta.has_local_rule_mask,
      recomputed.has_local_rule_mask
    );
    assert_eq!(
      actual_meta.has_subtree_sys_rule,
      recomputed.has_subtree_sys_rule
    );
  }));
}
