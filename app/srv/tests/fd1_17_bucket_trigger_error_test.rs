#![cfg(all(
  feature = "role-sql",
  any(feature = "role-cron", feature = "worker_workerd")
))]

use std::{cell::RefCell, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_obj_s3::{
  BucketEventReq, BucketNotifyDecl, BucketNotifyDeclConfig, BucketRegisterCtx,
  EVENT_MASK_COMPLETE_MULTIPART, EVENT_MASK_COPY, EVENT_MASK_DELETE,
  EVENT_MASK_DELETE_MARKER_CREATED, EVENT_MASK_POST, EVENT_MASK_PUT,
  EVENT_OBJECT_CREATED_COMPLETE_MULTIPART, EVENT_OBJECT_CREATED_COPY, EVENT_OBJECT_CREATED_POST,
  EVENT_OBJECT_CREATED_PUT, EVENT_OBJECT_REMOVED_DELETE,
  EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED, NotifyTargetKind, S3KeyFilter,
  ensure_bucket_resource, stage_bucket_event,
};
use anydb_rel_sys::{ResourceRow, TriggerErrorRecord, TriggerRuleRecord};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at};
use anydb_spi_tenant::{AuthSession, CapMask, EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, PrincipalId, RowScratch, SchemaId, TenantId,
};
use anydb_spi_worker::{FnPath, TriggerEvent, TriggerOutcome};
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{
  KvTriggerOutbox, SysErrorSink, TriggerDispatcher, TriggerOutbox, WorkerInvoker,
};
use hio::Runtime;

struct KvEventSink {
  txn: MemKvTxn,
  first_key: Option<Vec<u8>>,
}

impl EventTxnSink for KvEventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    if self.first_key.is_none() {
      self.first_key = Some(key.clone());
    }
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }
}

#[derive(Clone)]
struct RoutingInvoker {
  seen_modules: Rc<RefCell<Vec<String>>>,
}

impl WorkerInvoker for RoutingInvoker {
  async fn invoke_trigger(&self, path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
    let module = path.module.as_ref().to_owned();
    self.seen_modules.borrow_mut().push(module.clone());
    match module.as_str() {
      "ops/s3_ok" => TriggerOutcome::Ack,
      "ops/s3_retry" => TriggerOutcome::Retry {
        code: Box::from("EXEC_FAILED"),
        msg: Box::from("retry exhausted"),
      },
      _ => TriggerOutcome::Reject {
        code: Box::from("REJECTED"),
        msg: Box::from("terminal rejection"),
      },
    }
  }
}

async fn collect_rules(plane: &TenantPlane<MemKvStore>, tid: TenantId) -> Vec<TriggerRuleRecord> {
  let txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerRuleRecord::TABLE,
    )
    .await
    .expect("begin rules");
  let range = RowRange::all_in_shard(ShardKey::from_u64(tid.get()), 256);
  let mut scan = txn
    .scan(TriggerRuleRecord::TABLE, &range)
    .await
    .expect("scan rules");
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, 256).await.expect("next") > 0 {
    for raw in batch.iter() {
      out.push(
        decode_static_row_at::<TriggerRuleRecord>(
          TriggerRuleRecord::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        )
        .expect("rule"),
      );
    }
  }
  txn.rollback().await.expect("rollback rules");
  out
}

async fn collect_errors(plane: &TenantPlane<MemKvStore>, tid: TenantId) -> Vec<TriggerErrorRecord> {
  let txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .expect("begin errors");
  let range = RowRange::all_in_shard(ShardKey::from_u64(tid.get()), 256);
  let mut scan = txn
    .scan(sys_table_id::TRIGGER_ERROR, &range)
    .await
    .expect("scan errors");
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, 256).await.expect("next") > 0 {
    for raw in batch.iter() {
      out.push(
        decode_static_row_at::<TriggerErrorRecord>(
          TriggerErrorRecord::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        )
        .expect("err"),
      );
    }
  }
  txn.rollback().await.expect("rollback errors");
  out
}

struct StagedS3Event<'a> {
  tid: TenantId,
  bucket: &'a str,
  key: &'a str,
  event_kind: &'a str,
  trace_id: u64,
  commit_ts: u64,
}

async fn commit_staged_s3(
  kv: &MemKvStore,
  plane: &TenantPlane<MemKvStore>,
  outbox: &KvTriggerOutbox<MemKvStore>,
  ev: StagedS3Event<'_>,
) -> usize {
  let StagedS3Event {
    tid,
    bucket,
    key,
    event_kind,
    trace_id,
    commit_ts,
  } = ev;
  let mut sink = KvEventSink {
    txn: kv.begin(None).await.expect("begin kv txn"),
    first_key: None,
  };
  let ctx = TriggerCtx::new(trace_id);
  let staged = stage_bucket_event(
    plane,
    &mut sink,
    BucketEventReq {
      tenant_id: tid,
      bucket,
      object_key: key,
      event_kind,
      payload: b"{}".to_vec(),
      ctx: &ctx,
      commit_ts,
    },
  )
  .expect("stage bucket event");
  if let Some(key_bytes) = sink.first_key {
    let fence = kv.shard_fence(&key_bytes).expect("fence");
    sink.txn.commit(&[fence], None).await.expect("commit");
    outbox.notify_tenant_committed(tid);
  } else {
    sink.txn.rollback().await.expect("rollback");
  }
  staged
}

fn s3_decl(id: &str, event: &str, target: &str, max_attempts: u32) -> BucketNotifyDecl {
  BucketNotifyDecl {
    id: id.to_owned(),
    target_kind: NotifyTargetKind::CloudFunction,
    filter: S3KeyFilter {
      prefix: "in/".to_owned(),
      suffix: String::new(),
    },
    event_li: vec![event.to_owned()],
    target_fn_path: target.to_owned(),
    max_attempts,
    base_backoff_ms: 50,
    max_depth: 3,
  }
}

#[test]
fn fd1_17_s3_event_masks_record_errors_and_only_alert_rules_suppress_recursion() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "fd117_joint", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(child.tenant_id).expect("tid");
    let session = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("pid"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };

    // 1. Register bucket notification rules covering all 6 FD1_18 S3 event mask bits.
    let mut rel_txn = plane
      .rel()
      .begin(
        tid,
        DatabaseId::new(1),
        SchemaId::new(1),
        ResourceRow::TABLE,
      )
      .await
      .expect("begin rel");
    let evt_bkt = ensure_bucket_resource(plane.rel(), &mut rel_txn, tid, "default", "evt-bkt", 10)
      .await
      .expect("evt-bkt");
    let ok_bkt = ensure_bucket_resource(plane.rel(), &mut rel_txn, tid, "default", "ok-bkt", 10)
      .await
      .expect("ok-bkt");

    let reg_ctx = BucketRegisterCtx {
      caller: &session,
      owner: tid,
      namespace: "default",
      now_ms: 20,
    };
    let s3_fail_rules = BucketNotifyDeclConfig {
      bucket: String::from("evt-bkt"),
      rule_li: vec![
        s3_decl("r-put", EVENT_OBJECT_CREATED_PUT, "/ops/s3_retry", 2),
        s3_decl("r-post", EVENT_OBJECT_CREATED_POST, "/ops/s3_reject", 1),
        s3_decl("r-copy", EVENT_OBJECT_CREATED_COPY, "/ops/s3_reject", 1),
        s3_decl(
          "r-mp",
          EVENT_OBJECT_CREATED_COMPLETE_MULTIPART,
          "/ops/s3_reject",
          1,
        ),
        s3_decl("r-del", EVENT_OBJECT_REMOVED_DELETE, "/ops/s3_reject", 1),
        s3_decl(
          "r-dm",
          EVENT_OBJECT_REMOVED_DELETE_MARKER_CREATED,
          "/ops/s3_reject",
          1,
        ),
      ],
    }
    .register_for_bucket(
      plane.rel(),
      &mut rel_txn,
      &reg_ctx,
      (evt_bkt.resource_id, evt_bkt.incarnation),
      &[],
    )
    .await
    .expect("register evt-bkt");
    let _ok_rule = BucketNotifyDeclConfig {
      bucket: String::from("ok-bkt"),
      rule_li: vec![s3_decl("r-ok", EVENT_OBJECT_CREATED_PUT, "/ops/s3_ok", 1)],
    }
    .register_for_bucket(
      plane.rel(),
      &mut rel_txn,
      &reg_ctx,
      (ok_bkt.resource_id, ok_bkt.incarnation),
      &[],
    )
    .await
    .expect("register ok-bkt");
    rel_txn.commit().await.expect("commit bucket rules");

    // 2. Register one generic non-alert rule and one true alert rule on the same tenant.
    let pg_rule = plane
      .register_rule(&RuleArgs {
        caller: &AuthSession {
          engine_id: EngineId::PG,
          ..session.clone()
        },
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/orders#insert",
        target_fn_path: "/ops/pg_fail",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("register pg rule");
    let alert_rule = plane
      .register_rule(&RuleArgs {
        caller: &AuthSession {
          engine_id: EngineId::SYS,
          ..session.clone()
        },
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "/ops/alert_fail",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: true,
      })
      .await
      .expect("register alert rule");

    let stored_rules = collect_rules(&plane, tid).await;
    assert_eq!(stored_rules.len(), 9);
    let fail_s3_masks = s3_fail_rules
      .iter()
      .fold(0_u64, |acc, r| acc | r.event_mask);
    assert_eq!(
      fail_s3_masks,
      EVENT_MASK_PUT
        | EVENT_MASK_POST
        | EVENT_MASK_COPY
        | EVENT_MASK_COMPLETE_MULTIPART
        | EVENT_MASK_DELETE
        | EVENT_MASK_DELETE_MARKER_CREATED
    );
    assert!(s3_fail_rules.iter().all(|r| !r.is_alert_rule));
    assert_eq!(pg_rule.event_mask, 0);
    assert!(!pg_rule.is_alert_rule);
    assert_eq!(alert_rule.event_mask, 0);
    assert!(alert_rule.is_alert_rule);

    // 3. Warm rule cache and stage all 6 S3 operations, ok S3 put, PG insert, and SYS events.
    plane.prepare_tenant(tid).await.expect("prepare tenant");
    let outbox = KvTriggerOutbox::new(kv.clone());
    for (idx, kind) in [
      "put",
      "post",
      "copy",
      "complete_multipart",
      "delete",
      "delete_marker_created",
    ]
    .into_iter()
    .enumerate()
    {
      let staged = commit_staged_s3(
        &kv,
        &plane,
        &outbox,
        StagedS3Event {
          tid,
          bucket: "evt-bkt",
          key: "in/obj.bin",
          event_kind: kind,
          trace_id: 101 + idx as u64,
          commit_ts: 1000,
        },
      )
      .await;
      assert_eq!(staged, 1, "must stage {kind}");
    }
    assert_eq!(
      commit_staged_s3(
        &kv,
        &plane,
        &outbox,
        StagedS3Event {
          tid,
          bucket: "ok-bkt",
          key: "in/ok.bin",
          event_kind: "put",
          trace_id: 107,
          commit_ts: 1000,
        },
      )
      .await,
      1
    );

    // Stage generic PG event and non-error SYS event (matches alert rule), plus sys/trigger_error.
    for (eng, src, kind, trace, want) in [
      (EngineId::PG, "pg/orders", "insert", 108_u64, 1_usize),
      (EngineId::SYS, "sys/quota", "warn", 109, 1),
      (EngineId::SYS, "sys/trigger_error", "error", 110, 0),
    ] {
      let mut sink = KvEventSink {
        txn: kv.begin(None).await.expect("begin sys/pg"),
        first_key: None,
      };
      let ctx = TriggerCtx::new(trace);
      let input = EventInput {
        engine_id: eng,
        source_path: src.to_owned(),
        event_kind: kind.to_owned(),
        payload: Vec::new(),
      };
      let staged = plane
        .stage_in_txn(
          &mut sink,
          &ctx,
          &EventStageReq {
            origin_tenant_id: tid,
            occurred_ms: 1000,
            occurrence_id: trace,
            input: input.as_ref(),
          },
        )
        .expect("stage");
      assert_eq!(staged, want, "unexpected staged count for {src}");
      if let Some(key_bytes) = sink.first_key {
        let fence = kv.shard_fence(&key_bytes).expect("fence");
        sink.txn.commit(&[fence], None).await.expect("commit");
        outbox.notify_tenant_committed(tid);
      } else {
        sink.txn.rollback().await.expect("rollback");
      }
    }

    // 4. Dispatch through TriggerDispatcher + SysErrorSink and verify error table separation.
    let seen = Rc::new(RefCell::new(Vec::new()));
    let disp = TriggerDispatcher::new(
      outbox.clone(),
      RoutingInvoker {
        seen_modules: Rc::clone(&seen),
      },
      SysErrorSink::new(kv.clone()),
    );
    let pass1 = disp.dispatch_once(1000, 32).await.expect("dispatch 1");
    assert_eq!(pass1.polled, 9);
    assert_eq!(pass1.delivered, 1);
    assert_eq!(pass1.retried, 1);
    assert_eq!(pass1.terminal_failed, 7);
    assert_eq!(pass1.alert_loop_suppressed, 1);

    let pass2 = disp.dispatch_once(1060, 32).await.expect("dispatch 2");
    assert_eq!(pass2.polled, 1);
    assert_eq!(pass2.terminal_failed, 1);
    assert_eq!(pass2.alert_loop_suppressed, 0);

    let errors = collect_errors(&plane, tid).await;
    assert_eq!(
      errors.len(),
      7,
      "all 6 S3 event mask failures + 1 PG failure must write trigger_error"
    );
    for rule in &s3_fail_rules {
      assert!(
        errors.iter().any(|e| e.rule_id == rule.rule_id),
        "missing trigger_error row for S3 rule {} ({})",
        rule.rule_id,
        rule.source_prefix
      );
    }
    assert!(errors.iter().any(|e| e.rule_id == pg_rule.rule_id));
    assert!(!errors.iter().any(|e| e.rule_id == alert_rule.rule_id));

    // 5. Claim, cancel before completion, and reopen scheduler: terminal error is never duplicated.
    assert_eq!(
      commit_staged_s3(
        &kv,
        &plane,
        &outbox,
        StagedS3Event {
          tid,
          bucket: "evt-bkt",
          key: "in/reopen.bin",
          event_kind: "copy",
          trace_id: 200,
          commit_ts: 2000,
        },
      )
      .await,
      1
    );
    let ready = outbox.poll_ready(2000, 8).await.expect("poll ready");
    assert_eq!(ready.len(), 1);
    let claimed = outbox.claim(&ready[0], 2000, 100).await.expect("claim");
    assert!(claimed.is_some());
    drop(disp);
    drop(outbox);

    let reopened_outbox = KvTriggerOutbox::new(kv.clone());
    let reopened_disp = TriggerDispatcher::new(
      reopened_outbox,
      RoutingInvoker {
        seen_modules: Rc::clone(&seen),
      },
      SysErrorSink::new(kv.clone()),
    );
    assert_eq!(
      reopened_disp
        .dispatch_once(2050, 8)
        .await
        .expect("while leased")
        .polled,
      0
    );
    let after_reopen = reopened_disp
      .dispatch_once(2150, 8)
      .await
      .expect("after lease expiry");
    assert_eq!(after_reopen.polled, 1);
    assert_eq!(after_reopen.terminal_failed, 1);
    assert_eq!(after_reopen.alert_loop_suppressed, 0);
    assert_eq!(collect_errors(&plane, tid).await.len(), 8);
  }));
}
