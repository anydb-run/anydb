//! Regression tests for IF249: write-only `EventTxnSink`, loop-limit error staging,
//! write-failure rollback without event leaks, and business-delete event emission.

use core::{
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{
  CdcCursor, CdcSource, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{AuthSession, CapMask, EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceId, PrincipalId, RowScratch, TenantId};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RuleArgs, TenantPlane};

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn session(tenant_id: TenantId, engine_id: EngineId) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(1).expect("non-zero principal"),
    engine_id,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

fn push_fence(store: &MemKvStore, fence_li: &mut Vec<ShardFence>, key: &[u8]) -> ProtoResult<()> {
  let fence = store
    .shard_fence(key)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
  if !fence_li
    .iter()
    .any(|existing| existing.shard == fence.shard)
  {
    fence_li.push(fence);
  }
  Ok(())
}

struct TxnEventSink<'a, T: KvTxn> {
  store: &'a MemKvStore,
  txn: &'a mut T,
  fence_li: &'a mut Vec<ShardFence>,
  staged_key_li: Vec<Vec<u8>>,
  fail_on_put: Option<usize>,
  put_cnt: usize,
}

impl<'a, T: KvTxn> TxnEventSink<'a, T> {
  fn new(
    store: &'a MemKvStore,
    txn: &'a mut T,
    fence_li: &'a mut Vec<ShardFence>,
    fail_on_put: Option<usize>,
  ) -> Self {
    Self {
      store,
      txn,
      fence_li,
      staged_key_li: Vec::new(),
      fail_on_put,
      put_cnt: 0,
    }
  }
}

impl<T: KvTxn> EventTxnSink for TxnEventSink<'_, T> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.put_cnt += 1;
    if self.fail_on_put == Some(self.put_cnt) {
      return Err(ProtoErr::EmitFailed(Box::from("injected sink put failure")));
    }
    push_fence(self.store, self.fence_li, &key)?;
    self
      .txn
      .put(key.clone(), value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self.staged_key_li.push(key);
    Ok(())
  }
}

fn decode_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> Option<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .ok()?;
  R::decode(&decoded).ok()
}

fn key_table_id(key: &[u8]) -> Option<u64> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let bytes: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

#[test]
fn if249_write_only_event_sink_covers_match_loop_limit_rollback_and_business_delete() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if249_t", None)
      .await
      .expect("child");
    let tenant = TenantId::new(child_meta.tenant_id).expect("tenant id");

    // Register a rule matching S3 object deletes with depth ceiling 1.
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &session(tenant, EngineId::S3),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/bucket/*#delete",
        target_fn_path: "worker/on_delete",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 1,
        is_alert_rule: false,
      })
      .await
      .expect("register delete rule");

    // Seed two business keys so we can verify real key deletion + rollback isolation.
    let biz_key_ok = b"biz/bucket/k1".to_vec();
    let biz_key_keep = b"biz/bucket/k2".to_vec();
    let f1 = store.shard_fence(&biz_key_ok).expect("fence k1");
    let f2 = store.shard_fence(&biz_key_keep).expect("fence k2");
    let seed_fences = if f1.shard == f2.shard {
      vec![f1]
    } else {
      vec![f1, f2]
    };
    store
      .write_batch(
        &seed_fences,
        &[
          WriteItem {
            key: biz_key_ok.clone(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: biz_key_keep.clone(),
            op: WriteOp::Put(b"v2".to_vec()),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .expect("seed business keys");

    let delete_input = EventInput {
      engine_id: EngineId::S3,
      source_path: "s3/bucket/k1".to_owned(),
      event_kind: "delete".to_owned(),
      payload: b"deleted-k1".to_vec(),
    };
    let req = EventStageReq {
      origin_tenant_id: tenant,
      occurred_ms: 2_000,
      occurrence_id: 11,
      input: delete_input.as_ref(),
    };

    // 1. Business delete stages and commits its outbox event via EventTxnSink::put.
    let staged_key = {
      let mut txn = store.begin(None).await.expect("begin delete txn");
      let mut fence_li = vec![store.shard_fence(&biz_key_ok).expect("fence k1")];
      txn.delete(biz_key_ok.clone()).expect("delete business key");
      let mut sink = TxnEventSink::new(&store, &mut txn, &mut fence_li, None);
      let staged = plane
        .stage_in_txn(&mut sink, &TriggerCtx::new(101), &req)
        .expect("stage delete event");
      assert_eq!(staged, 1);
      assert_eq!(sink.staged_key_li.len(), 1);
      let key = sink.staged_key_li.pop().expect("outbox key");
      txn
        .commit(&fence_li, None)
        .await
        .expect("commit delete txn");
      key
    };
    assert!(
      store
        .get(&biz_key_ok, None, None)
        .await
        .expect("get deleted key")
        .is_none(),
      "business delete must remove business key"
    );
    let outbox_raw = store
      .get(&staged_key, None, None)
      .await
      .expect("get outbox row")
      .expect("outbox row committed");
    let entry: OutboxEntry = decode_row(&staged_key, &outbox_raw).expect("decode outbox entry");
    let env = entry.decode_envelope().expect("decode outbox envelope");
    assert_eq!(entry.rule_id, rule.rule_id);
    assert_eq!(env.event_kind, "delete");
    assert_eq!(env.inline_payload, b"deleted-k1");

    // 2. Recursion limit stages a TriggerErrorRecord via put (zero outbox rows).
    let err_key = {
      let mut txn = store.begin(None).await.expect("begin loop txn");
      let mut fence_li = Vec::new();
      let mut sink = TxnEventSink::new(&store, &mut txn, &mut fence_li, None);
      let staged = plane
        .stage_in_txn(
          &mut sink,
          &TriggerCtx {
            trace_id: 202,
            hop_depth: 1,
          },
          &req,
        )
        .expect("stage loop error");
      assert_eq!(staged, 0);
      assert_eq!(sink.staged_key_li.len(), 2);
      assert_eq!(
        key_table_id(&sink.staged_key_li[1]),
        Some(sys_table_id::TRIGGER_ERROR.get())
      );
      let key = sink.staged_key_li.swap_remove(0);
      assert_eq!(key_table_id(&key), Some(sys_table_id::TRIGGER_ERROR.get()));
      txn.commit(&fence_li, None).await.expect("commit loop txn");
      key
    };
    let err_raw = store
      .get(&err_key, None, None)
      .await
      .expect("get trigger error")
      .expect("trigger error committed");
    let err_rec: TriggerErrorRecord = decode_row(&err_key, &err_raw).expect("decode trigger error");
    assert_eq!(err_rec.rule_id, rule.rule_id);
    assert_eq!(err_rec.code, ERR_LOOP_DEPTH_EXCEEDED);
    assert_eq!(err_rec.hop_depth, 1);

    // 3. Register a second matching rule, fail the 2nd sink.put, and roll back:
    //    neither business key deletion nor partial event row may survive.
    plane
      .register_rule(&RuleArgs {
        caller: &session(tenant, EngineId::S3),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#*",
        target_fn_path: "worker/audit_all",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("register wildcard rule");

    let cdc_before_fail = store
      .poll_cdc(CdcCursor::ZERO, 1_000_000, None)
      .await
      .expect("drain cdc")
      .next_cursor;

    let fail_input = EventInput {
      engine_id: EngineId::S3,
      source_path: "s3/bucket/k2".to_owned(),
      event_kind: "delete".to_owned(),
      payload: b"deleted-k2".to_vec(),
    };
    let fail_req = EventStageReq {
      origin_tenant_id: tenant,
      occurred_ms: 3_000,
      occurrence_id: 12,
      input: fail_input.as_ref(),
    };
    {
      let mut txn = store.begin(None).await.expect("begin failing txn");
      let mut fence_li = vec![store.shard_fence(&biz_key_keep).expect("fence k2")];
      txn.delete(biz_key_keep.clone()).expect("stage delete k2");
      let mut sink = TxnEventSink::new(&store, &mut txn, &mut fence_li, Some(2));
      let stage_err = plane
        .stage_in_txn(&mut sink, &TriggerCtx::new(303), &fail_req)
        .expect_err("second sink put must fail");
      assert!(matches!(stage_err, ProtoErr::EmitFailed(_)));
      assert_eq!(sink.staged_key_li.len(), 1);
      txn.rollback().await.expect("rollback failing txn");
    }
    assert_eq!(
      store
        .get(&biz_key_keep, None, None)
        .await
        .expect("get k2 after failure rollback"),
      Some(b"v2".to_vec())
    );
    assert!(
      store
        .poll_cdc(cdc_before_fail, 100, None)
        .await
        .expect("cdc after failure rollback")
        .event_li
        .is_empty(),
      "rolled-back write failure must leave zero staged event rows"
    );

    // 4. Explicit rollback before commit leaves zero event rows and keeps business key.
    {
      let mut txn = store.begin(None).await.expect("begin aborted txn");
      let mut fence_li = vec![store.shard_fence(&biz_key_keep).expect("fence k2")];
      txn.delete(biz_key_keep.clone()).expect("stage delete k2");
      let mut sink = TxnEventSink::new(&store, &mut txn, &mut fence_li, None);
      let staged = plane
        .stage_in_txn(&mut sink, &TriggerCtx::new(404), &fail_req)
        .expect("stage before explicit rollback");
      assert_eq!(staged, 2);
      txn.rollback().await.expect("explicit rollback");
    }
    assert_eq!(
      store
        .get(&biz_key_keep, None, None)
        .await
        .expect("get k2 after explicit rollback"),
      Some(b"v2".to_vec())
    );
    assert!(
      store
        .poll_cdc(cdc_before_fail, 100, None)
        .await
        .expect("cdc after explicit rollback")
        .event_li
        .is_empty(),
      "explicit outer rollback must leave zero staged event rows"
    );
  }));
}
