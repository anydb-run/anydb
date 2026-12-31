//! S11 collector wiring: `fold_sealed_hours` gates sealed folding while bucket
//! reconciliation always runs on every collector sweep.

use core::future::pending;
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord, S3BucketAdapter,
  key::{object_current_key, object_version_key},
};
use anydb_rel_sys::UsageRollupRow;
use anydb_s3_gateway::{S3UsageSink, USAGE_HOUR_MS};
use anydb_spi_tenant::EngineHub;
use anydb_tenant::{ResourceArgs, ResourceRecord};
use anydb_usage::{
  BucketIncarnationReport, GRANULARITY_LIFETIME, HOUR_MS, SETTLE_GRACE_MS, SUBJECT_DB,
  SUBJECT_TENANT, UsageCtx, UsageTarget, decode_usage_rollup_row, settleable_hour_from_ms,
  usage_delta_key, usage_rollup_key,
};
use hio_sync::AbortSource;

use super::*;

fn admin_for(tid: TenantId) -> AuthSession {
  AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

async fn provision_bucket(
  plane: &TenantPlane<MemKvStore>,
  tid: TenantId,
  name: &str,
) -> ResourceRecord {
  plane
    .provision_resource(
      &EngineHub::new(S3BucketAdapter),
      &ResourceArgs {
        caller: &admin_for(tid),
        namespace: "s3",
        engine_id: EngineId::S3,
        name,
        config: b"s3v1",
        password: None,
      },
    )
    .await
    .expect("provision bucket")
}

async fn read_rollup(
  kv: &MemKvStore,
  tid: TenantId,
  kind: u8,
  subject_id: u64,
  granularity: u8,
) -> UsageRollupRow {
  let engine = EngineId::S3.get();
  let key = usage_rollup_key(tid.get(), kind, subject_id, engine, granularity, 0);
  let raw = kv.get(key.as_slice(), None, None).await;
  let raw = raw.expect("get rollup").expect("rollup row");
  decode_usage_rollup_row(key.as_slice(), raw.as_slice()).expect("decode rollup")
}

async fn reconcile_bucket(
  kv: &MemKvStore,
  tid: TenantId,
  bucket_id: u64,
  incarnation: u64,
  as_of_hour: u64,
  stock: (u64, u64, u64),
) {
  let abort = AbortSource::new().token();
  s3_usage::build_s3_usage_store(kv.clone())
    .reconcile_bucket_incarnation(
      UsageCtx {
        target: UsageTarget::Engine(EngineId::S3),
        org_id: OrgId::new(tid.get()),
        budget: TimeoutBudget::empty(),
        abort: &abort,
      },
      BucketIncarnationReport {
        bucket_id: DatabaseId::new(bucket_id),
        incarnation,
        as_of_hour,
        data_byte: stock.0,
        meta_byte: stock.1,
        obj_cnt: stock.2,
      },
    )
    .await
    .expect("reconcile bucket");
}

async fn put_kv(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) {
  let fence = kv.shard_fence(&key).expect("fence");
  let mut txn = kv.begin(None).await.expect("begin");
  txn.put(key, val).expect("put");
  txn.commit(&[fence], None).await.expect("commit");
}

async fn seed_live_bucket_objects(kv: &MemKvStore, bucket_id: u64) {
  let live = ObjectCurrentRecord::OBJECT_FLAG_IS_CURRENT;
  let dead = ObjectCurrentRecord::OBJECT_FLAG_IS_TOMBSTONE;
  let cur = |version_seq: u64, size_byte: u64, flags: u8| ObjectCurrentRecord {
    version_seq,
    size_byte,
    flags,
    ..ObjectCurrentRecord::default()
  };
  let ver = |size_byte: u64, flags: u8| ObjectVersionRecord {
    size_byte,
    flags,
    ..ObjectVersionRecord::default()
  };
  let ck = |key: &str| object_current_key(bucket_id, key);
  let vk = |key: &str, seq: u64| object_version_key(bucket_id, key, seq * 100, 0, seq);
  put_kv(kv, ck("cur.bin"), icode::encode(&cur(1, 400, 0))).await;
  put_kv(kv, ck("ver.bin"), icode::encode(&cur(2, 300, live))).await;
  put_kv(kv, vk("ver.bin", 2), icode::encode(&ver(300, live))).await;
  put_kv(kv, vk("ver.bin", 1), icode::encode(&ver(150, 0))).await;
  put_kv(kv, vk("ver.bin", 3), icode::encode(&ver(999, dead))).await;
  put_kv(kv, ck("del.bin"), icode::encode(&cur(4, 888, dead))).await;
}

#[hio::test]
async fn fold_sealed_hours_flag_gates_folding_and_always_reconciles() {
  let kv = MemKvStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (tid, _ak, _sk) = setup_tenant(&plane, "s11foldgate").await;
  let live_res = provision_bucket(&plane, tid, "live-bucket").await;
  let live_id = live_res.resource_id;
  seed_live_bucket_objects(&kv, live_id).await;

  let hour = 10;
  let stop = Shutdown::new();
  let (hooks, handle) = s3_usage::server_s3_hooks_with_collector(
    kv.clone(),
    1,
    1,
    stop.clone(),
    Some(s3_usage::S3FoldCfg {
      interval: Duration::from_secs(60),
      fold_sealed_hours: false,
      policy_li: Vec::new(),
    }),
  );
  hooks.usage.record(
    S3UsageBucketKey {
      tenant_id: tid,
      bucket_id: live_id,
      incarnation: live_res.incarnation,
      hour_ts: hour,
    },
    counters(250, 2),
  );
  assert_eq!(hooks.usage.flush(), 1);
  stop.trigger();
  let handle = handle.expect("collector handle");
  let _ = handle.await;

  // Reconcile always runs on drain even when sealed folding is disabled.
  let db = read_rollup(&kv, tid, SUBJECT_DB, live_id, GRANULARITY_LIFETIME).await;
  assert_eq!((db.byte_cnt, db.obj_cnt, db.out_byte), (850, 3, u64::MAX));
  let tenant = read_rollup(&kv, tid, SUBJECT_TENANT, tid.get(), GRANULARITY_LIFETIME).await;
  assert_eq!((tenant.byte_cnt, tenant.obj_cnt), (850, 3));
  let delta_key = usage_delta_key(tid.get(), SUBJECT_DB, live_id, EngineId::S3.get(), hour);
  let sealed_delta = kv
    .get(delta_key.as_slice(), None, None)
    .await
    .expect("get sealed delta");
  assert!(
    sealed_delta.is_some(),
    "sealed delta row must survive when fold_sealed_hours is false"
  );

  // Enabling the flag folds the sealed hour into the lifetime rollups.
  let stop = Shutdown::new();
  let (_hooks, handle) = s3_usage::server_s3_hooks_with_collector(
    kv.clone(),
    1,
    2,
    stop.clone(),
    Some(s3_usage::S3FoldCfg {
      interval: Duration::from_secs(60),
      fold_sealed_hours: true,
      policy_li: Vec::new(),
    }),
  );
  stop.trigger();
  let handle = handle.expect("collector handle");
  let _ = handle.await;

  let folded_delta = kv
    .get(delta_key.as_slice(), None, None)
    .await
    .expect("get folded delta");
  assert!(
    folded_delta.is_none(),
    "sealed delta row must be folded when fold_sealed_hours is true"
  );
  let db = read_rollup(&kv, tid, SUBJECT_DB, live_id, GRANULARITY_LIFETIME).await;
  assert_eq!((db.byte_cnt, db.obj_cnt), (850, 3));
  let tenant = read_rollup(&kv, tid, SUBJECT_TENANT, tid.get(), GRANULARITY_LIFETIME).await;
  assert_eq!((tenant.byte_cnt, tenant.obj_cnt), (850, 3));
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn hour_bucket_index_folds_under_settleable_hour() {
  let sample_now_ms = 1_700_000_000_000_u64;
  let hour = S3UsageAccumulator::<s3_usage::ServerS3UsageSink>::hour_bucket(sample_now_ms);
  assert_eq!(hour, sample_now_ms / USAGE_HOUR_MS);
  assert_eq!(
    settleable_hour_from_ms(
      (hour + 1) * USAGE_HOUR_MS + SETTLE_GRACE_MS,
      SETTLE_GRACE_MS
    ),
    hour + 1
  );

  let kv = MemKvStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (tid, _ak, _sk) = setup_tenant(&plane, "s11foldhour").await;
  let fold_res = provision_bucket(&plane, tid, "bkt-fold").await;
  let coll_res = provision_bucket(&plane, tid, "bkt-coll").await;

  // First hour folds through an explicit production fold call after collector drain.
  let stop = Shutdown::new();
  let (hooks, handle) =
    s3_usage::server_s3_hooks_with_collector(kv.clone(), 1, 1, stop.clone(), None);
  hooks.usage.record(
    S3UsageBucketKey {
      tenant_id: tid,
      bucket_id: fold_res.resource_id,
      incarnation: fold_res.incarnation,
      hour_ts: hour,
    },
    counters(250, 2),
  );
  assert_eq!(hooks.usage.flush(), 1);
  stop.trigger();
  let handle = handle.expect("collector handle");
  let _ = handle.await;

  let fold_key = usage_delta_key(
    tid.get(),
    SUBJECT_DB,
    fold_res.resource_id,
    EngineId::S3.get(),
    hour,
  );
  let abort = AbortSource::new().token();
  let (removed, _status_li) = s3_usage::fold_s3_sealed_hours_once(
    &kv,
    (hour + 1) * USAGE_HOUR_MS + SETTLE_GRACE_MS,
    &[],
    TimeoutBudget::empty(),
    &abort,
  )
  .await
  .expect("fold sealed hours");
  assert_eq!(removed, 2);
  assert!(
    kv.get(fold_key.as_slice(), None, None)
      .await
      .expect("get delta")
      .is_none(),
    "folded delta row must be removed"
  );

  // Second hour folds through the production collector sweep on stop.
  let stop = Shutdown::new();
  let (hooks, handle) = s3_usage::server_s3_hooks_with_collector(
    kv.clone(),
    1,
    2,
    stop.clone(),
    Some(s3_usage::S3FoldCfg {
      interval: Duration::from_secs(60),
      fold_sealed_hours: true,
      policy_li: Vec::new(),
    }),
  );
  hooks.usage.record(
    S3UsageBucketKey {
      tenant_id: tid,
      bucket_id: coll_res.resource_id,
      incarnation: coll_res.incarnation,
      hour_ts: hour,
    },
    counters(120, 1),
  );
  assert_eq!(hooks.usage.flush(), 1);
  stop.trigger();
  let handle = handle.expect("collector handle");
  let _ = handle.await;

  let coll_key = usage_delta_key(
    tid.get(),
    SUBJECT_DB,
    coll_res.resource_id,
    EngineId::S3.get(),
    hour,
  );
  assert!(
    kv.get(coll_key.as_slice(), None, None)
      .await
      .expect("get coll delta")
      .is_none(),
    "collector sweep must fold and delete the sealed delta row"
  );
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn sink_on_bucket_retired_flushes_dirty_and_retires_rollup_idempotently() {
  let kv = MemKvStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (tid, _ak, _sk) = setup_tenant(&plane, "s11retire").await;
  let bucket = provision_bucket(&plane, tid, "retire-bucket").await;
  let bucket_id = bucket.resource_id;
  let incarnation = bucket.incarnation;
  reconcile_bucket(&kv, tid, bucket_id, incarnation, 10, (500, 80, 2)).await;
  let db = read_rollup(&kv, tid, SUBJECT_DB, bucket_id, GRANULARITY_LIFETIME).await;
  assert_eq!((db.byte_cnt, db.obj_cnt), (500, 2));
  let tenant = read_rollup(&kv, tid, SUBJECT_TENANT, tid.get(), GRANULARITY_LIFETIME).await;
  assert_eq!((tenant.byte_cnt, tenant.obj_cnt), (500, 2));
  let stop = Shutdown::new();
  let hooks = s3_usage::server_s3_hooks(kv.clone(), 1, 1, stop.clone());
  let sink = hooks.usage.sink();
  let hour = 11 * HOUR_MS;
  hooks.usage.record(
    S3UsageBucketKey {
      tenant_id: tid,
      bucket_id,
      incarnation,
      hour_ts: hour,
    },
    counters(120, 1),
  );
  assert_eq!(hooks.usage.flush(), 1);
  sink.on_bucket_retired(tid, bucket_id, incarnation, 12);
  let retired = timeout(Duration::from_secs(3), async {
    loop {
      let row = read_rollup(&kv, tid, SUBJECT_DB, bucket_id, GRANULARITY_LIFETIME).await;
      if (row.out_byte, row.byte_cnt, row.obj_cnt) == (12, 0, 0) {
        return row;
      }
      sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .expect("db rollup retired");
  assert_eq!(retired.out_byte, 12);
  assert_eq!((retired.byte_cnt, retired.obj_cnt), (0, 0));
  let delta_key = usage_delta_key(tid.get(), SUBJECT_DB, bucket_id, EngineId::S3.get(), hour);
  let raw = kv
    .get(&delta_key, None, None)
    .await
    .expect("read delta")
    .expect("flushed delta row");
  let delta = decode_delta_row(&delta_key, &raw);
  assert_eq!((delta.byte_cnt, delta.obj_cnt), (120, 1));
  let tenant = read_rollup(&kv, tid, SUBJECT_TENANT, tid.get(), GRANULARITY_LIFETIME).await;
  assert_eq!((tenant.byte_cnt, tenant.obj_cnt), (0, 0));
  sink.on_bucket_retired(tid, bucket_id, incarnation, 13);
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let applied =
    s3_usage::retire_s3_bucket_once(&kv, (tid, bucket_id, incarnation), 13, budget, &abort)
      .await
      .expect("retire once");
  assert!(!applied, "bucket retirement must be idempotent");
  let db = read_rollup(&kv, tid, SUBJECT_DB, bucket_id, GRANULARITY_LIFETIME).await;
  assert_eq!((db.out_byte, db.byte_cnt, db.obj_cnt), (12, 0, 0));
  stop.trigger();
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn reconcile_s3_buckets_once_reconciles_mixed_versions_and_retires_orphans() {
  let kv = MemKvStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (tid, _ak, _sk) = setup_tenant(&plane, "s11reconcile").await;
  let admin = admin_for(tid);
  let live_res = provision_bucket(&plane, tid, "live-bucket").await;
  let orphan_res = provision_bucket(&plane, tid, "orphan-bucket").await;
  let live_id = live_res.resource_id;
  let orphan_id = orphan_res.resource_id;
  let orphan_inc = orphan_res.incarnation;
  seed_live_bucket_objects(&kv, live_id).await;
  reconcile_bucket(&kv, tid, orphan_id, orphan_inc, 50, (250, 70, 1)).await;
  plane
    .retire_resource(&EngineHub::new(S3BucketAdapter), &admin, orphan_id, false)
    .await
    .expect("retire orphan bucket");
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let applied = s3_usage::reconcile_s3_buckets_once(&kv, 60 * HOUR_MS, budget, &abort)
    .await
    .expect("reconcile buckets");
  assert_eq!(applied, 2);
  let db = read_rollup(&kv, tid, SUBJECT_DB, live_id, GRANULARITY_LIFETIME).await;
  assert_eq!((db.byte_cnt, db.obj_cnt, db.out_byte), (850, 3, u64::MAX));
  let extra = read_rollup(&kv, tid, SUBJECT_DB, live_id, 4).await;
  assert_eq!((extra.byte_cnt, extra.req_cnt), (213, live_res.incarnation));
  let orphan = read_rollup(&kv, tid, SUBJECT_DB, orphan_id, GRANULARITY_LIFETIME).await;
  assert_eq!(orphan.out_byte, 60);
  assert_eq!((orphan.byte_cnt, orphan.obj_cnt), (0, 0));
  let tenant = read_rollup(&kv, tid, SUBJECT_TENANT, tid.get(), GRANULARITY_LIFETIME).await;
  assert_eq!((tenant.byte_cnt, tenant.obj_cnt), (850, 3));
}

#[derive(Clone)]
struct DeadlineCaptureKv {
  inner: MemKvStore,
  deadlines: Rc<RefCell<Vec<Option<DeadlineMs>>>>,
  hang_txn: bool,
}

impl DeadlineCaptureKv {
  fn new(inner: MemKvStore, hang_txn: bool) -> Self {
    Self {
      inner,
      deadlines: Rc::new(RefCell::new(Vec::new())),
      hang_txn,
    }
  }
}

impl KvStore for DeadlineCaptureKv {
  type Txn = MemKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.deadlines.borrow_mut().push(dl);
    if self.hang_txn {
      return pending().await;
    }
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.deadlines.borrow_mut().push(dl);
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.deadlines.borrow_mut().push(dl);
    self.inner.batch_get(keys, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.deadlines.borrow_mut().push(dl);
    if self.hang_txn {
      return pending().await;
    }
    self.inner.scan(range, ts, dl).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.deadlines.borrow_mut().push(dl);
    self.inner.scan_into(range, ts, out, dl).await
  }

  async fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.deadlines.borrow_mut().push(dl);
    self.inner.write_batch(fences, items, dl).await
  }

  async fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.deadlines.borrow_mut().push(dl);
    self.inner.delete_range(fences, start, end, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<MemKvTxn> {
    self.deadlines.borrow_mut().push(dl);
    if self.hang_txn {
      return pending().await;
    }
    self.inner.begin(dl).await
  }
}

#[hio::test]
async fn collector_fold_retire_and_reconcile_use_bounded_timeout_budget() {
  let kv = MemKvStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (tid, _ak, _sk) = setup_tenant(&plane, "s11budget").await;
  let bucket = provision_bucket(&plane, tid, "budget-bucket").await;

  // Verify fold, retire, and reconcile propagate non-empty deadlines to KV.
  let cap_kv = DeadlineCaptureKv::new(kv.clone(), false);
  let (tx, rx) = bounded_local_async(16);
  tx.try_send(s3_usage::S3UsageEvent::RetireBucket {
    tenant_id: tid,
    bucket_id: bucket.resource_id,
    incarnation: bucket.incarnation,
    hour_ts: 42,
  })
  .expect("send retire event");
  let collector = s3_usage::S3UsageCollector::from_event_rx(cap_kv.clone(), 1, 1, rx)
    .with_fold_cfg(Some(s3_usage::S3FoldCfg {
      interval: Duration::from_secs(60),
      fold_sealed_hours: true,
      policy_li: Vec::new(),
    }));
  let stop = Shutdown::new();
  stop.trigger();
  timeout(Duration::from_secs(2), collector.run(stop))
    .await
    .expect("bounded collector drain completes");
  {
    let seen = cap_kv.deadlines.borrow();
    assert!(!seen.is_empty(), "expected KV deadline observations");
    assert!(
      seen.iter().all(Option::is_some),
      "collector background steps must not pass None deadlines: {seen:?}"
    );
  }

  // Verify hanging KV operations do not stall collector retire/fold/reconcile sweeps.
  let hang_kv = DeadlineCaptureKv::new(kv, true);
  let (hang_tx, hang_rx) = bounded_local_async(16);
  hang_tx
    .try_send(s3_usage::S3UsageEvent::RetireBucket {
      tenant_id: tid,
      bucket_id: bucket.resource_id,
      incarnation: bucket.incarnation,
      hour_ts: 43,
    })
    .expect("send hang retire event");
  let hang_collector = s3_usage::S3UsageCollector::from_event_rx(hang_kv.clone(), 1, 2, hang_rx)
    .with_fold_cfg(Some(s3_usage::S3FoldCfg {
      interval: Duration::from_secs(60),
      fold_sealed_hours: true,
      policy_li: Vec::new(),
    }))
    .with_step_timeout(Duration::from_millis(25));
  let hang_stop = Shutdown::new();
  hang_stop.trigger();
  timeout(Duration::from_secs(2), hang_collector.run(hang_stop))
    .await
    .expect("hanging collector step must finish within bounded step_timeout");
  assert!(
    hang_kv.deadlines.borrow().iter().all(Option::is_some),
    "hanging collector steps must carry bounded deadlines"
  );

  // Verify expired TimeoutBudget fails closed cleanly.
  let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
  let abort = AbortSource::new().token();
  assert!(
    s3_usage::fold_s3_sealed_hours_once(&hang_kv, 100, &[], expired, &abort)
      .await
      .is_err()
  );
  assert!(
    s3_usage::reconcile_s3_buckets_once(&hang_kv, 100, expired, &abort)
      .await
      .is_err()
  );
}
