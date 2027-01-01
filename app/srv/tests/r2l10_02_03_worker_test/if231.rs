use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, NodeId, PrincipalId, TenantId};
use anydb_spi_worker::{
  FnPath, ObjHost, ObjPutOpt, TriggerEvent, WorkerBundle, WorkerErr, WorkerHost, WorkerResult,
};
use anydb_srv::{
  worker_host::{GenericCoreFactory, GenericWorkerHost, HostOpGate, S3EventPayload},
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

use super::{bucket, bundle_with_buckets, runtime};

fn assets_bundle(tid: TenantId) -> WorkerBundle {
  bundle_with_buckets(tid, "v1", vec![bucket(tid, "ASSETS", "b", false)])
}

async fn put_obj<H: WorkerHost>(host: &H, key: &str, data: &[u8]) -> WorkerResult<()> {
  host
    .obj_binding("ASSETS")
    .expect("ASSETS binding")
    .put(key, data, ObjPutOpt::default())
    .await
    .map(|_| ())
}

async fn seed_plane(kv: &MemKvStore, name: &str) -> (Rc<TenantPlane<MemKvStore>>, TenantId) {
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let child = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, None)
    .await
    .expect("tenant");
  let tid = TenantId::new(child.tenant_id).expect("tid");
  (Rc::new(plane), tid)
}

async fn register_s3_rule<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  tid: TenantId,
  pattern: &str,
  max_depth: u8,
) -> u64 {
  let caller = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  plane
    .register_rule(&RuleArgs {
      caller: &caller,
      scope: EventScope::SelfOnly,
      engine_id: EngineId::S3,
      source_pattern: pattern,
      target_fn_path: "ops",
      max_attempts: 2,
      base_backoff_ms: 50,
      max_depth,
      is_alert_rule: false,
    })
    .await
    .expect("rule")
    .rule_id
}

async fn outbox_events(kv: &MemKvStore, tid: TenantId) -> Vec<OutboxItem> {
  KvTriggerOutbox::with_tenants(kv.clone(), vec![tid])
    .poll_ready(u64::MAX, 32)
    .await
    .expect("poll")
}

// The loop breaker stores its `LOOP_DEPTH_EXCEEDED` message inside the tenant trigger-error row.
async fn has_loop_error_row(kv: &MemKvStore, tid: TenantId) -> bool {
  const LOOP_MSG: &[u8] = b"LOOP_DEPTH_EXCEEDED";
  let mut start = vec![b's', 8];
  start.extend_from_slice(&tid.get().to_be_bytes());
  let mut end = vec![b's', 8];
  end.extend_from_slice(&tid.get().saturating_add(1).to_be_bytes());
  let pair_li = kv
    .scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan");
  pair_li
    .iter()
    .any(|pair| pair.val.windows(LOOP_MSG.len()).any(|win| win == LOOP_MSG))
}

#[test]
fn if231_generic_worker_host_events_match_colocated_contract_and_surface_kv_failures() {
  runtime().block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let (plane, tid) = seed_plane(&kv, "if231_host").await;
    let put_rule = register_s3_rule(&plane, tid, "s3/ASSETS/a#put", 2).await;
    let del_rule = register_s3_rule(&plane, tid, "s3/ASSETS/a#delete", 2).await;
    plane.prepare_tenant(tid).await.expect("prepare");
    let obj = HeadCountObj {
      inner: MemObjStore::new(),
      head_cnt: Rc::new(Cell::new(0)),
    };
    let host = new_generic_host(&plane, obj.clone());
    host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
    let binding = host.obj_binding("ASSETS").expect("binding");

    host.set_trigger_ctx(
      TriggerCtx {
        trace_id: 101,
        hop_depth: 0,
      },
      1001,
    );
    put_obj(&host, "a", b"x").await.expect("put a");
    put_obj(&host, "other", b"y").await.expect("put other");
    let head_cnt = obj.head_cnt.get();
    let deleted = binding.delete_batch(&["a", "b", "a"]).await.expect("del");
    assert_eq!((deleted, obj.head_cnt.get()), (1, head_cnt));

    // Exact path rules: one put event plus one real delete event, none for missing or duplicate keys.
    let events = outbox_events(&kv, tid).await;
    assert_eq!(events.len(), 2, "{events:?}");
    let mut kind_li = Vec::with_capacity(events.len());
    for ev in &events {
      assert_eq!(ev.event.source_path.as_ref(), "s3/ASSETS/a");
      assert_eq!((ev.event.trace_id, ev.event.hop_depth), (101, 1));
      let payload = S3EventPayload::decode(&ev.event.payload).expect("s3 payload");
      let kind = ev.event.event_kind.as_ref();
      match kind {
        "put" => assert_eq!(payload, S3EventPayload::put(1)),
        "delete" => assert_eq!(payload, S3EventPayload::delete()),
        other => panic!("unexpected event kind: {other}"),
      }
      kind_li.push(kind);
    }
    kind_li.sort();
    assert_eq!(kind_li, vec!["delete", "put"]);

    // Disabled rules emit nothing.
    plane
      .set_rule_enabled(tid, put_rule, false)
      .await
      .expect("disable put");
    plane
      .set_rule_enabled(tid, del_rule, false)
      .await
      .expect("disable del");
    put_obj(&host, "a", b"z")
      .await
      .expect("put under disabled rules");
    assert_eq!(outbox_events(&kv, tid).await.len(), 2);

    // Reaching max_depth stages a trigger-error row and no outbox event.
    plane
      .set_rule_enabled(tid, put_rule, true)
      .await
      .expect("enable put");
    host.set_trigger_ctx(
      TriggerCtx {
        trace_id: 202,
        hop_depth: 2,
      },
      1002,
    );
    put_obj(&host, "a", b"deep")
      .await
      .expect("put at max depth");
    host.set_trigger_ctx(TriggerCtx::new(0), 0);
    assert_eq!(outbox_events(&kv, tid).await.len(), 2);
    assert!(has_loop_error_row(&kv, tid).await);

    // KV read and outbox write failures stay observable as WorkerErr::Db.
    let fail_read = Rc::new(Cell::new(false));
    let fail_write = Rc::new(Cell::new(false));
    let raw = MemKvStore::new();
    let admin = TenantPlane::new(raw.clone()).expect("admin plane");
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if231_fault", None)
      .await
      .expect("tenant");
    let ftid = TenantId::new(child.tenant_id).expect("tid");
    register_s3_rule(&admin, ftid, "s3/ASSETS/*#put", 2).await;

    let fault = FaultKv {
      inner: raw.clone(),
      fail_read: Rc::clone(&fail_read),
      fail_write: Rc::clone(&fail_write),
    };
    let fault_plane = Rc::new(TenantPlane::new(fault).expect("fault plane"));
    let fhost = new_generic_host(&fault_plane, MemObjStore::new());
    fhost.prepare_bundle(&assets_bundle(ftid)).expect("bundle");

    fail_read.set(true);
    let read_err = put_obj(&fhost, "r", b"1").await.expect_err("read failure");
    assert!(matches!(read_err, WorkerErr::Db(_)), "{read_err:?}");
    fail_read.set(false);

    fail_write.set(true);
    let write_err = put_obj(&fhost, "w", b"2").await.expect_err("write failure");
    let is_db = matches!(&write_err, WorkerErr::Db(msg) if msg.contains("kv write fault"));
    assert!(is_db, "{write_err:?}");
    assert!(outbox_events(&raw, ftid).await.is_empty());
  }));
}

fn new_generic_host<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  plane: &Rc<TenantPlane<B>>,
  obj: O,
) -> GenericWorkerHost<B, O> {
  GenericWorkerHost::new(Rc::clone(plane), obj, Rc::new(HostOpGate::default())).expect("host")
}

fn outbox_item(
  tid: TenantId,
  event_id: u64,
  trace_id: u64,
  hop_depth: u8,
  ts_ms: u64,
) -> OutboxItem {
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::WORKER,
      origin_tenant_id: tid,
      runner_tenant_id: tid,
      trace_id,
      hop_depth,
      truncated: false,
      locator: None,
      source_path: Box::from("manual/if231"),
      event_kind: Box::from("run"),
      ts: HlcTs::new(ts_ms, 0),
      attempt: 1,
      payload: b"p".to_vec(),
    },
    tenant_id: tid,
    target_path: FnPath::parse_single(tid, "/ops", None).expect("path"),
    is_alert_rule: false,
    next_attempt_ms: 1000,
    max_attempts: 2,
    base_backoff_ms: 50,
  }
}

fn if231_deploy_body(tid: u64) -> String {
  let b64 = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIHRyaWdnZXIoZXZlbnQsIGVudikgewogICAgY29uc3Qga2V5ID0g\
    J2V2dC0nICsgZXZlbnQuZXZlbnRfaWQgKyAnLnR4dCc7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dChrZXks\
    IGV2ZW50LnBheWxvYWQpOwogICAgYXdhaXQgZW52LkFTU0VUUy5kZWxldGUoWydtaXNzaW5nLScgKyBldmVu\
    dC5ldmVudF9pZCArICcudHh0Jywga2V5LCBrZXldKTsKICAgIHJldHVybiB7IHN0YXR1czogJ2FjaycgfTsK\
    ICB9Cn07Cg==";
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tid},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":259,\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"b\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}"
  )
}

#[test]
fn if231_generic_runtime_emits_consistent_events_for_mixed_batches() {
  runtime().block_on(Box::pin(async {
    for reverse in [false, true] {
      let kv = MemKvStore::new();
      let (plane, tid) = seed_plane(&kv, "if231_js").await;
      register_s3_rule(&plane, tid, "s3/ASSETS/*#put", 2).await;
      register_s3_rule(&plane, tid, "s3/ASSETS/*#delete", 2).await;
      plane.prepare_tenant(tid).await.expect("prepare");
      let obj = MemObjStore::new();
      let factory = GenericCoreFactory::new(Rc::clone(&plane), obj.clone(), 64 * 1024 * 1024, 8);
      let rt = WorkerdRuntime::from_factory(
        kv.clone(),
        NodeId::new(1),
        Some(obj),
        Some(factory),
        false,
        true,
      )
      .expect("runtime");
      rt.deploy_json(if231_deploy_body(tid.get()).as_bytes(), 0)
        .await
        .expect("deploy");

      let outbox = KvTriggerOutbox::new(kv.clone());
      let (first, second) = if reverse {
        (
          outbox_item(tid, 1, 202, 2, 1002),
          outbox_item(tid, 2, 101, 0, 1001),
        )
      } else {
        (
          outbox_item(tid, 1, 101, 0, 1001),
          outbox_item(tid, 2, 202, 2, 1002),
        )
      };
      let mut txn = kv.begin(None).await.expect("txn");
      outbox.enqueue_in_txn(&mut txn, &first).expect("enqueue 1");
      outbox.enqueue_in_txn(&mut txn, &second).expect("enqueue 2");
      txn
        .commit(&[kv.shard_fence(b"s").expect("fence")], None)
        .await
        .expect("commit");

      let (_, stats) = rt.run_once(3600, 8, 8).await.expect("run_once");
      assert_eq!(stats.delivered, 2, "reverse={reverse}: {stats:?}");
      assert!(has_loop_error_row(&kv, tid).await, "reverse={reverse}");
      let derived = outbox_events(&kv, tid).await;
      let mut summary: Vec<(u64, u8, &str)> = derived
        .iter()
        .map(|ev| {
          (
            ev.event.trace_id,
            ev.event.hop_depth,
            ev.event.event_kind.as_ref(),
          )
        })
        .collect();
      summary.sort();
      let want = vec![(101, 1, "delete"), (101, 1, "put")];
      assert_eq!(summary, want, "reverse={reverse}: {derived:?}");
    }
  }));
}

#[derive(Clone)]
struct FaultKv {
  inner: MemKvStore,
  fail_read: Rc<Cell<bool>>,
  fail_write: Rc<Cell<bool>>,
}

impl KvStore for FaultKv {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if self.fail_write.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv write fault")));
    }
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    if self.fail_read.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.begin(deadline).await
  }
}

#[derive(Clone)]
struct HeadCountObj {
  inner: MemObjStore,
  head_cnt: Rc<Cell<u64>>,
}

impl ObjStore for HeadCountObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_cnt.set(self.head_cnt.get() + 1);
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}
