use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, FnPath, ObjHost, WorkerBundle, WorkerErr, WorkerHost, WorkerMethod,
  WorkerQuota, WorkerReq,
};
use anydb_srv::{
  worker_host::{GenericWorkerHost, HostOpGate, ServerWorkerHost},
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::TenantPlane;
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
use hlc_clock::HlcTs;

use super::{
  loop_and_host::{put_obj, register_s3_rule},
  support::{b64_encode, engine_with_plane, scan_loop_error, test_rt},
};

pub(super) fn assets_bundle(tid: TenantId) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ops", Some("v1")).expect("p"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from("ASSETS"),
      tenant_id: tid,
      prefix: Box::from("b"),
      read_only: false,
      jurisdiction: Default::default(),
      location_hint: Default::default(),
      default_consistency: Default::default(),
    }],
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

async fn seed_tenant(kv: &MemKvStore, name: &str) -> (Rc<TenantPlane<MemKvStore>>, TenantId) {
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let child = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, None)
    .await
    .expect("tenant");
  let tid = TenantId::new(child.tenant_id).expect("tid");
  (Rc::new(plane), tid)
}

async fn if231_host_events<H: WorkerHost>(
  host: &H,
  plane: &TenantPlane<MemKvStore>,
  kv: &MemKvStore,
  tid: TenantId,
  set_ctx: impl Fn(TriggerCtx, u64),
) -> Vec<(String, String, u64, u8)> {
  let put_rule = register_s3_rule(plane, tid, "s3/ASSETS/a#put").await;
  let del_rule = register_s3_rule(plane, tid, "s3/ASSETS/a#delete").await;
  plane.prepare_tenant(tid).await.expect("prepare");
  set_ctx(
    TriggerCtx {
      trace_id: 101,
      hop_depth: 0,
    },
    1001,
  );
  put_obj(host, "a", b"x").await.expect("put a");
  put_obj(host, "other", b"y").await.expect("put other");
  let hit = host.obj_binding("ASSETS").expect("binding");
  assert_eq!(hit.delete_batch(&["a", "b", "a"]).await.expect("del"), 1);
  plane
    .set_rule_enabled(tid, put_rule, false)
    .await
    .expect("off put");
  plane
    .set_rule_enabled(tid, del_rule, false)
    .await
    .expect("off del");
  put_obj(host, "a", b"z")
    .await
    .expect("put under disabled rules");
  plane
    .set_rule_enabled(tid, put_rule, true)
    .await
    .expect("on put");
  set_ctx(
    TriggerCtx {
      trace_id: 202,
      hop_depth: 2,
    },
    1002,
  );
  put_obj(host, "a", b"deep").await.expect("put at max depth");
  set_ctx(TriggerCtx::new(0), 0);
  assert!(scan_loop_error(kv, tid).await);
  let ev_li = KvTriggerOutbox::with_tenants(kv.clone(), vec![tid])
    .poll_ready(u64::MAX, 32)
    .await
    .expect("poll");
  let mut out: Vec<(String, String, u64, u8)> = ev_li
    .iter()
    .map(|ev| {
      let (src, kind) = (
        ev.event.source_path.to_string(),
        ev.event.event_kind.to_string(),
      );
      (src, kind, ev.event.trace_id, ev.event.hop_depth)
    })
    .collect();
  out.sort();
  out
}

async fn if231_role_events(colocated: bool) -> Vec<(String, String, u64, u8)> {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let (_admin, tid) = seed_tenant(&kv, "if231_parity").await;
  if colocated {
    let cfg = AnyDbConfig::default();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    let engine =
      Rc::new(EngineCtx::from_backend_with_plane(kv.clone(), plane, &cfg).expect("engine"));
    let host = ServerWorkerHost::new(Rc::clone(&engine), obj, &[], &[]).expect("host");
    host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
    let set_ctx = |ctx: TriggerCtx, ts: u64| host.set_trigger_ctx(ctx, ts);
    if231_host_events(&host, engine.tenant_plane(), &kv, tid, set_ctx).await
  } else {
    let host =
      GenericWorkerHost::from_kv(kv.clone(), obj, Rc::new(HostOpGate::default())).expect("host");
    host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
    let plane = host.tenant_plane();
    let set_ctx = |ctx: TriggerCtx, ts: u64| host.set_trigger_ctx(ctx, ts);
    if231_host_events(&host, plane, &kv, tid, set_ctx).await
  }
}

#[test]
fn if231_colocated_and_standalone_hosts_emit_identical_s3_events() {
  test_rt().block_on(Box::pin(async {
    let want = vec![
      (String::from("s3/ASSETS/a"), String::from("delete"), 101, 1),
      (String::from("s3/ASSETS/a"), String::from("put"), 101, 1),
    ];
    assert_eq!(if231_role_events(true).await, want);
    assert_eq!(if231_role_events(false).await, want);
  }));
}

#[derive(Clone)]
pub(super) struct FailWriteBatchKv {
  pub(super) inner: MemKvStore,
  pub(super) fail: Rc<Cell<bool>>,
}

impl KvStore for FailWriteBatchKv {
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
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if self.fail.get() {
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
    self.inner.begin(deadline).await
  }
}

#[test]
fn if231_outbox_write_batch_failure_is_observable_for_both_roles() {
  test_rt().block_on(Box::pin(async {
    let inner = MemKvStore::new();
    let fail = Rc::new(Cell::new(false));
    let kv = FailWriteBatchKv {
      inner: inner.clone(),
      fail: Rc::clone(&fail),
    };
    let (admin, tid) = seed_tenant(&inner, "if231_write").await;
    register_s3_rule(&admin, tid, "s3/ASSETS/*#put").await;
    let cfg = AnyDbConfig::default();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    let engine =
      Rc::new(EngineCtx::from_backend_with_plane(kv.clone(), plane, &cfg).expect("engine"));
    let host_obj = MemObjStore::new();
    let host = ServerWorkerHost::new(Rc::clone(&engine), host_obj, &[], &[]).expect("host");
    engine
      .tenant_plane()
      .prepare_tenant(tid)
      .await
      .expect("warm");
    host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
    fail.set(true);
    let err = put_obj(&host, "w", b"1").await.expect_err("write failure");
    assert!(
      matches!(&err, WorkerErr::Db(msg) if msg.contains("kv write fault")),
      "{err:?}"
    );
    let ghost = GenericWorkerHost::from_kv(kv, MemObjStore::new(), Rc::new(HostOpGate::default()))
      .expect("ghost");
    ghost
      .tenant_plane()
      .prepare_tenant(tid)
      .await
      .expect("prepare");
    ghost.prepare_bundle(&assets_bundle(tid)).expect("bundle");
    let gerr = put_obj(&ghost, "w", b"2").await.expect_err("write failure");
    assert!(
      matches!(&gerr, WorkerErr::Db(msg) if msg.contains("kv write fault")),
      "{gerr:?}"
    );
  }));
}

#[test]
fn if231_distinct_tenants_same_bucket_binding_are_isolated() {
  test_rt().block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = engine_with_plane(kv.clone(), &AnyDbConfig::default());
    let plane = Rc::clone(engine.tenant_plane());
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_a = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "assets_a", None)
      .await
      .expect("tenant a");
    let tid_a = TenantId::new(child_a.tenant_id).expect("tid_a");
    let child_b = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "assets_b", None)
      .await
      .expect("tenant b");
    let tid_b = TenantId::new(child_b.tenant_id).expect("tid_b");
    assert_ne!(tid_a, tid_b);

    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)
      .expect("rt");
    const SCRIPT: &[u8] = br#"export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const key = url.searchParams.get('k') || 'k1';
    if (req.method === 'PUT') {
      await env.assets.put(key, await req.text());
      return new Response('put-ok', { status: 200 });
    }
    if (req.method === 'GET') {
      const hit = await env.assets.get(key);
      if (hit === null) return new Response('missing', { status: 404 });
      return new Response(await hit.text(), { status: 200 });
    }
    return new Response('method-not-allowed', { status: 405 });
  },
};
"#;
    let b64 = b64_encode(SCRIPT);
    let deploy = |tid: TenantId| {
      format!(
        "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{},\"name\":\"ops\",\"entry\":\"index.js\",\
         \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
         \"bucket_li\":[{{\"binding\":\"assets\",\"prefix\":\"shared\",\"read_only\":false}}],\
         \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
         \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{}\"}}]}}",
        tid.get(),
        SCRIPT.len(),
        b64
      )
    };
    runtime
      .deploy_json(deploy(tid_a).as_bytes(), 0)
      .await
      .expect("deploy a");
    runtime
      .deploy_json(deploy(tid_b).as_bytes(), 0)
      .await
      .expect("deploy b");

    let req = |method: WorkerMethod, body: &[u8]| WorkerReq {
      method,
      url: Box::from("https://worker.test/?k=k1"),
      header_li: Vec::new(),
      body: body.to_vec(),
    };
    let put_a = runtime
      .call_fetch(
        tid_a.get(),
        "ops",
        req(WorkerMethod::Put, b"alpha-v1"),
      )
      .await
      .expect("put a");
    assert_eq!(
      (put_a.status, put_a.body.as_slice()),
      (200, b"put-ok".as_slice())
    );
    let miss_b = runtime
      .call_fetch(tid_b.get(), "ops", req(WorkerMethod::Get, b""))
      .await
      .expect("get b missing");
    assert_eq!(
      (miss_b.status, miss_b.body.as_slice()),
      (404, b"missing".as_slice())
    );
    let put_b = runtime
      .call_fetch(
        tid_b.get(),
        "ops",
        req(WorkerMethod::Put, b"beta-v1"),
      )
      .await
      .expect("put b");
    assert_eq!(
      (put_b.status, put_b.body.as_slice()),
      (200, b"put-ok".as_slice())
    );
    let get_a = runtime
      .call_fetch(tid_a.get(), "ops", req(WorkerMethod::Get, b""))
      .await
      .expect("get a");
    assert_eq!(
      (get_a.status, get_a.body.as_slice()),
      (200, b"alpha-v1".as_slice())
    );
    let get_b = runtime
      .call_fetch(tid_b.get(), "ops", req(WorkerMethod::Get, b""))
      .await
      .expect("get b");
    assert_eq!(
      (get_b.status, get_b.body.as_slice()),
      (200, b"beta-v1".as_slice())
    );

    let key_a = ObjKey::parse(&format!("tenant/{}/shared/k1", tid_a.get())).expect("key a");
    let key_b = ObjKey::parse(&format!("tenant/{}/shared/k1", tid_b.get())).expect("key b");
    assert_eq!(obj.get(&key_a).await.expect("obj a").data, b"alpha-v1");
    assert_eq!(obj.get(&key_b).await.expect("obj b").data, b"beta-v1");
  }));
}
