//! S11 tests: KV quota leases, uncertain upper-bound convergence, quota enable
//! boundary rejection, and R03 usage row blind overwrites.

use anydb_spi_rel::RowKeyAad;
use anydb_spi_type::KeyspaceId;
mod common;
#[path = "common/gw_base.rs"]
mod gw;

#[path = "s11_s3_quota_lease/cross_gateway.rs"]
mod cross_gateway;

use core::{cell::Cell, future::Future, slice::from_ref, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::OBJ_OBJECT_CURRENT;
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_s3_gateway::{
  NoopQuotaLease, QuotaScopeKey, S3BucketQuotaCfg, S3ErrCode, S3GatewayCfg, S3GatewayHooks,
  S3QuotaLeaseSpi, S3QuotaLedger, S3UsageAccumulator, S3UsageBucketKey, S3UsageCounters,
  S3UsageFlushEntry, S3UsageSink, bind_s3_gateway_with_hooks,
  meta::bucket_lifecycle_lock_key,
  usage_quota::{
    KvQuotaLease, QUOTA_LEASE_TTL_MS, accumulate_s3_usage_kv_rows, encode_s3_usage_kv_rows,
    write_s3_usage_kv_rows,
  },
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem,
};
use anydb_spi_rel::{RelRow, SpiRowCodec};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs, RowScratch, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};
use hio::{
  JoinHandle, join, spawn_local,
  sync::Notify,
  time::{sleep, timeout},
};

type Extra<'a> = &'a [(&'a str, &'a str)];
type Plane = TenantPlane<MemKvStore>;

#[derive(Clone)]
struct Client {
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
}

impl Client {
  fn new(addr: SocketAddr, host: String, ak: String, sk: Vec<u8>) -> Self {
    Self { addr, host, ak, sk }
  }

  async fn call(&self, method: &str, target: &str, extra: Extra<'_>, body: &[u8]) -> HttpResp {
    let host = &self.host;
    let auth = (self.ak.as_str(), self.sk.as_slice());
    send_signed((self.addr, host), method, target, auth, extra, body).await
  }

  async fn ok(&self, method: &str, target: &str, body: &[u8]) -> HttpResp {
    let resp = self.call(method, target, &[], body).await;
    assert!(
      matches!(resp.status, 200 | 204),
      "{method} {target}: {}",
      resp.body_str()
    );
    resp
  }

  async fn put(&self, target: &str, body: &[u8]) {
    self.ok("PUT", target, body).await;
  }

  async fn put_quota(&self, bucket: &str, bytes: u64, objs: u64) {
    let path = format!("/{bucket}?quota");
    self.put(&path, &quota_xml(bytes, objs)).await;
  }

  async fn code(&self, method: &str, target: &str, body: &[u8]) -> u16 {
    self.call(method, target, &[], body).await.status
  }

  async fn put_code(&self, target: &str, body: &[u8]) -> u16 {
    self.code("PUT", target, body).await
  }

  async fn usage_pair(&self, bucket: &str) -> (u64, u64) {
    let resp = self.ok("GET", &format!("/{bucket}?usage"), b"").await;
    let b = xml_tag(resp.body_str(), "LogicalBytes").expect("LogicalBytes");
    let o = xml_tag(resp.body_str(), "ObjectCount").expect("ObjectCount");
    (b.parse().expect("u64 bytes"), o.parse().expect("u64 objs"))
  }

  async fn incarnation(&self, bucket: &str) -> u64 {
    let resp = self.ok("GET", &format!("/{bucket}?usage"), b"").await;
    let v = xml_tag(resp.body_str(), "Incarnation").expect("Incarnation");
    v.parse().expect("u64")
  }

  async fn assert_midflight_rejected(
    &self,
    (kv, plane, tid): (&FaultStore, &Plane, TenantId),
    (bucket, target_obj, msg, expected_usage): (&str, &str, &str, (u64, u64)),
    quota: &[u8],
    inflight: impl Future<Output = HttpResp>,
  ) {
    let bid = bucket_id(plane, tid, bucket).await;
    let ready = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let prefix = bucket_lifecycle_lock_key(bid);
    kv.arm(Fault::PauseLock(
      prefix,
      Rc::clone(&ready),
      Rc::clone(&resume),
    ));
    let enable = async {
      timeout(Duration::from_secs(3), ready.notified())
        .await
        .expect("lock pause");
      self.put(&format!("/{bucket}?quota"), quota).await;
      resume.notify_one();
    };
    let (resp, ()) = join(inflight, enable).await;
    assert_s3_err(&resp, 503, "ServiceUnavailable", msg);
    let obj_path = format!("/{bucket}/{target_obj}");
    assert_eq!(self.code("GET", &obj_path, b"").await, 404);
    let after_path = format!("/{bucket}/after.bin");
    self.put(&after_path, &[0x03u8; 100]).await;
    assert_eq!(self.usage_pair(bucket).await, expected_usage);
  }
}

type TestEnv = (MemKvStore, MemObjStore, Plane, TenantId, String, Vec<u8>);

async fn setup_env(name: &str) -> TestEnv {
  let inner = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(inner.clone()).await;
  let (tid, _, ak, sk) = setup_tenant_owner(&plane, name, name, b"s11-test-secret").await;
  (inner, obj, plane, tid, ak, sk)
}

fn quota_xml(max_bytes: u64, max_objs: u64) -> Vec<u8> {
  format!("<QuotaConfiguration><MaxLogicalBytes>{max_bytes}</MaxLogicalBytes><MaxObjectCount>{max_objs}</MaxObjectCount></QuotaConfiguration>").into_bytes()
}

async fn bucket_id(plane: &Plane, tid: TenantId, bucket: &str) -> u64 {
  let found = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), bucket)
    .await;
  let res = found.expect("resource lookup");
  res.expect("bucket resource").resource_id
}

fn spawn_hooks(
  kv: impl KvStore + CdcSource + Clone + 'static,
  obj: MemObjStore,
  usage: Rc<S3UsageAccumulator<impl S3UsageSink + 'static>>,
  quota: Rc<S3QuotaLedger<impl S3QuotaLeaseSpi + 'static>>,
) -> (SocketAddr, String, Shutdown, JoinHandle<()>) {
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway_with_hooks(
    "127.0.0.1:0".parse().expect("addr"),
    kv,
    obj,
    cfg,
    stop.clone(),
    S3GatewayHooks { usage, quota },
  )
  .expect("bind");
  let local = bound.local_addr().expect("local_addr");
  let host = local.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (local, host, stop, srv)
}

async fn lease_client(
  kv: &MemKvStore,
  obj: &MemObjStore,
  clock: &Rc<Cell<u64>>,
  ak: &str,
  sk: &[u8],
) -> (Client, Shutdown, JoinHandle<()>) {
  let lease = KvQuotaLease::with_clock(kv.clone(), Rc::clone(clock));
  let usage = Rc::new(S3UsageAccumulator::default());
  let quota = Rc::new(S3QuotaLedger::new(lease));
  let (addr, host, stop, srv) = spawn_hooks(kv.clone(), obj.clone(), usage, quota);
  (
    Client::new(addr, host, ak.to_owned(), sk.to_vec()),
    stop,
    srv,
  )
}

async fn stop_srv(stop: Shutdown, srv: JoinHandle<()>) {
  stop.trigger();
  let _ = srv.await;
  sleep(Duration::from_millis(10)).await;
}

// ---- Fault-injecting KV wrapper used by the undetermined and pause tests ----

#[derive(Clone)]
enum Fault {
  LostRolledBack,
  PauseLock(Vec<u8>, Rc<Notify>, Rc<Notify>),
}

#[derive(Clone)]
struct FaultStore {
  inner: MemKvStore,
  fault: Rc<Cell<Option<Fault>>>,
  cas_fail: Rc<Cell<usize>>,
}

impl FaultStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      fault: Rc::default(),
      cas_fail: Rc::default(),
    }
  }

  fn arm(&self, fault: Fault) {
    self.fault.set(Some(fault));
  }

  fn arm_cas_fail(&self, n: usize) {
    self.cas_fail.set(n);
  }
}

struct FaultTxn {
  inner: MemKvTxn,
  fault: Rc<Cell<Option<Fault>>>,
  publishes: bool,
}

fn is_publish_key(key: &[u8]) -> bool {
  key.len() >= 2 && key[0] == b'o' && key[1] == OBJ_OBJECT_CURRENT
}

macro_rules! fwd_read {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl CdcSource for FaultStore {
  fwd_read! {
    poll_cdc(after: CdcCursor, limit: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage>;
  }
}

impl KvStore for FaultStore {
  type Txn = FaultTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fwd_read! {
    get(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(keys: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(range: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(fences: &[ShardFence], start: &[u8], end: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let left = self.cas_fail.get();
    if left > 0 {
      self.cas_fail.set(left - 1);
      return Err(KvErr::VersionMismatch);
    }
    self.inner.write_batch(fences, items, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultTxn {
      inner: self.inner.begin(dl).await?,
      fault: Rc::clone(&self.fault),
      publishes: false,
    })
  }
}

macro_rules! fwd_pub {
  ($($name:ident($key:ident: $key_ty:ty $(, $arg:ident: $ty:ty)*);)*) => {
    $(fn $name(&mut self, $key: $key_ty $(, $arg: $ty)*) -> KvResult<()> {
      self.publishes |= is_publish_key(&$key);
      self.inner.$name($key $(, $arg)*)
    })*
  };
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fwd_read! {
    get(key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(keys: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(range: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  fwd_pub! {
    put(key: Vec<u8>, val: Vec<u8>);
    put_cond(key: Vec<u8>, val: Vec<u8>, cond: WriteCond);
    delete(key: Vec<u8>);
    delete_cond(key: Vec<u8>, cond: WriteCond);
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if let Some(fault) = self.fault.take() {
      match fault {
        Fault::PauseLock(p, ready, resume) if keys.iter().any(|k| k.starts_with(&p)) => {
          ready.notify_one();
          resume.notified().await;
        }
        other => self.fault.set(Some(other)),
      }
    }
    self.inner.lock_keys(keys, mode, wait, dl).await
  }

  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.publishes
      && let Some(fault) = self.fault.take()
    {
      if matches!(fault, Fault::LostRolledBack) {
        self.inner.rollback().await?;
        return Err(KvErr::Undetermined);
      }
      self.fault.set(Some(fault));
    }
    self.inner.commit(fences, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[hio::test]
async fn kv_quota_lease_crash_recovery_expiry_isolation_and_zero_oversell() {
  let (inner, obj, _plane, _tid, ak, sk) = setup_env("s11lease").await;
  let clock = Rc::new(Cell::new(100_000u64));

  let (c, stop, srv) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  c.put("/split-bkt", b"").await;
  c.put_quota("split-bkt", 500, 20).await;
  c.put("/split-bkt/a1.bin", &[0x11u8; 120]).await;
  stop_srv(stop, srv).await;

  let (c, stop_b, srv_b) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  // Crashed gateway credit stays held until the persisted lease expires.
  assert_eq!(c.put_code("/split-bkt/b1.bin", &[0x22u8; 380]).await, 507);
  clock.set(100_000 + QUOTA_LEASE_TTL_MS + 1);
  c.put("/split-bkt/b1.bin", &[0x22u8; 380]).await;
  assert_eq!(c.put_code("/split-bkt/b2.bin", b"z").await, 507);
  assert_eq!(c.usage_pair("split-bkt").await, (500, 2));

  // Incarnation isolation: a recreated bucket gets a fresh lease and usage scope.
  let inc1 = c.incarnation("split-bkt").await;
  for p in ["/split-bkt/a1.bin", "/split-bkt/b1.bin", "/split-bkt"] {
    c.ok("DELETE", p, b"").await;
  }
  c.put("/split-bkt", b"").await;
  assert_ne!(inc1, c.incarnation("split-bkt").await);
  c.put_quota("split-bkt", 500, 20).await;
  c.put("/split-bkt/c1.bin", &[0x33u8; 100]).await;
  assert_eq!(c.usage_pair("split-bkt").await, (100, 1));

  // Concurrent writes across two instances never oversell the shared hard quota.
  let (c2, stop_a2, srv_a2) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  c.put("/race-bkt", b"").await;
  c.put_quota("race-bkt", 100_000, 20).await;
  let mut tasks = Vec::new();
  for i in 0..8usize {
    let w = if i < 4 { c2.clone() } else { c.clone() };
    let p = format!("/race-bkt/r{i}.bin");
    tasks.push(spawn_local(async move {
      w.put_code(&p, &[0x44u8; 15_000]).await
    }));
  }
  let (mut ok_cnt, mut err_cnt) = (0u64, 0u64);
  for task in tasks {
    match task.await.expect("task") {
      200 => ok_cnt += 1,
      507 => err_cnt += 1,
      other => panic!("unexpected status {other}"),
    }
  }
  assert_eq!((ok_cnt, err_cnt), (6, 2));
  let (addr, host, stop_c, srv_c) = start_gateway_with_obj(inner.clone(), obj.clone(), None).await;
  let c3 = Client::new(addr, host, ak, sk);
  assert_eq!(c3.usage_pair("race-bkt").await, (ok_cnt * 15_000, ok_cnt));
  stop_a2.trigger();
  stop_b.trigger();
  stop_srv(stop_c, srv_c).await;
  let _ = (srv_a2.await, srv_b.await);
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn stale_undetermined_bound_converges_while_reservation_is_held() {
  let (inner, obj, plane, tid, ak, sk) = setup_env("s11unc").await;
  let kv = FaultStore::new(inner.clone());
  let ledger = Rc::new(S3QuotaLedger::new(NoopQuotaLease));
  let (addr, host, stop, srv) = spawn_hooks(
    kv.clone(),
    obj.clone(),
    Rc::new(S3UsageAccumulator::default()),
    Rc::clone(&ledger),
  );
  let c = Client::new(addr, host, ak, sk);
  let quota_1k = quota_xml(1000, 10);
  c.ok("PUT", "/unc-bkt", b"").await;
  c.ok("PUT", "/unc-bkt?quota", &quota_1k).await;
  let bid = bucket_id(&plane, tid, "unc-bkt").await;
  let inc = c.incarnation("unc-bkt").await;
  let cfg = S3BucketQuotaCfg {
    max_logical_bytes: 1000,
    max_object_count: 10,
    incarnation: inc,
  };
  let scope = QuotaScopeKey {
    tenant_id: tid,
    bucket_id: bid,
    incarnation: inc,
  };
  let seed = ledger.begin_seed(scope);
  ledger.complete_seed(seed, Some(cfg), KeyVersion::default(), 0, 0);
  // Hold a live reservation while the undetermined write upper bound converges.
  let held = ledger
    .reserve_write(scope, cfg, 200, 1, 1)
    .await
    .expect("held reservation");
  kv.arm(Fault::LostRolledBack);
  let lost = c
    .call("PUT", "/unc-bkt/lost.bin", &[], &[0x55u8; 300])
    .await;
  assert_s3_err(
    &lost,
    500,
    "InternalError",
    "undetermined rolled back write",
  );
  assert!(ledger.committed_usage(scope).is_none());
  assert!(ledger.is_uncertain(scope));
  // get_bucket_usage reconciles the stale upper bound against live KV ground truth.
  assert_eq!(c.usage_pair("unc-bkt").await, (0, 0));
  assert!(!ledger.is_uncertain(scope));
  assert_eq!(ledger.committed_usage(scope), Some((0, 0)));
  // The held reservation still counts: 200 reserved + 900 exceeds the 1000 limit.
  let st = c.put_code("/unc-bkt/over.bin", &[0x66u8; 900]).await;
  assert_eq!(st, 507);
  drop(held);
  c.ok("PUT", "/unc-bkt/over.bin", &[0x66u8; 900]).await;
  assert_eq!(c.usage_pair("unc-bkt").await, (900, 1));

  // Admission retries once after reconciliation instead of rejecting a fitting write.
  c.ok("PUT", "/unc-retry", b"").await;
  c.ok("PUT", "/unc-retry?quota", &quota_1k).await;
  kv.arm(Fault::LostRolledBack);
  let lost = c
    .call("PUT", "/unc-retry/lost.bin", &[], &[0x77u8; 300])
    .await;
  assert_s3_err(&lost, 500, "InternalError", "undetermined rolled back seed");
  c.ok("PUT", "/unc-retry/fit.bin", &[0x88u8; 900]).await;
  assert_eq!(c.usage_pair("unc-retry").await, (900, 1));
  stop_srv(stop, srv).await;
}

#[hio::test]
async fn in_flight_unquoted_writes_are_rejected_across_quota_enable_boundary() {
  let (inner, obj, plane, tid, ak, sk) = setup_env("s11cross").await;
  let kv = FaultStore::new(inner.clone());
  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let c = Client::new(addr, host, ak, sk);
  let quota_10k = quota_xml(10_000, 100);

  // PutObject, CopyObject, and CompleteMultipartUpload all reject mid-flight quota enable.
  c.put("/crossput", b"").await;
  c.put("/crossput/pre.bin", &[0x01u8; 80]).await;
  let put_fut = c.call("PUT", "/crossput/inflight.bin", &[], &[0x02u8; 100]);
  let put_exp = (
    "crossput",
    "inflight.bin",
    "in-flight PUT rejected",
    (180, 2),
  );
  c.assert_midflight_rejected((&kv, &plane, tid), put_exp, &quota_10k, put_fut)
    .await;

  c.put("/crosscopy", b"").await;
  c.put("/crosscopy/src.bin", &[0x04u8; 80]).await;
  let copy_hdr = [("x-amz-copy-source", "/crosscopy/src.bin")];
  let copy_fut = c.call("PUT", "/crosscopy/dst.bin", &copy_hdr, b"");
  let copy_exp = ("crosscopy", "dst.bin", "in-flight copy rejected", (180, 2));
  c.assert_midflight_rejected((&kv, &plane, tid), copy_exp, &quota_10k, copy_fut)
    .await;

  c.put("/crossmp", b"").await;
  c.put("/crossmp/pre.bin", &[0x06u8; 60]).await;
  let init = c.ok("POST", "/crossmp/out.bin?uploads", b"").await;
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  let p_uri = format!("/crossmp/out.bin?partNumber=1&uploadId={uid}");
  let part = c.ok("PUT", &p_uri, &[0x07u8; 50]).await;
  let etag = part.header("etag").expect("part etag").to_owned();
  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
    etag.trim_matches('"')
  );
  let mp_uri = format!("/crossmp/out.bin?uploadId={uid}");
  let mp_fut = c.call("POST", &mp_uri, &[], complete_xml.as_bytes());
  let mp_exp = (
    "crossmp",
    "out.bin",
    "in-flight completion rejected",
    (160, 2),
  );
  c.assert_midflight_rejected((&kv, &plane, tid), mp_exp, &quota_10k, mp_fut)
    .await;
  stop_srv(stop, srv).await;
}

fn decode_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> R {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let row = SpiRowCodec.decode_row_with_aad(&[], raw, &[], &mut scratch, aad);
  R::decode(&row.expect("decode row")).expect("typed row")
}

async fn kv_opt(kv: &MemKvStore, key: &[u8]) -> Option<Vec<u8>> {
  kv.get(key, None, None).await.expect("kv")
}

async fn kv_row<R: RelRow>(kv: &MemKvStore, key: &[u8]) -> R {
  decode_row(key, &kv_opt(kv, key).await.expect("row"))
}

fn flush_entry(
  tid: TenantId,
  bucket_id: u64,
  byte: i64,
  in_byte: u64,
  meta_byte: i64,
  obj: u32,
) -> S3UsageFlushEntry {
  S3UsageFlushEntry {
    key: S3UsageBucketKey {
      tenant_id: tid,
      bucket_id,
      incarnation: 3,
      hour_ts: 3_600_000,
    },
    counters: S3UsageCounters {
      raw: RawUsageDelta::new(0, u64::from(obj), byte).with_io_byte(0, in_byte),
      meta: MetaUsageDelta::new(meta_byte, 0, 0, i64::from(obj)),
    },
  }
}

#[hio::test]
async fn usage_kv_rows_encode_sorted_and_blind_overwrite() {
  let kv = MemKvStore::new();
  let tid = TenantId::new(7).expect("tid");
  let entry_a = flush_entry(tid, 42, 512, 700, 64, 1);
  let rows_a = encode_s3_usage_kv_rows(&entry_a, 9, 4).expect("encode rows");
  assert_ne!(rows_a[0].key, rows_a[1].key);
  let delta: UsageDeltaRow = decode_row(&rows_a[0].key, &rows_a[0].val);
  let delta_ids = (delta.tenant_id, delta.subject_id, delta.hour_ts);
  assert_eq!(delta_ids, (7, 42, 3_600_000));
  let delta_sums = (delta.byte_cnt, delta.obj_cnt, delta.in_byte, delta.req_cnt);
  assert_eq!(delta_sums, (512, 1, 700, 1));
  let meta: UsageMetaDeltaRow = decode_row(&rows_a[1].key, &rows_a[1].val);
  let meta_sums = (meta.node_id, meta.boot_epoch, meta.byte_cnt, meta.obj_cnt);
  assert_eq!(meta_sums, (9, 4, 64, 1));

  let entry_b = flush_entry(tid, 41, 128, 0, 16, 1);
  let rows_b = encode_s3_usage_kv_rows(&entry_b, 9, 4).expect("encode rows b");
  let mut mixed = vec![
    rows_b[0].clone(),
    rows_a[1].clone(),
    rows_b[1].clone(),
    rows_a[0].clone(),
  ];
  let write = write_s3_usage_kv_rows(&kv, &mut mixed);
  write.await.expect("write usage rows");
  assert!(mixed.windows(2).all(|win| win[0].key <= win[1].key));
  for row in &mixed {
    assert_eq!(kv_opt(&kv, &row.key).await.expect("row"), row.val);
  }

  // A second flush for the same key blindly overwrites the earlier value.
  let entry_a2 = flush_entry(tid, 42, 1024, 0, 96, 2);
  let enc = encode_s3_usage_kv_rows(&entry_a2, 9, 4);
  let mut rows_a2 = enc.expect("encode rows a2").to_vec();
  let write = write_s3_usage_kv_rows(&kv, &mut rows_a2);
  write.await.expect("blind overwrite");
  let delta2: UsageDeltaRow = kv_row(&kv, &rows_a2[0].key).await;
  assert_eq!(delta2.byte_cnt, 1024);
  let meta2: UsageMetaDeltaRow = kv_row(&kv, &rows_a2[1].key).await;
  assert_eq!(meta2.obj_cnt, 2);
}

#[hio::test]
async fn accumulate_s3_usage_kv_rows_returns_service_unavailable_on_cas_exhaustion() {
  let inner = MemKvStore::new();
  let kv = FaultStore::new(inner.clone());
  let tid = TenantId::new(11).expect("tid");
  let entry = flush_entry(tid, 71, 512, 0, 64, 1);
  let exp = encode_s3_usage_kv_rows(&entry, 9, 4).expect("encode");

  // Single-entry chunk exhausting all 32 CAS retries must fail with ServiceUnavailable.
  kv.arm_cas_fail(32);
  let fut = accumulate_s3_usage_kv_rows(&kv, from_ref(&entry), 9, 4);
  let err = fut.await.expect_err("32 CAS");
  assert_eq!(err.code(), S3ErrCode::ServiceUnavailable);
  assert!(kv_opt(&inner, &exp[0].key).await.is_none());
  assert!(kv_opt(&inner, &exp[1].key).await.is_none());

  // 31 CAS conflicts still succeed on the 32nd attempt and persist the delta.
  kv.arm_cas_fail(31);
  let fut = accumulate_s3_usage_kv_rows(&kv, from_ref(&entry), 9, 4);
  fut.await.expect("32nd attempt succeeds");
  let d: UsageDeltaRow = kv_row(&inner, &exp[0].key).await;
  let m: UsageMetaDeltaRow = kv_row(&inner, &exp[1].key).await;
  assert_eq!((d.byte_cnt, d.obj_cnt), (512, 1));
  assert_eq!((m.byte_cnt, m.obj_cnt), (64, 1));

  // Multi-entry chunk exhausting 4 batch + 32 per-entry CAS attempts also returns ServiceUnavailable.
  let entry2 = flush_entry(tid, 72, 512, 0, 64, 1);
  kv.arm_cas_fail(36);
  let batch = [entry, entry2];
  let fut = accumulate_s3_usage_kv_rows(&kv, &batch, 9, 4);
  let err = fut.await.expect_err("fallback");
  assert_eq!(err.code(), S3ErrCode::ServiceUnavailable);
}

#[hio::test]
async fn delete_or_shrink_preexisting_objects_never_oversells_across_gateways() {
  let (inner, obj, _plane, _tid, ak, sk) = setup_env("s11delover").await;
  let clock = Rc::new(Cell::new(200_000u64));
  let (cb, stop_b, srv_b) = lease_client(&inner, &obj, &clock, &ak, &sk).await;
  let (cc, stop_c, srv_c) = lease_client(&inner, &obj, &clock, &ak, &sk).await;

  // Exact 100KB -> 145KB regression: deleting or shrinking 45KB pre-existing objects never oversells.
  for (bkt, shrink_to, c_over, c_fit, expected_objs) in [
    ("oversell-bkt", 0usize, 90_000usize, 44_000usize, 3u64),
    ("shrink-bkt", 5_000, 50_000, 39_000, 4u64),
  ] {
    let p_pre = format!("/{bkt}/pre.bin");
    cb.put(&format!("/{bkt}"), b"").await;
    cb.put(&p_pre, &[0x11u8; 45_000]).await;
    cb.put_quota(bkt, 100_000, 500).await;
    cb.put(&format!("/{bkt}/b1.bin"), &[0x22u8; 1_000]).await;
    if shrink_to == 0 {
      cb.ok("DELETE", &p_pre, b"").await;
    } else {
      cb.put(&p_pre, &vec![0x44u8; shrink_to]).await;
    }
    let (co, cf) = (vec![0x33u8; c_over], vec![0x33u8; c_fit]);
    assert_eq!(cc.put_code(&format!("/{bkt}/c_over.bin"), &co).await, 507);
    cc.put(&format!("/{bkt}/c_fit.bin"), &cf).await;
    cb.put(&format!("/{bkt}/b_fit.bin"), &[0x22u8; 54_000])
      .await;
    assert_eq!(cb.put_code(&format!("/{bkt}/b_over.bin"), b"x").await, 507);
    assert_eq!(cc.usage_pair(bkt).await, (99_000, expected_objs));
  }

  stop_b.trigger();
  stop_srv(stop_c, srv_c).await;
  let _ = srv_b.await;
}

#[hio::test]
async fn single_dimension_lease_renew_preserves_other_dimension_credit() {
  let (inner, obj, _plane, _tid, ak, sk) = setup_env("s11sdim").await;
  let clock = Rc::new(Cell::new(300_000u64));
  let (c, stop, srv) = lease_client(&inner, &obj, &clock, &ak, &sk).await;

  // Case 1: need_b > 0, need_o == 0 while all object credits remain in epoch=1 (avail_o == 0).
  c.put("/sdim-bkt", b"").await;
  c.put_quota("sdim-bkt", 100, 5).await;
  c.put("/sdim-bkt/o1.bin", &[0x11u8; 50]).await;
  c.put_quota("sdim-bkt", 1_000, 5).await;
  c.put("/sdim-bkt/o2.bin", &[0x22u8; 200]).await;
  for i in 3..=5 {
    c.put(&format!("/sdim-bkt/o{i}.bin"), &[0x33u8; 10]).await;
  }
  assert_eq!(c.put_code("/sdim-bkt/o6.bin", &[0x66u8; 10]).await, 507);
  assert_eq!(c.usage_pair("sdim-bkt").await, (280, 5));

  // Case 2: need_b == 0, need_o > 0 after enabling object quota on a byte-leased bucket.
  c.put("/add-obj-dim", b"").await;
  c.put_quota("add-obj-dim", 500, 0).await;
  c.put("/add-obj-dim/k1.bin", &[0x77u8; 100]).await;
  c.put_quota("add-obj-dim", 500, 3).await;
  c.put("/add-obj-dim/k2.bin", &[0x88u8; 200]).await;
  assert_eq!(c.usage_pair("add-obj-dim").await, (300, 2));

  stop_srv(stop, srv).await;
}
