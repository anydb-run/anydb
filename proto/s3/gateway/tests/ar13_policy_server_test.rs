//! Regression tests for AR13_01 (20 KiB policy limit + O(1) duplicate-key set) and
//! AR13_03 (BoundS3Server early-exit sweep shutdown + paginated failure-isolated sweep).

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{
  bucket_object_range, cleanup_bucket_all_range, cleanup_bucket_key, cleanup_upload_all_range,
  cleanup_upload_key,
};
use anydb_s3_gateway::{
  BoundS3Server, DirectFileBody, DirectFileDuplicate, S3GatewayCfg, S3QuotaLedger, S3Store,
  S3UsageAccumulator, bind_s3_gateway,
  error::S3ErrCode,
  meta::{
    BLOB_KIND_OBJECT, BLOB_KIND_PART, MultipartPartRecord, MultipartUploadRecord, ScopedBlobCoord,
    bucket_cfg_key, cors_route_key, mp_part_key, mp_part_range, mp_upload_index_bucket_range,
    mp_upload_index_key, mp_upload_key, push_unique_fence,
  },
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn,
  ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use gw::assert_s3_err;
use hio::{
  spawn_local,
  time::{sleep, timeout},
};

macro_rules! sweep_ok {
  ($s:expr) => {
    $s.sweep_pending_cleanups(None).await.expect("sweep ok")
  };
}
macro_rules! sweep_err {
  ($s:expr) => {
    $s.sweep_pending_cleanups(None).await.expect_err("e").code()
  };
}
macro_rules! sweep_until_ok {
  ($s:expr, $max:expr) => {{
    let mut got = 0usize;
    for _ in 0..$max {
      if let Ok(n) = $s.sweep_pending_cleanups(None).await
        && n > 0
      {
        got = n;
        break;
      }
    }
    assert_eq!(got, 1);
  }};
}
macro_rules! mem_store {
  () => {{
    let (kv, obj) = (MemKvStore::new(), FailDeleteObjStore::new());
    (kv.clone(), obj.clone(), S3Store::new(kv, obj).expect("s"))
  }};
}

#[derive(Clone, Default)]
struct FailDeleteObjStore {
  inner: MemObjStore,
  recorded_puts: Rc<RefCell<Vec<String>>>,
  fail_key_substr: Rc<RefCell<Option<String>>>,
  delete_calls: Rc<Cell<usize>>,
  pause_gate: Rc<RefCell<Option<(Shutdown, Shutdown)>>>,
}

impl FailDeleteObjStore {
  fn new() -> Self {
    Self::default()
  }
  fn should_fail(&self, key: &ObjKey) -> bool {
    self
      .fail_key_substr
      .borrow()
      .as_deref()
      .is_some_and(|s| key.as_str().contains(s))
  }
}

macro_rules! fwd_obj {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl ObjStore for FailDeleteObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self
      .recorded_puts
      .borrow_mut()
      .push(key.as_str().to_owned());
    self.inner.put(key, data, cond).await
  }
  fwd_obj! {
    get(key: &ObjKey) -> ObjResult<ObjData>;
    range_read(key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>>;
    head(key: &ObjKey) -> ObjResult<ObjMeta>;
    list_page(req: &ListPageReq) -> ObjResult<ListPage>;
    fence_epoch(scope: &str, epoch: Epoch) -> ObjResult<Epoch>;
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.delete_calls.set(self.delete_calls.get() + 1);
    let gate = self.pause_gate.borrow_mut().take();
    if let Some((started, resume)) = gate {
      started.trigger();
      resume.wait().await;
    }
    if self.should_fail(key) {
      Err(ObjErr::InvalidKey)
    } else {
      self.inner.delete(key, cond).await
    }
  }
}

impl ObjStreamStore for FailDeleteObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self
      .recorded_puts
      .borrow_mut()
      .push(init.key.as_str().to_owned());
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[derive(Clone, Default)]
struct FailScanKvStore {
  inner: MemKvStore,
  fail_on_nth_scan: Rc<Cell<usize>>,
  fail_prefix: Rc<RefCell<Vec<u8>>>,
  scan_starts: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl FailScanKvStore {
  fn new() -> Self {
    Self::default()
  }
}

macro_rules! fwd_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for FailScanKvStore {
  type Txn = <MemKvStore as KvStore>::Txn;
  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  fwd_kv! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], i: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
    begin(dl: Option<DeadlineMs>) -> KvResult<Self::Txn>;
  }
  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let n = if range.start.starts_with(&self.fail_prefix.borrow()) {
      self.fail_on_nth_scan.get()
    } else {
      0
    };
    if n > 0 {
      self.fail_on_nth_scan.set(n - 1);
      if n == 1 {
        return Err(KvErr::LockTimeout);
      }
    }
    self.scan_starts.borrow_mut().push(range.start.clone());
    self.inner.scan(range, ts, dl).await
  }
}

impl CdcSource for FailScanKvStore {
  async fn poll_cdc(&self, a: CdcCursor, l: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage> {
    self.inner.poll_cdc(a, l, dl).await
  }
}

fn bind_test<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
>(
  kv: B,
  obj: O,
  interval: Option<Duration>,
  stop: Shutdown,
) -> BoundS3Server<B, O>
where
  DirectFileDuplicate<O>: DirectFileBody,
{
  let mut cfg = S3GatewayCfg::default();
  (cfg.max_skew_secs, cfg.cleanup_sweep_interval) = (None, interval);
  bind_s3_gateway("127.0.0.1:0".parse().expect("addr"), kv, obj, cfg, stop).expect("bind")
}

async fn put_kv_batches<B: KvStore>(kv: &B, mut items: Vec<(Vec<u8>, Vec<u8>)>) {
  while !items.is_empty() {
    let chunk_len = items.len().min(128);
    let (mut txn, mut fences) = (kv.begin(None).await.expect("begin"), Vec::new());
    for (k, v) in items.drain(..chunk_len) {
      push_unique_fence(kv, &mut fences, &k).expect("fence");
      txn.put(k, v).expect("put");
    }
    txn.commit(&fences, None).await.expect("commit");
  }
}

fn part_coord(bucket: u64, upload: u64, number: u32) -> ScopedBlobCoord {
  ScopedBlobCoord::new(
    TenantId::ROOT,
    bucket,
    BLOB_KIND_PART,
    &format!("{upload:016x}/{number}"),
    1,
  )
}

fn part_rec_val(part_number: u32, coord: Option<ScopedBlobCoord>) -> Vec<u8> {
  icode::encode(&MultipartPartRecord {
    part_number,
    blob_coord: coord,
    ..Default::default()
  })
}

async fn kv_get<B: KvStore>(kv: &B, key: &[u8]) -> Option<Vec<u8>> {
  kv.get(key, None, None).await.expect("get")
}

async fn kv_scan<B: KvStore>(kv: &B, (s, e): (Vec<u8>, Vec<u8>)) -> Vec<KvPair> {
  kv.scan(&KeyRange::forward(s, e, 16), None, None)
    .await
    .expect("scan")
}

async fn put_coord(obj: &FailDeleteObjStore, coord: ScopedBlobCoord, data: &[u8]) {
  let ok = coord.to_obj_key().expect("ok");
  obj.put(&ok, data, PutCond::default()).await.expect("put");
}

async fn seed_failing_upload_prefix<B: KvStore>(
  kv: &B,
  obj: &FailDeleteObjStore,
  cnt: usize,
  bound_mk: &[u8],
) {
  let mut items = Vec::with_capacity(cnt * 2);
  for i in 0..cnt {
    let uid = i as u64;
    let fk = cleanup_upload_key(0, uid);
    assert!(fk.as_slice() < bound_mk);
    items.extend([
      (fk, vec![1]),
      (
        mp_part_key(0, uid, 1),
        part_rec_val(1, Some(part_coord(0, uid, 1))),
      ),
    ]);
  }
  put_kv_batches(kv, items).await;
  *obj.fail_key_substr.borrow_mut() = Some(String::from("/bucket/0/mp/"));
}

async fn seed_tail_upload(
  kv: &MemKvStore,
  obj: &FailDeleteObjStore,
  cnt: usize,
  tail: u64,
) -> Vec<u8> {
  let tail_coord = part_coord(9, tail, 1);
  put_coord(obj, tail_coord, b"tail").await;
  let mk = cleanup_upload_key(9, tail);
  seed_failing_upload_prefix(kv, obj, cnt, &mk).await;
  let recs = vec![
    (mk.clone(), vec![1]),
    (mp_part_key(9, tail, 1), part_rec_val(1, Some(tail_coord))),
  ];
  put_kv_batches(kv, recs).await;
  mk
}

macro_rules! up_rec {
  () => {{
    let mut rec = MultipartUploadRecord::default();
    rec.key = String::from("obj");
    icode::encode(&rec)
  }};
}

async fn setup_sweep_env(
  name: &str,
  slug: &str,
  secret: &[u8],
) -> (MemKvStore, FailDeleteObjStore, String, Vec<u8>) {
  let (kv, obj) = (MemKvStore::new(), FailDeleteObjStore::new());
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_, _, ak, sk) = setup_tenant_owner(&plane, name, slug, secret).await;
  (kv, obj, ak, sk)
}

async fn stage_bucket_aborted_uploads(
  kv: &MemKvStore,
  obj: &FailDeleteObjStore,
  creds: (&str, &[u8]),
  (bkt, pfx): (&str, &str),
  (cnt, parts): (usize, u32),
) {
  let stop = Shutdown::new();
  let bound = bind_test(kv.clone(), obj.clone(), None, stop.clone());
  let (addr, srv) = (
    bound.local_addr().expect("addr"),
    spawn_local(async move { bound.serve().await }),
  );
  let host = addr.to_string();

  macro_rules! req {
    ($m:expr, $p:expr, $b:expr) => {
      send_signed((addr, &host), $m, $p, creds, &[], $b).await
    };
  }
  assert_eq!(req!("PUT", &format!("/{bkt}"), b"").status, 200);
  *obj.fail_key_substr.borrow_mut() = Some(String::from("mp/"));
  let part_17k = vec![0x5au8; 17 * 1024];
  for i in 0..cnt {
    let path = if cnt == 1 {
      format!("/{bkt}/{pfx}")
    } else {
      format!("/{bkt}/{pfx}-{i:03}")
    };
    let init = req!("POST", &format!("{path}?uploads"), b"");
    assert_eq!(init.status, 200);
    let uid = xml_tag(init.body_str(), "UploadId").expect("uid");
    for pn in 1..=parts {
      let up = req!(
        "PUT",
        &format!("{path}?partNumber={pn}&uploadId={uid}"),
        &part_17k
      );
      assert!(up.status == 200 && up.header("etag").is_some());
    }
    assert_eq!(
      req!("DELETE", &format!("{path}?uploadId={uid}"), b"").status,
      204
    );
  }
  stop.trigger();
  srv.await.expect("stage join").expect("stage serve");
  *obj.fail_key_substr.borrow_mut() = None;
}

async fn run_paused_sweep_and_stop(kv: &MemKvStore, obj: &FailDeleteObjStore) -> u64 {
  obj.delete_calls.set(0);
  let (entered, resume) = (Shutdown::new(), Shutdown::new());
  *obj.pause_gate.borrow_mut() = Some((entered.clone(), resume.clone()));
  let stop = Shutdown::new();
  let bound = bind_test(
    kv.clone(),
    obj.clone(),
    Some(Duration::from_millis(5)),
    stop.clone(),
  );
  let srv = spawn_local(async move { bound.serve().await });
  entered.wait().await;
  let scans_at_pause = kv.scan_call_cnt();
  stop.trigger();
  resume.trigger();
  timeout(Duration::from_millis(500), srv)
    .await
    .expect("stop")
    .expect("join")
    .expect("serve");
  scans_at_pause
}

async fn blob_count(obj: &FailDeleteObjStore, limit: usize) -> usize {
  obj
    .list_page(&ListPageReq::prefix("", limit))
    .await
    .expect("list")
    .item_li
    .len()
}

async fn assert_drained(
  kv: &MemKvStore,
  obj: &FailDeleteObjStore,
  mk: &[u8],
  range: Option<(Vec<u8>, Vec<u8>)>,
) {
  assert_eq!(kv_get(kv, mk).await, None);
  if let Some(r) = range {
    assert!(kv_scan(kv, r).await.is_empty());
  }
  assert_eq!(blob_count(obj, 16).await, 0);
}

#[path = "ar13_policy_server/drain_budget_and_scope.rs"]
mod drain_budget_and_scope;
#[path = "ar13_policy_server/policy_and_sweep.rs"]
mod policy_and_sweep;
