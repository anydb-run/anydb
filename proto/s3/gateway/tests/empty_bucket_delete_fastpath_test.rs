//! Regression tests for empty-bucket `DELETE /{bucket}` fast path,
//! immediate same-name recreate isolation, and strict enforcement/cleanup for
//! non-empty, multipart-active, and Object-Lock-enabled buckets.

mod common;
#[path = "common/gw_err.rs"]
mod gw_err;
#[path = "common/gw_plane.rs"]
mod gw_plane;

use core::{cell::Cell, net::SocketAddr};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{
  OBJ_PREFIX, bucket_cfg_range, cleanup_bucket_key, decode_cleanup_bucket_key,
  mp_part_bucket_range, mp_upload_bucket_range, mp_upload_index_bucket_range,
};
use anydb_s3_gateway::{
  DirectFileBody, DirectFileDuplicate, S3GatewayCfg, S3Store, bind_s3_gateway,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{ListPageReq, ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use gw_err::assert_s3_err;
use gw_plane::init_plane;
use hio::{
  spawn_local,
  time::{try_reset_wall_clock, try_set_wall_clock_us},
};

const LARGE_PART_LEN: usize = 32 * 1024;
const LOCK_BASE_SEC: u64 = 1_767_225_600;
const RET_UNTIL_ISO: &str = "2026-01-01T00:05:00Z";
const AFTER_EXPIRY_SEC: u64 = 1_767_226_000;

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  obj_scans: Rc<Cell<usize>>,
  marker_deletes: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      obj_scans: Rc::new(Cell::new(0)),
      marker_deletes: Rc::new(Cell::new(0)),
    }
  }

  fn snapshot(&self) -> (usize, usize) {
    (self.obj_scans.get(), self.marker_deletes.get())
  }
}

struct CountingTxn {
  inner: MemKvTxn,
  marker_deletes: Rc<Cell<usize>>,
  saw_marker_delete: bool,
}

macro_rules! fwd_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl CdcSource for CountingKv {
  fwd_kv! {
    poll_cdc(a: CdcCursor, l: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage>;
  }
}

impl KvStore for CountingKv {
  type Txn = CountingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.start.starts_with(&[OBJ_PREFIX]) {
      self.obj_scans.set(self.obj_scans.get() + 1);
    }
    self.inner.scan(range, ts, dl).await
  }

  fwd_kv! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], i: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingTxn {
      inner: self.inner.begin(dl).await?,
      marker_deletes: Rc::clone(&self.marker_deletes),
      saw_marker_delete: false,
    })
  }
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fwd_kv! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.inner.put(k, v)
  }

  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(k, v, cond)
  }

  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.saw_marker_delete |= decode_cleanup_bucket_key(&k).is_some();
    self.inner.delete(k)
  }

  fn delete_cond(&mut self, k: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.saw_marker_delete |= decode_cleanup_bucket_key(&k).is_some();
    self.inner.delete_cond(k, cond)
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(keys, mode, wait, dl).await
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn commit(self, f: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    let saw_del = self.saw_marker_delete;
    let cnt = Rc::clone(&self.marker_deletes);
    let res = self.inner.commit(f, dl).await;
    if res.is_ok() && saw_del {
      cnt.set(cnt.get() + 1);
    }
    res
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

async fn start_no_sweep_gateway<K, O>(
  kv: K,
  obj: O,
) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
where
  K: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  DirectFileDuplicate<O>: DirectFileBody,
{
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    base_domain: None,
    max_skew_secs: None,
    cleanup_sweep_interval: None,
    ..S3GatewayCfg::default()
  };
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("bind addr");
  let bound = bind_s3_gateway(addr, kv, obj, cfg, stop.clone()).expect("bind gateway");
  let local = bound.local_addr().expect("local addr");
  let host = local.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (local, host, stop, srv)
}

async fn bucket_id(plane: &TenantPlane<MemKvStore>, tid: TenantId, bucket: &str) -> u64 {
  plane
    .resource_by_name(tid, "default", EngineId::S3.get(), bucket)
    .await
    .expect("lookup bucket")
    .expect("bucket exists")
    .resource_id
}

async fn range_empty(kv: &MemKvStore, (start, end): (Vec<u8>, Vec<u8>)) -> bool {
  kv.scan(&KeyRange::forward(start, end, 4), None, None)
    .await
    .expect("scan range")
    .is_empty()
}

#[hio::test]
async fn empty_bucket_delete_fastpath_skips_redundant_cleanup_and_isolates_recreate() {
  let raw_kv = MemKvStore::new();
  let kv = CountingKv::new(raw_kv.clone());
  let obj = MemObjStore::new();
  let plane = init_plane(raw_kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "fast-del", "fastdel", b"fast-del-secret").await;
  let (addr, host, stop, srv) = start_no_sweep_gateway(kv.clone(), obj.clone()).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/fast-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let old_id = bucket_id(&plane, tid, "fast-bkt").await;

  let before = kv.snapshot();
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/fast-bkt", creds, &[], b"")
      .await
      .status,
    204
  );
  let after = kv.snapshot();
  let scans_used = after.0 - before.0;
  let marker_dels = after.1 - before.1;
  assert!(
    scans_used <= 7,
    "empty bucket delete must avoid 13+ KV scans, saw {scans_used}"
  );
  assert_eq!(
    marker_dels, 0,
    "clean empty bucket delete must defer marker cleanup without sync delete txn"
  );
  assert!(
    raw_kv
      .get(&cleanup_bucket_key(old_id), None, None)
      .await
      .expect("get old marker")
      .is_some()
  );
  assert_eq!(
    send_signed((addr, &host), "HEAD", "/fast-bkt", creds, &[], b"")
      .await
      .status,
    404
  );
  assert_s3_err(
    &send_signed((addr, &host), "GET", "/fast-bkt", creds, &[], b"").await,
    404,
    "NoSuchBucket",
    "deleted bucket get",
  );

  // Immediately recreate with the same name before background sweep runs.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/fast-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let new_id = bucket_id(&plane, tid, "fast-bkt").await;
  assert_ne!(old_id, new_id);
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/fast-bkt/fresh.txt",
      creds,
      &[],
      b"recreated-payload"
    )
    .await
    .status,
    200
  );
  let cors_xml = b"<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
  assert_eq!(
    send_signed((addr, &host), "PUT", "/fast-bkt?cors", creds, &[], cors_xml)
      .await
      .status,
    200
  );

  // Deferred sweep of `old_id` must clear only `old_id` and leave `new_id` untouched.
  let store = S3Store::new(raw_kv.clone(), obj).expect("store");
  assert_eq!(store.sweep_pending_cleanups(None).await.expect("sweep"), 1);
  assert!(
    raw_kv
      .get(&cleanup_bucket_key(old_id), None, None)
      .await
      .expect("old marker cleared")
      .is_none()
  );
  assert_eq!(store.sweep_pending_cleanups(None).await.expect("idem"), 0);

  let got = send_signed((addr, &host), "GET", "/fast-bkt/fresh.txt", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, b"recreated-payload");
  assert_eq!(
    send_signed((addr, &host), "GET", "/fast-bkt?cors", creds, &[], b"")
      .await
      .status,
    200
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn non_empty_and_versioned_delete_marker_buckets_strictly_rejected() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "non-empty", "nonempty", b"nonempty-secret").await;
  let (addr, host, stop, srv) = start_no_sweep_gateway(kv, obj).await;
  let creds = (ak.as_str(), sk.as_slice());

  // Live object strictly rejected with 409 BucketNotEmpty.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ne-obj", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ne-obj/k.txt", creds, &[], b"v1")
      .await
      .status,
    200
  );
  let del_live = send_signed((addr, &host), "DELETE", "/ne-obj", creds, &[], b"").await;
  assert_s3_err(&del_live, 409, "BucketNotEmpty", "live object");

  // Versioned bucket with only a delete marker (no current live body) is also non-empty.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ne-ver", creds, &[], b"")
      .await
      .status,
    200
  );
  let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/ne-ver?versioning",
      creds,
      &[],
      ver_xml
    )
    .await
    .status,
    200
  );
  let put_v1 = send_signed((addr, &host), "PUT", "/ne-ver/doc.txt", creds, &[], b"v1").await;
  assert_eq!(put_v1.status, 200);
  let v1 = put_v1
    .header("x-amz-version-id")
    .expect("v1 version id")
    .to_owned();
  let del_dm = send_signed((addr, &host), "DELETE", "/ne-ver/doc.txt", creds, &[], b"").await;
  assert_eq!(del_dm.status, 204);
  let dm_vid = del_dm
    .header("x-amz-version-id")
    .expect("delete marker version id")
    .to_owned();

  let del_with_versions = send_signed((addr, &host), "DELETE", "/ne-ver", creds, &[], b"").await;
  assert_s3_err(
    &del_with_versions,
    409,
    "BucketNotEmpty",
    "versioned bucket with delete marker",
  );

  // Removing only v1 leaves the delete marker, so BucketNotEmpty still rejects.
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/ne-ver/doc.txt?versionId={v1}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );
  let del_only_dm = send_signed((addr, &host), "DELETE", "/ne-ver", creds, &[], b"").await;
  assert_s3_err(&del_only_dm, 409, "BucketNotEmpty", "only delete marker");

  // Once the delete marker is purged, DeleteBucket succeeds cleanly.
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/ne-ver/doc.txt?versionId={dm_vid}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/ne-ver", creds, &[], b"")
      .await
      .status,
    204
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn bucket_with_active_multipart_drains_parts_and_blobs_synchronously() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "mp-clean", "mpclean", b"mp-clean-secret").await;
  let (addr, host, stop, srv) = start_no_sweep_gateway(kv.clone(), obj.clone()).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/mp-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = bucket_id(&plane, tid, "mp-bkt").await;

  let init = send_signed(
    (addr, &host),
    "POST",
    "/mp-bkt/item.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
  let part_body = vec![b'M'; LARGE_PART_LEN];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/mp-bkt/item.bin?partNumber=1&uploadId={uid}"),
      creds,
      &[],
      &part_body
    )
    .await
    .status,
    200
  );
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 16))
      .await
      .expect("list blobs")
      .item_li
      .len(),
    1
  );

  // Empty bucket with active multipart upload succeeds and drains upload/part/blob synchronously.
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/mp-bkt", creds, &[], b"")
      .await
      .status,
    204
  );
  assert!(
    kv.get(&cleanup_bucket_key(bid), None, None)
      .await
      .expect("marker")
      .is_none()
  );
  assert!(range_empty(&kv, mp_upload_bucket_range(bid)).await);
  assert!(range_empty(&kv, mp_part_bucket_range(bid)).await);
  assert!(range_empty(&kv, mp_upload_index_bucket_range(bid)).await);
  assert!(
    obj
      .list_page(&ListPageReq::prefix("", 16))
      .await
      .expect("list blobs after delete")
      .item_li
      .is_empty()
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn object_lock_bucket_rejects_locked_objects_and_cleans_configs_when_empty() {
  try_set_wall_clock_us(LOCK_BASE_SEC * 1_000_000).expect("pin wall clock");
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "lock-del", "lockdel", b"lock-del-secret").await;
  let (addr, host, stop, srv) = start_no_sweep_gateway(kv.clone(), obj.clone()).await;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/lock-bkt",
      creds,
      &[("x-amz-bucket-object-lock-enabled", "true")],
      b""
    )
    .await
    .status,
    200
  );
  let bid = bucket_id(&plane, tid, "lock-bkt").await;

  let payload = vec![b'L'; LARGE_PART_LEN];
  let put_locked = send_signed(
    (addr, &host),
    "PUT",
    "/lock-bkt/comp.bin",
    creds,
    &[
      ("x-amz-object-lock-mode", "COMPLIANCE"),
      ("x-amz-object-lock-retain-until-date", RET_UNTIL_ISO),
    ],
    &payload,
  )
  .await;
  assert_eq!(put_locked.status, 200);
  let vid = put_locked
    .header("x-amz-version-id")
    .expect("locked version id")
    .to_owned();

  // Both DeleteBucket and version DeleteObject must strictly reject while retention is active.
  let del_bkt = send_signed((addr, &host), "DELETE", "/lock-bkt", creds, &[], b"").await;
  assert_s3_err(&del_bkt, 409, "BucketNotEmpty", "locked object in bucket");

  let del_ver = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/lock-bkt/comp.bin?versionId={vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_s3_err(&del_ver, 403, "AccessDenied", "compliance retention active");
  assert!(!range_empty(&kv, bucket_cfg_range(bid)).await);
  assert_eq!(
    obj
      .list_page(&ListPageReq::prefix("", 16))
      .await
      .expect("list blobs")
      .item_li
      .len(),
    1
  );

  // Advance wall clock past retention expiry, purge the version, then delete the bucket.
  try_set_wall_clock_us(AFTER_EXPIRY_SEC * 1_000_000).expect("advance wall clock");
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/lock-bkt/comp.bin?versionId={vid}"),
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/lock-bkt", creds, &[], b"")
      .await
      .status,
    204
  );
  assert!(range_empty(&kv, bucket_cfg_range(bid)).await);
  assert!(
    kv.get(&cleanup_bucket_key(bid), None, None)
      .await
      .expect("marker")
      .is_none()
  );
  assert!(
    obj
      .list_page(&ListPageReq::prefix("", 16))
      .await
      .expect("blobs after expiry delete")
      .item_li
      .is_empty()
  );

  let _ = try_reset_wall_clock();
  stop.trigger();
  let _ = srv.await;
}
