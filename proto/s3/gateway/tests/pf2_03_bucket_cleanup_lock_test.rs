//! PF2_03 regressions: `bucket_lifecycle_lock_key` coordination between foreground
//! `DeleteBucket` cleanup and background `sweep_pending_cleanups(None)`.

mod common;

use core::{cell::RefCell, future::Future, net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  S3BucketAdapter,
  key::{OBJ_OBJECT_CURRENT, OBJ_PREFIX, OBJ_UPPER, bucket_lifecycle_lock_key, cleanup_bucket_key},
};
use anydb_s3_gateway::{
  DirectFileBody, DirectFileDuplicate, S3GatewayCfg, S3Store, bind_s3_gateway,
};
use anydb_spi_kv::{CdcSource, KeyRange, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::{EngineId, EngineMask, Epoch, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::{spawn_local, time::timeout};
use ordkey::{KeyEncoder, prefix_end};

const LARGE_BLOB_LEN: usize = 32 * 1024;

#[derive(Clone, Default)]
struct PauseDeleteObjStore {
  inner: MemObjStore,
  delete_keys: Rc<RefCell<Vec<String>>>,
  pause_gate: Rc<RefCell<Option<(Shutdown, Shutdown)>>>,
}

macro_rules! fwd_obj {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl ObjStore for PauseDeleteObjStore {
  fwd_obj! {
    put(key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta>;
    get(key: &ObjKey) -> ObjResult<ObjData>;
    range_read(key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>>;
    head(key: &ObjKey) -> ObjResult<ObjMeta>;
    list_page(req: &ListPageReq) -> ObjResult<ListPage>;
    fence_epoch(scope: &str, epoch: Epoch) -> ObjResult<Epoch>;
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let gate = self.pause_gate.borrow_mut().take();
    if let Some((started, resume)) = gate {
      started.trigger();
      resume.wait().await;
    }
    self.delete_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.delete(key, cond).await
  }
}

impl ObjStreamStore for PauseDeleteObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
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

async fn init_plane(kv: MemKvStore) -> TenantPlane<MemKvStore> {
  let plane = TenantPlane::new(kv).expect("tenant plane");
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .expect("bootstrap root");
  plane
}

async fn start_gateway<K, O>(kv: K, obj: O) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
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

async fn count_bucket_object_rows(kv: &MemKvStore, bid: u64) -> usize {
  let start = KeyEncoder::from_sink(vec![OBJ_PREFIX, OBJ_OBJECT_CURRENT])
    .u64(bid)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  kv.scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan object current")
    .len()
}

async fn blob_count<O: ObjStore>(obj: &O) -> usize {
  obj
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .expect("list blobs")
    .item_li
    .len()
}

#[hio::test]
async fn pf2_03_background_sweep_skips_locked_retired_bucket_without_error() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) =
    setup_tenant_owner(&plane, "pf2-03-swp", "pf203s", b"pf2-03-sweep-secret").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj.clone()).await;
  let creds = (ak.as_str(), sk.as_slice());

  let payload = vec![b'P'; LARGE_BLOB_LEN];
  for bkt in ["locked-first", "unlocked-mid", "locked-last"] {
    assert_eq!(
      send_signed((addr, &host), "PUT", &format!("/{bkt}"), creds, &[], b"")
        .await
        .status,
      200
    );
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        &format!("/{bkt}/obj.bin"),
        creds,
        &[],
        &payload
      )
      .await
      .status,
      200
    );
  }

  // Sort allocated bucket IDs so scan order is deterministic (b1 < b2 < b3)
  // regardless of resource ID sharding across buckets.
  let mut ids = [
    bucket_id(&plane, tid, "locked-first").await,
    bucket_id(&plane, tid, "unlocked-mid").await,
    bucket_id(&plane, tid, "locked-last").await,
  ];
  ids.sort_unstable();
  let [b1, b2, b3] = ids;
  assert!(b1 < b2 && b2 < b3);

  let hub = EngineHub::new(S3BucketAdapter);
  for bid in [b1, b2, b3] {
    plane
      .retire_resource(&hub, &session, bid, true)
      .await
      .expect("retire bucket");
    assert!(
      kv.get(&cleanup_bucket_key(bid), None, None)
        .await
        .expect("probe marker")
        .is_some()
    );
  }
  assert_eq!(blob_count(&obj).await, 3);

  // Hold exclusive lifecycle locks on b1 and b3 (simulating concurrent foreground/peer deletes).
  let mut lock1 = kv.begin(None).await.expect("begin lock1");
  lock1
    .lock_keys(
      &[bucket_lifecycle_lock_key(b1).as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::Block,
      None,
    )
    .await
    .expect("acquire lock1");
  let mut lock3 = kv.begin(None).await.expect("begin lock3");
  lock3
    .lock_keys(
      &[bucket_lifecycle_lock_key(b3).as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::Block,
      None,
    )
    .await
    .expect("acquire lock3");

  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");

  // Background sweep must skip b1 and b3 without KeyLocked error while draining b2.
  assert_eq!(
    store
      .sweep_pending_cleanups(None)
      .await
      .expect("sweep skips locked buckets cleanly"),
    1
  );
  assert!(
    kv.get(&cleanup_bucket_key(b2), None, None)
      .await
      .expect("probe b2")
      .is_none()
  );
  assert_eq!(count_bucket_object_rows(&kv, b2).await, 0);
  for bid in [b1, b3] {
    assert!(
      kv.get(&cleanup_bucket_key(bid), None, None)
        .await
        .expect("probe locked marker")
        .is_some()
    );
    assert_eq!(count_bucket_object_rows(&kv, bid).await, 1);
  }
  assert_eq!(blob_count(&obj).await, 2);

  // Release b1 only: sweep drains b1 while continuing to skip b3 cleanly.
  lock1.rollback().await.expect("release lock1");
  assert_eq!(
    store
      .sweep_pending_cleanups(None)
      .await
      .expect("sweep drains b1"),
    1
  );
  assert!(
    kv.get(&cleanup_bucket_key(b1), None, None)
      .await
      .expect("probe b1")
      .is_none()
  );
  assert_eq!(count_bucket_object_rows(&kv, b1).await, 0);
  assert!(
    kv.get(&cleanup_bucket_key(b3), None, None)
      .await
      .expect("probe b3")
      .is_some()
  );
  assert_eq!(blob_count(&obj).await, 1);

  // While only b3 remains and is locked, sweep returns Ok(0) without KeyLocked error.
  assert_eq!(
    store
      .sweep_pending_cleanups(None)
      .await
      .expect("sweep with only locked bucket"),
    0
  );

  // Release b3: sweep finishes b3 and then becomes idempotent.
  lock3.rollback().await.expect("release lock3");
  assert_eq!(
    store
      .sweep_pending_cleanups(None)
      .await
      .expect("sweep drains b3"),
    1
  );
  assert!(
    kv.get(&cleanup_bucket_key(b3), None, None)
      .await
      .expect("probe b3")
      .is_none()
  );
  assert_eq!(count_bucket_object_rows(&kv, b3).await, 0);
  assert_eq!(blob_count(&obj).await, 0);
  assert_eq!(store.sweep_pending_cleanups(None).await.expect("idem"), 0);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn pf2_03_delete_bucket_holds_lifecycle_lock_across_cleanup_and_releases_on_error() {
  let kv = MemKvStore::new();
  let obj = PauseDeleteObjStore::default();
  let plane = init_plane(kv.clone()).await;
  let (tid, session, ak, sk) =
    setup_tenant_owner(&plane, "pf2-03-fg", "pf203f", b"pf2-03-fg-secret").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj.clone()).await;
  let creds = (ak.as_str(), sk.as_slice());

  // 1. Failing DeleteBucket (BucketNotEmpty) must roll back lock_txn cleanly.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ne-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/ne-bkt/keep.txt", creds, &[], b"x")
      .await
      .status,
    200
  );
  let ne_bid = bucket_id(&plane, tid, "ne-bkt").await;
  let ne_del = send_signed((addr, &host), "DELETE", "/ne-bkt", creds, &[], b"").await;
  assert_eq!(ne_del.status, 409);
  assert_eq!(
    xml_tag(ne_del.body_str(), "Code").as_deref(),
    Some("BucketNotEmpty")
  );

  let mut probe_txn = kv.begin(None).await.expect("begin probe");
  probe_txn
    .lock_keys(
      &[bucket_lifecycle_lock_key(ne_bid).as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .expect("BucketNotEmpty must release lifecycle lock");
  probe_txn.rollback().await.expect("rollback probe");

  // 2. Foreground DeleteBucket holds lock_txn across cleanup_retired_bucket_with_stop.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/fg-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/bg-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let fg_bid = bucket_id(&plane, tid, "fg-bkt").await;
  let bg_bid = bucket_id(&plane, tid, "bg-bkt").await;

  // Stage an uncommitted multipart part blob in fg-bkt so DeleteBucket invokes obj.delete
  // during post-retire synchronous cleanup.
  let init_mp = send_signed(
    (addr, &host),
    "POST",
    "/fg-bkt/part.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init_mp.status, 200);
  let uid = xml_tag(init_mp.body_str(), "UploadId").expect("upload id");
  let part_body = vec![b'F'; LARGE_BLOB_LEN];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/fg-bkt/part.bin?partNumber=1&uploadId={uid}"),
      creds,
      &[],
      &part_body
    )
    .await
    .status,
    200
  );

  // Seed and retire bg-bkt with deferred cleanup.
  let bg_body = vec![b'B'; LARGE_BLOB_LEN];
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bg-bkt/item.bin",
      creds,
      &[],
      &bg_body
    )
    .await
    .status,
    200
  );
  plane
    .retire_resource(&EngineHub::new(S3BucketAdapter), &session, bg_bid, true)
    .await
    .expect("retire bg-bkt");
  assert_eq!(blob_count(&obj.inner).await, 2);

  // Pause foreground DeleteBucket inside synchronous cleanup_retired_bucket_with_stop.
  let entered = Shutdown::new();
  let resume = Shutdown::new();
  *obj.pause_gate.borrow_mut() = Some((entered.clone(), resume.clone()));
  let fg_host = host.clone();
  let fg_ak = ak.clone();
  let fg_sk = sk.clone();
  let fg_task = spawn_local(async move {
    send_signed(
      (addr, &fg_host),
      "DELETE",
      "/fg-bkt",
      (fg_ak.as_str(), fg_sk.as_slice()),
      &[],
      b"",
    )
    .await
  });
  timeout(Duration::from_secs(5), entered.wait())
    .await
    .expect("foreground delete must reach post-retire cleanup");

  // While foreground DeleteBucket is paused in cleanup, fg-bkt's marker is present
  // and its lifecycle lock is still held.
  assert!(
    kv.get(&cleanup_bucket_key(fg_bid), None, None)
      .await
      .expect("probe fg marker")
      .is_some()
  );

  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  assert_eq!(
    store
      .sweep_pending_cleanups(None)
      .await
      .expect("background sweep must skip locked fg-bkt without KeyLocked error"),
    1
  );
  assert!(
    kv.get(&cleanup_bucket_key(bg_bid), None, None)
      .await
      .expect("probe bg marker")
      .is_none()
  );
  assert!(
    kv.get(&cleanup_bucket_key(fg_bid), None, None)
      .await
      .expect("fg marker preserved while locked")
      .is_some()
  );
  assert_eq!(obj.delete_keys.borrow().len(), 1);
  assert_eq!(blob_count(&obj.inner).await, 1);

  // Resume foreground DeleteBucket and verify clean completion and lock release.
  resume.trigger();
  let fg_resp = fg_task.await.expect("fg delete join");
  assert_eq!(fg_resp.status, 204);
  assert!(
    kv.get(&cleanup_bucket_key(fg_bid), None, None)
      .await
      .expect("probe fg marker after 204")
      .is_none()
  );
  assert_eq!(obj.delete_keys.borrow().len(), 2);
  assert_eq!(blob_count(&obj.inner).await, 0);

  let mut after_txn = kv.begin(None).await.expect("begin after");
  after_txn
    .lock_keys(
      &[bucket_lifecycle_lock_key(fg_bid).as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .expect("foreground DeleteBucket must release lifecycle lock after cleanup");
  after_txn.rollback().await.expect("rollback after");
  assert_eq!(store.sweep_pending_cleanups(None).await.expect("idem"), 0);

  stop.trigger();
  let _ = srv.await;
}
