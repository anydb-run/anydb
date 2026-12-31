//! LA5_33 regressions for multipart upload lifecycle scan cursors surviving round budgets.

mod common;

use core::{cell::Cell, net::SocketAddr, time::Duration};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::{
  cleanup_bucket_key, cleanup_upload_key, mp_part_key, mp_upload_bucket_range, mp_upload_index_key,
  mp_upload_key, object_current_key,
};
use anydb_s3_gateway::{
  S3GatewayCfg, S3Store, bind_s3_gateway,
  meta::{DEFAULT_BUCKET_NS, MultipartPartRecord, MultipartUploadRecord},
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp, push_unique_fence,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::{spawn_local, time::timeout};

const MS_PER_DAY: u64 = 86_400_000;

#[derive(Clone)]
struct ScanCountKv {
  inner: MemKvStore,
  scans: Rc<Cell<u64>>,
}

impl ScanCountKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      scans: Rc::new(Cell::new(0)),
    }
  }

  fn base(&self) -> MemKvStore {
    self.inner.clone()
  }

  fn reset_scans(&self) {
    self.scans.set(0);
  }

  fn scan_count(&self) -> u64 {
    self.scans.get()
  }
}

macro_rules! fwd_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for ScanCountKv {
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
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scans.set(self.scans.get().saturating_add(1));
    self.inner.scan(range, ts, dl).await
  }

  fwd_kv! {
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], i: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
    begin(dl: Option<DeadlineMs>) -> KvResult<Self::Txn>;
  }
}

impl CdcSource for ScanCountKv {
  async fn poll_cdc(&self, a: CdcCursor, l: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage> {
    self.inner.poll_cdc(a, l, dl).await
  }
}

async fn seed_uploads(kv: &MemKvStore, bucket_id: u64, uploads: &[(u64, String)]) {
  for chunk in uploads.chunks(256) {
    let mut fences = Vec::new();
    let mut items = Vec::new();
    for (upload_id, key) in chunk {
      let rec = MultipartUploadRecord {
        key: key.clone(),
        created_ms: 0,
        ..MultipartUploadRecord::default()
      };
      let up_key = mp_upload_key(bucket_id, *upload_id);
      push_unique_fence(kv, &mut fences, &up_key).expect("fence upload");
      items.push(WriteItem {
        key: up_key,
        op: WriteOp::Put(icode::encode(&rec)),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fences, &items, None)
      .await
      .expect("seed uploads");
  }
}

async fn seed_upload_part(kv: &MemKvStore, bucket_id: u64, upload_id: u64, key: &str) {
  let part = MultipartPartRecord {
    part_number: 1,
    size_byte: 4,
    stored_byte: 4,
    inline_data: b"part".to_vec(),
    ..MultipartPartRecord::default()
  };
  let mut fences = Vec::new();
  let part_key = mp_part_key(bucket_id, upload_id, 1);
  let index_key = mp_upload_index_key(bucket_id, key, upload_id);
  for key in [&part_key, &index_key] {
    push_unique_fence(kv, &mut fences, key).expect("fence part");
  }
  let items = [
    WriteItem {
      key: part_key,
      op: WriteOp::Put(icode::encode(&part)),
      cond: WriteCond::None,
    },
    WriteItem {
      key: index_key,
      op: WriteOp::Put(vec![1]),
      cond: WriteCond::None,
    },
  ];
  kv.write_batch(&fences, &items, None)
    .await
    .expect("seed upload part");
}

async fn upload_rows(kv: &MemKvStore, bucket_id: u64) -> Vec<KvPair> {
  let (start, end) = mp_upload_bucket_range(bucket_id);
  kv.scan(&KeyRange::forward(start, end, 5000), None, None)
    .await
    .expect("scan uploads")
}

async fn create_bucket(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  name: &str,
  lifecycle_xml: &[u8],
  versioning: bool,
) {
  assert_eq!(
    send_signed((addr, host), "PUT", &format!("/{name}"), creds, &[], b"")
      .await
      .status,
    200
  );
  if versioning {
    assert_eq!(
      send_signed(
        (addr, host),
        "PUT",
        &format!("/{name}?versioning"),
        creds,
        &[],
        br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
      )
      .await
      .status,
      200
    );
  }
  assert_eq!(
    send_signed(
      (addr, host),
      "PUT",
      &format!("/{name}?lifecycle"),
      creds,
      &[],
      lifecycle_xml
    )
    .await
    .status,
    200
  );
}

#[hio::test]
async fn la5_33_upload_tail_resumes_after_budget_and_gateway_restart() {
  let kv = ScanCountKv::new();
  let base = kv.base();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(base.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "la533", "la533", b"secret-la533-tail").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  let abort_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>abort-tmp</ID>
      <Filter><Prefix>tmp/</Prefix></Filter>
      <Status>Enabled</Status>
      <AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>
    </Rule>
  </LifecycleConfiguration>"#;
  create_bucket(addr, &host, creds, "la533-tail", abort_xml, false).await;
  let bucket = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "la533-tail")
    .await
    .expect("lookup bucket")
    .expect("bucket");
  let bucket_id = bucket.resource_id;

  let mut uploads = Vec::with_capacity(3969);
  for idx in 0..3968_u64 {
    uploads.push((idx + 1, format!("other/{idx:05}.dat")));
  }
  uploads.push((3969, String::from("tmp/tail.bin")));
  seed_uploads(&base, bucket_id, &uploads).await;
  seed_upload_part(&base, bucket_id, 3969, "tmp/tail.bin").await;

  let eval_now_ms = 2 * MS_PER_DAY;
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  kv.reset_scans();
  let actions = store
    .sweep_lifecycle_at(eval_now_ms)
    .await
    .expect("round one sweep");
  assert_eq!(actions, 0, "tail upload must not be reached in round one");
  assert!(
    kv.scan_count() <= 32,
    "round one must stay within 32 pages, used {}",
    kv.scan_count()
  );
  let tail_key = mp_upload_key(bucket_id, 3969);
  assert!(
    base
      .get(&tail_key, None, None)
      .await
      .expect("probe tail")
      .is_some(),
    "tail upload remains pending after budget exhaustion"
  );
  assert!(
    base
      .get(&mp_part_key(bucket_id, 3969, 1), None, None)
      .await
      .expect("probe part")
      .is_some(),
    "tail upload part remains pending after round one"
  );

  // Rebuild the store to simulate a gateway restart reading the persisted cursor.
  let resumed_store = S3Store::new(kv.clone(), obj.clone()).expect("resumed store");
  kv.reset_scans();
  let actions = resumed_store
    .sweep_lifecycle_at(eval_now_ms)
    .await
    .expect("round two sweep");
  assert_eq!(
    actions, 1,
    "resumed upload stage must abort the tail upload"
  );
  assert!(
    kv.scan_count() <= 32,
    "round two must stay within 32 pages, used {}",
    kv.scan_count()
  );
  assert!(
    base
      .get(&tail_key, None, None)
      .await
      .expect("probe tail")
      .is_none(),
    "tail upload row must be deleted in round two"
  );
  assert!(
    base
      .get(&mp_part_key(bucket_id, 3969, 1), None, None)
      .await
      .expect("probe part")
      .is_none(),
    "tail upload part row must be deleted in round two"
  );
  assert!(
    base
      .get(
        &mp_upload_index_key(bucket_id, "tmp/tail.bin", 3969),
        None,
        None
      )
      .await
      .expect("probe index")
      .is_none(),
    "tail upload index row must be deleted in round two"
  );
  assert!(
    base
      .get(&cleanup_upload_key(bucket_id, 3969), None, None)
      .await
      .expect("probe cleanup marker")
      .is_some(),
    "aborted upload cleanup marker must be written"
  );
  let remaining = upload_rows(&base, bucket_id).await;
  assert_eq!(
    remaining.len(),
    3968,
    "the first 3968 non-matching uploads must remain untouched"
  );
  assert!(
    base
      .get(&mp_upload_key(bucket_id, 1), None, None)
      .await
      .expect("probe first")
      .is_some(),
    "first upload must remain"
  );
  assert!(
    base
      .get(&mp_upload_key(bucket_id, 3968), None, None)
      .await
      .expect("probe keep tail")
      .is_some(),
    "3968th upload must remain"
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}

#[hio::test]
async fn la5_33_mixed_rules_transition_to_version_stage_and_reach_later_buckets() {
  let kv = ScanCountKv::new();
  let base = kv.base();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(base.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "la533m", "la533m", b"secret-la533-mixed").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed((addr, &host), "PUT", "/la533-0", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed((addr, &host), "PUT", "/la533-1", creds, &[], b"")
      .await
      .status,
    200
  );

  let r0 = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "la533-0")
    .await
    .expect("lookup bucket 0")
    .expect("bucket 0");
  let r1 = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "la533-1")
    .await
    .expect("lookup bucket 1")
    .expect("bucket 1");
  assert_ne!(
    r0.resource_id, r1.resource_id,
    "test buckets must have distinct resource ids"
  );
  let (first_name, first_bucket, later_name, later_bucket) = if r0.resource_id < r1.resource_id {
    ("la533-0", r0, "la533-1", r1)
  } else {
    ("la533-1", r1, "la533-0", r0)
  };
  assert!(
    first_bucket.resource_id < later_bucket.resource_id,
    "first bucket must sort before later bucket"
  );

  let mixed_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>abort-tmp</ID>
      <Filter><Prefix>tmp/</Prefix></Filter>
      <Status>Enabled</Status>
      <AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>
    </Rule>
    <Rule>
      <ID>expire-obj</ID>
      <Filter><Prefix>obj/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
      <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/{first_name}?versioning"),
      creds,
      &[],
      br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#,
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/{first_name}?lifecycle"),
      creds,
      &[],
      mixed_xml
    )
    .await
    .status,
    200
  );
  let later_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>expire-exp</ID>
      <Filter><Prefix>exp/</Prefix></Filter>
      <Status>Enabled</Status>
      <Expiration><Days>1</Days></Expiration>
    </Rule>
  </LifecycleConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/{later_name}?lifecycle"),
      creds,
      &[],
      later_xml
    )
    .await
    .status,
    200
  );

  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/{first_name}/obj/old.txt"),
      creds,
      &[],
      b"old"
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      &format!("/{later_name}/exp/old.txt"),
      creds,
      &[],
      b"old"
    )
    .await
    .status,
    200
  );

  let mut uploads = Vec::with_capacity(3969);
  for idx in 0..3968_u64 {
    uploads.push((idx + 1, format!("other/{idx:05}.dat")));
  }
  uploads.push((3969, String::from("tmp/tail.bin")));
  seed_uploads(&base, first_bucket.resource_id, &uploads).await;

  let eval_now_ms = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_millis() as u64)
    .saturating_add(2 * MS_PER_DAY);
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  kv.reset_scans();
  let actions = store
    .sweep_lifecycle_at(eval_now_ms)
    .await
    .expect("round one sweep");
  assert_eq!(
    actions, 0,
    "round one stalls inside first bucket upload scan"
  );
  assert!(
    kv.scan_count() <= 32,
    "round one must stay within 32 pages, used {}",
    kv.scan_count()
  );
  assert!(
    base
      .get(
        &object_current_key(first_bucket.resource_id, "obj/old.txt"),
        None,
        None,
      )
      .await
      .expect("probe first object")
      .is_some(),
    "version stage must not run before upload scan completes"
  );
  assert!(
    base
      .get(
        &object_current_key(later_bucket.resource_id, "exp/old.txt"),
        None,
        None,
      )
      .await
      .expect("probe later object")
      .is_some(),
    "later bucket must not be reached in round one"
  );

  let resumed_store = S3Store::new(kv.clone(), obj.clone()).expect("resumed store");
  kv.reset_scans();
  let actions = resumed_store
    .sweep_lifecycle_at(eval_now_ms)
    .await
    .expect("round two sweep");
  assert!(
    actions >= 2,
    "resumed round must abort the upload and expire the versioned object, got {actions}"
  );
  assert!(
    kv.scan_count() <= 32,
    "round two must stay within 32 pages, used {}",
    kv.scan_count()
  );
  assert!(
    base
      .get(&mp_upload_key(first_bucket.resource_id, 3969), None, None)
      .await
      .expect("probe first tail")
      .is_none(),
    "first bucket tail upload must be aborted in round two"
  );
  let get_first = send_signed(
    (addr, &host),
    "GET",
    &format!("/{first_name}/obj/old.txt"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    get_first.status, 404,
    "version stage must run after resumed upload scan completes"
  );
  let get_later = send_signed(
    (addr, &host),
    "GET",
    &format!("/{later_name}/exp/old.txt"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    get_later.status, 404,
    "later bucket must be reachable in round two"
  );

  // The retired-marker lookup key is part of the bucket config protocol; ensure
  // the bucket is not parked as retired and later bucket scans stay possible.
  assert!(
    base
      .get(&cleanup_bucket_key(later_bucket.resource_id), None, None)
      .await
      .expect("probe retired")
      .is_none()
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}

#[hio::test]
async fn la5_33_stop_mid_upload_resumes_after_last_completed_upload() {
  let kv = ScanCountKv::new();
  let base = kv.base();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(base.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "la533s", "la533s", b"secret-la533-stop").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  let abort_xml = br#"<LifecycleConfiguration>
    <Rule>
      <ID>abort-tmp</ID>
      <Filter><Prefix>tmp/</Prefix></Filter>
      <Status>Enabled</Status>
      <AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>
    </Rule>
  </LifecycleConfiguration>"#;
  create_bucket(addr, &host, creds, "la533-stop", abort_xml, false).await;
  let bucket = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), "la533-stop")
    .await
    .expect("lookup bucket")
    .expect("bucket");
  let bucket_id = bucket.resource_id;

  let mut uploads = Vec::with_capacity(300);
  for idx in 1..=299_u64 {
    uploads.push((idx, format!("other/{idx:05}.dat")));
  }
  uploads.push((300, String::from("tmp/tail.bin")));
  seed_uploads(&base, bucket_id, &uploads).await;
  seed_upload_part(&base, bucket_id, 300, "tmp/tail.bin").await;

  let eval_now_ms = 2 * MS_PER_DAY;
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let stop_calls = Cell::new(0_usize);
  let should_stop = || {
    let next = stop_calls.get() + 1;
    stop_calls.set(next);
    next >= 200
  };
  let actions = store
    .sweep_lifecycle_with_stop_at(eval_now_ms, &should_stop)
    .await
    .expect("stopped sweep");
  assert_eq!(actions, 0, "mid-upload stop must not reach the tail upload");
  assert!(
    base
      .get(&mp_upload_key(bucket_id, 300), None, None)
      .await
      .expect("probe tail")
      .is_some(),
    "tail upload remains after mid-upload stop"
  );

  let resumed_store = S3Store::new(kv.clone(), obj.clone()).expect("resumed store");
  let actions = resumed_store
    .sweep_lifecycle_with_stop_at(eval_now_ms, &|| false)
    .await
    .expect("resumed sweep");
  assert_eq!(actions, 1, "resumed upload scan must abort the tail upload");
  assert!(
    base
      .get(&mp_upload_key(bucket_id, 300), None, None)
      .await
      .expect("probe tail")
      .is_none(),
    "tail upload must be deleted after resuming from the persisted upload key"
  );
  assert!(
    base
      .get(&mp_part_key(bucket_id, 300, 1), None, None)
      .await
      .expect("probe part")
      .is_none(),
    "tail upload part must be drained after resuming"
  );
  let remaining = upload_rows(&base, bucket_id).await;
  assert_eq!(
    remaining.len(),
    299,
    "earlier uploads must remain untouched"
  );

  stop.trigger();
  timeout(Duration::from_secs(2), srv)
    .await
    .expect("srv exit")
    .expect("join")
    .expect("ok");
}
