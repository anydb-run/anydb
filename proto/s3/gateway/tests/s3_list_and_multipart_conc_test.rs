//! Integration tests for `max-keys=1000` skip-scan object listing and bounded
//! concurrent multipart `head` verification with deterministic ordering and error propagation.

mod common;
#[path = "common/gw.rs"]
mod gw;

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::INLINE_MAX_BYTE;
use anydb_s3_gateway::{
  S3Store,
  meta::{MultipartPartRecord, mp_part_key, parse_upload_id},
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use common::{send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway, start_gateway_with_obj};
use hio::time::sleep;

#[derive(Default)]
struct ScanCounters {
  max_scan_limit: Cell<usize>,
  scan_calls: Cell<usize>,
}

impl ScanCounters {
  fn reset(&self) {
    self.max_scan_limit.set(0);
    self.scan_calls.set(0);
  }
}

#[derive(Clone)]
struct ScanMeteredKvStore {
  inner: MemKvStore,
  cnt: Rc<ScanCounters>,
}

impl ScanMeteredKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      cnt: Rc::new(ScanCounters::default()),
    }
  }
}

struct ScanMeteredTxn(MemKvTxn);

impl KvTxn for ScanMeteredTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }
  async fn get(&self, key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, dl).await
  }
  async fn batch_get(
    &self,
    keys: &[&[u8]],
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(keys, dl).await
  }
  async fn scan(&self, r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(r, dl).await
  }
  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(r, out, dl).await
  }
  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.0.put(k, v)
  }
  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.0.put_cond(k, v, c)
  }
  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.0.delete(k)
  }
  fn delete_cond(&mut self, k: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.0.delete_cond(k, c)
  }
  fn set_txn_source(&mut self, src: u64) {
    self.0.set_txn_source(src);
  }
  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(keys, m, w, dl).await
  }
  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(keys).await
  }
  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.0.commit(fences, dl).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}

impl KvStore for ScanMeteredKvStore {
  type Txn = ScanMeteredTxn;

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

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(keys, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.cnt.scan_calls.set(self.cnt.scan_calls.get() + 1);
    if range.limit > self.cnt.max_scan_limit.get() {
      self.cnt.max_scan_limit.set(range.limit);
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
    self.cnt.scan_calls.set(self.cnt.scan_calls.get() + 1);
    if range.limit > self.cnt.max_scan_limit.get() {
      self.cnt.max_scan_limit.set(range.limit);
    }
    self.inner.scan_into(range, ts, out, dl).await
  }

  async fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fences, items, dl).await
  }

  async fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fences, start, end, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ScanMeteredTxn(self.inner.begin(dl).await?))
  }
}

impl CdcSource for ScanMeteredKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, dl).await
  }
}

#[derive(Clone, Default)]
struct HeadTrackingObjStore {
  inner: MemObjStore,
  active_heads: Rc<Cell<usize>>,
  max_concurrent_heads: Rc<Cell<usize>>,
  total_heads: Rc<Cell<usize>>,
  head_delay_ms: Rc<Cell<u64>>,
  fail_rules: Rc<RefCell<Vec<(String, bool, u64)>>>,
}

struct ActiveHeadGuard(Rc<Cell<usize>>);

impl Drop for ActiveHeadGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

impl HeadTrackingObjStore {
  fn reset_head_stats(&self) {
    self.active_heads.set(0);
    self.max_concurrent_heads.set(0);
    self.total_heads.set(0);
  }
}

impl ObjStore for HeadTrackingObjStore {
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
    let cur = self.active_heads.get() + 1;
    self.active_heads.set(cur);
    if cur > self.max_concurrent_heads.get() {
      self.max_concurrent_heads.set(cur);
    }
    self.total_heads.set(self.total_heads.get() + 1);
    let _guard = ActiveHeadGuard(Rc::clone(&self.active_heads));

    let rule = self
      .fail_rules
      .borrow()
      .iter()
      .find(|(target, ..)| target.as_str() == key.as_str())
      .cloned();
    if let Some((_, not_found, extra_delay_ms)) = rule {
      if extra_delay_ms > 0 {
        sleep(Duration::from_millis(extra_delay_ms)).await;
      }
      return if not_found {
        Err(ObjErr::NotFound)
      } else {
        Err(ObjErr::Backend("injected part head failure".into()))
      };
    }

    let delay = self.head_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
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

impl ObjStreamStore for HeadTrackingObjStore {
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

fn extract_tags(xml: &str, open: &str, close: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut rest = xml;
  while let Some(s) = rest.find(open) {
    let start = s + open.len();
    let Some(end) = rest[start..].find(close) else {
      break;
    };
    out.push(rest[start..start + end].to_owned());
    rest = &rest[start + end + close.len()..];
  }
  out
}

#[hio::test]
async fn list_objects_max_keys_1000_single_batch_and_version_skip_scan() {
  let raw_kv = MemKvStore::new();
  let metered_kv = ScanMeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (_tid, owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "list1000-t", "list1000", b"sec-list1000").await;
  let creds = (ak.as_str(), sk.as_slice());

  let store = ok_or_fail(
    S3Store::new(metered_kv.clone(), MemObjStore::new()),
    "create store",
  );
  ok_or_fail(
    store.create_bucket(&owner_sess, "list-1k", false).await,
    "create bucket",
  );

  // Enable versioning and populate 1,000 live keys (some overwritten/deleted).
  let (addr, host, stop, srv) = start_gateway(metered_kv.clone(), None).await;
  let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/list-1k?versioning",
      creds,
      &[],
      ver_xml
    )
    .await
    .status,
    200
  );

  for idx in 0..1_000usize {
    let key = format!("/list-1k/k-{idx:04}");
    assert_eq!(
      send_signed((addr, &host), "PUT", &key, creds, &[], b"v1")
        .await
        .status,
      200
    );
    if idx < 10 {
      assert_eq!(
        send_signed((addr, &host), "PUT", &key, creds, &[], b"v2")
          .await
          .status,
        200
      );
    }
  }
  for idx in 0..5usize {
    let key = format!("/list-1k/del-{idx:02}");
    assert_eq!(
      send_signed((addr, &host), "PUT", &key, creds, &[], b"tmp")
        .await
        .status,
      200
    );
    assert_eq!(
      send_signed((addr, &host), "DELETE", &key, creds, &[], b"")
        .await
        .status,
      204
    );
  }
  for d in ["dir-a/1", "dir-a/2", "dir-b/1"] {
    let path = format!("/list-1k/{d}");
    assert_eq!(
      send_signed((addr, &host), "PUT", &path, creds, &[], b"dir")
        .await
        .status,
      200
    );
  }

  // Requesting max-keys=1000 on `k-` prefix must use batch limit 1000 (not 128).
  metered_kv.cnt.reset();
  let list_k = send_signed(
    (addr, &host),
    "GET",
    "/list-1k?list-type=2&prefix=k-&max-keys=1000",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_k.status, 200);
  let body = list_k.body_str();
  assert_eq!(body.matches("<Key>").count(), 1_000);
  assert_eq!(xml_tag(body, "IsTruncated").as_deref(), Some("false"));
  assert_eq!(metered_kv.cnt.max_scan_limit.get(), 1_000);
  assert!(
    metered_kv.cnt.scan_calls.get() <= 2,
    "1000 keys with 10 extra versions must finish in <= 2 scan batches, got {}",
    metered_kv.cnt.scan_calls.get()
  );

  // Delimiter listing folds dir-a/ and dir-b/ while skipping delete markers.
  let list_delim = send_signed(
    (addr, &host),
    "GET",
    "/list-1k?list-type=2&delimiter=/&max-keys=1000",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_delim.status, 200);
  let d_body = list_delim.body_str();
  assert_eq!(d_body.matches("<Key>").count(), 998);
  assert_eq!(common_prefix_li(d_body), vec!["dir-a/", "dir-b/"]);
  assert_eq!(xml_tag(d_body, "IsTruncated").as_deref(), Some("true"));
  let d_tok = ok_or_fail(
    xml_tag(d_body, "NextContinuationToken").ok_or("d_tok"),
    "d_tok",
  );
  let d_p2_q = format!("/list-1k?list-type=2&delimiter=/&max-keys=1000&continuation-token={d_tok}");
  let list_delim_p2 = send_signed((addr, &host), "GET", &d_p2_q, creds, &[], b"").await;
  assert_eq!(list_delim_p2.status, 200);
  let d2_body = list_delim_p2.body_str();
  assert_eq!(
    extract_tags(d2_body, "<Key>", "</Key>"),
    vec!["k-0998", "k-0999"]
  );
  assert!(common_prefix_li(d2_body).is_empty());
  assert_eq!(xml_tag(d2_body, "IsTruncated").as_deref(), Some("false"));
  assert!(xml_tag(d2_body, "NextContinuationToken").is_none());

  // ListObjectVersions also aligns scan batch to max-keys=1000 and returns overwritten versions.
  metered_kv.cnt.reset();
  let list_v = send_signed(
    (addr, &host),
    "GET",
    "/list-1k?versions&prefix=k-000&max-keys=1000",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_v.status, 200);
  assert_eq!(list_v.body_str().matches("<Version>").count(), 20);
  assert_eq!(metered_kv.cnt.scan_calls.get(), 1);

  stop.trigger();
  let _ = srv.await;
}

async fn clear_part_stored_byte(
  kv: &MemKvStore,
  bucket_id: u64,
  upload_id: u64,
  part_number: u32,
) -> Option<ObjKey> {
  let pk = mp_part_key(bucket_id, upload_id, part_number);
  let raw = ok_or_fail(
    ok_or_fail(kv.get(&pk, None, None).await, "get part row").ok_or("missing part"),
    "part row exists",
  );
  let mut rec: MultipartPartRecord = ok_or_fail(icode::decode(&raw), "decode part");
  let obj_key = rec
    .blob_coord
    .map(|coord| ok_or_fail(coord.to_obj_key(), "part obj key"));
  rec.stored_byte = 0;
  let fence = ok_or_fail(kv.shard_fence(&pk), "fence");
  ok_or_fail(
    kv.write_batch(
      &[fence],
      &[WriteItem {
        key: pk,
        op: WriteOp::Put(icode::encode(&rec)),
        cond: WriteCond::None,
      }],
      None,
    )
    .await,
    "clear stored_byte",
  );
  obj_key
}

#[hio::test]
async fn multipart_complete_bounded_concurrent_head_verification_order_and_error() {
  let raw_kv = MemKvStore::new();
  let tracked_obj = HeadTrackingObjStore::default();
  let plane = init_plane(raw_kv.clone()).await;
  let (tid, _owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "mphead-t", "mphead", b"sec-mphead").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) =
    start_gateway_with_obj(raw_kv.clone(), tracked_obj.clone(), None).await;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/mp-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  let bucket_id = ok_or_fail(
    ok_or_fail(
      plane
        .resource_by_name(tid, "default", EngineId::S3.get(), "mp-bkt")
        .await,
      "lookup mp-bkt",
    )
    .ok_or("missing mp-bkt"),
    "bucket exists",
  )
  .resource_id;

  // 1. Upload 24 out-of-line parts (> concurrency 16), clear `stored_byte` to exercise `obj.head`.
  let init = send_signed(
    (addr, &host),
    "POST",
    "/mp-bkt/big.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid_hex = ok_or_fail(xml_tag(init.body_str(), "UploadId").ok_or("uid"), "uid");
  let uid_num = ok_or_fail(parse_upload_id(&uid_hex), "parse uid");

  let part_cnt = 24u32;
  let part_len = (INLINE_MAX_BYTE as usize) + 64;
  let mut expected_body = Vec::with_capacity(part_len * part_cnt as usize);
  let mut complete_xml = String::from("<CompleteMultipartUpload>");

  for pnum in 1..=part_cnt {
    let payload = vec![u8::try_from(pnum).unwrap_or(1); part_len];
    expected_body.extend_from_slice(&payload);
    let up = send_signed(
      (addr, &host),
      "PUT",
      &format!("/mp-bkt/big.bin?partNumber={pnum}&uploadId={uid_hex}"),
      creds,
      &[],
      &payload,
    )
    .await;
    assert_eq!(up.status, 200);
    let etag = ok_or_fail(up.header("etag").ok_or("etag"), "part etag");
    complete_xml.push_str(&format!(
      "<Part><PartNumber>{pnum}</PartNumber><ETag>{etag}</ETag></Part>"
    ));
    let _ = clear_part_stored_byte(&raw_kv, bucket_id, uid_num, pnum).await;
  }
  complete_xml.push_str("</CompleteMultipartUpload>");

  tracked_obj.reset_head_stats();
  tracked_obj.head_delay_ms.set(15);
  let comp = send_signed(
    (addr, &host),
    "POST",
    &format!("/mp-bkt/big.bin?uploadId={uid_hex}"),
    creds,
    &[],
    complete_xml.as_bytes(),
  )
  .await;
  tracked_obj.head_delay_ms.set(0);
  assert_eq!(comp.status, 200, "complete failed: {}", comp.body_str());
  assert_eq!(tracked_obj.total_heads.get(), part_cnt as usize);
  assert!(
    tracked_obj.max_concurrent_heads.get() > 1,
    "expected concurrent head calls, got {}",
    tracked_obj.max_concurrent_heads.get()
  );
  assert!(
    tracked_obj.max_concurrent_heads.get() <= 16,
    "head concurrency exceeded bound 16: {}",
    tracked_obj.max_concurrent_heads.get()
  );

  let got = send_signed((addr, &host), "GET", "/mp-bkt/big.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, expected_body);

  // 2. Error propagation must preserve earliest failing part order (part 5 NotFound over faster part 12 Backend).
  let init2 = send_signed(
    (addr, &host),
    "POST",
    "/mp-bkt/err.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init2.status, 200);
  let uid2_hex = ok_or_fail(xml_tag(init2.body_str(), "UploadId").ok_or("uid2"), "uid2");
  let uid2_num = ok_or_fail(parse_upload_id(&uid2_hex), "parse uid2");

  let mut comp2_xml = String::from("<CompleteMultipartUpload>");
  let mut err_keys = Vec::new();
  for pnum in 1..=20u32 {
    let payload = vec![b'E'; part_len];
    let up = send_signed(
      (addr, &host),
      "PUT",
      &format!("/mp-bkt/err.bin?partNumber={pnum}&uploadId={uid2_hex}"),
      creds,
      &[],
      &payload,
    )
    .await;
    assert_eq!(up.status, 200);
    let etag = ok_or_fail(up.header("etag").ok_or("etag2"), "part etag2");
    comp2_xml.push_str(&format!(
      "<Part><PartNumber>{pnum}</PartNumber><ETag>{etag}</ETag></Part>"
    ));
    if let Some(ok) = clear_part_stored_byte(&raw_kv, bucket_id, uid2_num, pnum).await {
      err_keys.push(ok);
    }
  }
  comp2_xml.push_str("</CompleteMultipartUpload>");

  {
    let mut rules = tracked_obj.fail_rules.borrow_mut();
    rules.push((err_keys[4].as_str().to_owned(), true, 20));
    rules.push((err_keys[11].as_str().to_owned(), false, 0));
  }
  let comp2 = send_signed(
    (addr, &host),
    "POST",
    &format!("/mp-bkt/err.bin?uploadId={uid2_hex}"),
    creds,
    &[],
    comp2_xml.as_bytes(),
  )
  .await;
  assert_s3_err(
    &comp2,
    404,
    "NoSuchKey",
    "earliest failing part (part 5 NotFound) must win over faster part 12 error",
  );

  stop.trigger();
  let _ = srv.await;
}

fn common_prefix_li(xml: &str) -> Vec<String> {
  extract_tags(
    xml,
    "<CommonPrefixes><Prefix>",
    "</Prefix></CommonPrefixes>",
  )
}

#[hio::test]
async fn list_objects_trailing_delete_markers_and_collapsed_prefix_truncation() {
  let raw_kv = MemKvStore::new();
  let plane = init_plane(raw_kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "listdm-t", "listdm", b"sec-listdm").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(raw_kv, None).await;
  let ep = (addr, host.as_str());

  assert_eq!(
    send_signed(ep, "PUT", "/dm-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let ver = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(ep, "PUT", "/dm-bkt?versioning", creds, &[], ver)
      .await
      .status,
    200
  );

  for key in ["a/1", "a/2", "b/1", "b/2"] {
    let p = format!("/dm-bkt/{key}");
    assert_eq!(
      send_signed(ep, "PUT", &p, creds, &[], b"live").await.status,
      200
    );
  }
  for (key, vers) in [("c/1", 2usize), ("d", 1usize)] {
    let p = format!("/dm-bkt/{key}");
    for _ in 0..vers {
      assert_eq!(
        send_signed(ep, "PUT", &p, creds, &[], b"old").await.status,
        200
      );
    }
    assert_eq!(
      send_signed(ep, "DELETE", &p, creds, &[], b"").await.status,
      204
    );
  }

  let v2 = "/dm-bkt?list-type=2&delimiter=%2F&max-keys=2";
  let v1 = "/dm-bkt?delimiter=%2F&max-keys=2";
  for (q, next_tag) in [(v2, "NextContinuationToken"), (v1, "NextMarker")] {
    let r = send_signed(ep, "GET", q, creds, &[], b"").await;
    assert_eq!(r.status, 200);
    let body = r.body_str();
    assert_eq!(common_prefix_li(body), vec!["a/", "b/"]);
    assert!(!body.contains("<Key>"), "unexpected contents: {body}");
    assert_eq!(xml_tag(body, "IsTruncated").as_deref(), Some("false"));
    assert!(xml_tag(body, next_tag).is_none());
  }

  for key in ["e/1", "e/2"] {
    let p = format!("/dm-bkt/{key}");
    assert_eq!(
      send_signed(ep, "PUT", &p, creds, &[], b"tail").await.status,
      200
    );
  }

  for (p1_q, next_tag, is_v2) in [
    (v2, "NextContinuationToken", true),
    (v1, "NextMarker", false),
  ] {
    let p1 = send_signed(ep, "GET", p1_q, creds, &[], b"").await;
    assert_eq!(p1.status, 200);
    let b1 = p1.body_str();
    assert_eq!(common_prefix_li(b1), vec!["a/", "b/"]);
    assert_eq!(xml_tag(b1, "IsTruncated").as_deref(), Some("true"));
    let next = ok_or_fail(xml_tag(b1, next_tag).ok_or(next_tag), next_tag);
    let p2_q = if is_v2 {
      format!("{v2}&continuation-token={next}")
    } else {
      assert_eq!(next, "b/");
      format!("{v1}&marker=b%2F")
    };
    let p2 = send_signed(ep, "GET", &p2_q, creds, &[], b"").await;
    assert_eq!(p2.status, 200);
    let b2 = p2.body_str();
    assert_eq!(common_prefix_li(b2), vec!["e/"]);
    assert!(!b2.contains("<Key>"));
    assert_eq!(xml_tag(b2, "IsTruncated").as_deref(), Some("false"));
    assert!(xml_tag(b2, next_tag).is_none());
  }

  stop.trigger();
  let _ = srv.await;
}
