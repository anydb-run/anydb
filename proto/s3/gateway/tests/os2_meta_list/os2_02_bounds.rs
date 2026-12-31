//! Regression tests for OS2_02 exact small/medium/large placement thresholds:
//! - Plain PUT at `16384` vs `16385` B (`Inline` vs `OutOfLine` with honest `packed == false`)
//! - Plain PUT at `1048576` vs `1048577` B (`Placement::Pack` vs `Placement::Strip`, `packed == false`)
//! - `SSE-S3` (`AES256`) and `SSE-KMS` (`aws:kms`) crossing the `16 KiB` inline ceiling
//! - `CompleteMultipartUpload` at `16384` vs `16385` B (`Placement::Inline` vs `Placement::Strip`)

use core::{cell::Cell, future::Future, net::SocketAddr};
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  INLINE_MAX_BYTE, ObjectCurrentRecord, PACK_MAX_BYTE, Placement, key::object_current_key,
};
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, checksum::SseKeyProvider};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineId, EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use hio::spawn_local;

use crate::common::{send_signed, setup_tenant_owner, xml_tag};

const SSE_CHUNK_OVERHEAD: usize = 52;

#[derive(Clone)]
struct CountObjStore {
  inner: MemObjStore,
  write_calls: Rc<Cell<u64>>,
}

impl CountObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      write_calls: Rc::new(Cell::new(0)),
    }
  }

  fn writes(&self) -> u64 {
    self.write_calls.get()
  }

  fn reset_writes(&self) {
    self.write_calls.set(0);
  }
}

impl ObjStore for CountObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.write_calls.set(self.write_calls.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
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

impl ObjStreamStore for CountObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.write_calls.set(self.write_calls.get() + 1);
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

async fn load_cur(kv: &MemKvStore, bucket_id: u64, key: &str) -> ObjectCurrentRecord {
  let raw = kv
    .get(&object_current_key(bucket_id, key), None, None)
    .await
    .expect("kv get")
    .expect("current row");
  icode::decode(&raw).expect("decode ObjectCurrentRecord")
}

async fn put_and_verify_get(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) {
  let path = format!("/{bucket}/{key}");
  let put = send_signed(addr, host, "PUT", &path, creds, hdrs, body).await;
  assert_eq!(put.status, 200, "PUT {path} failed: {}", put.body_str());
  let got = send_signed(addr, host, "GET", &path, creds, &[], b"").await;
  assert_eq!(got.status, 200, "GET {path} failed: {}", got.body_str());
  assert_eq!(got.body, body, "round-trip payload mismatch for {path}");
}

struct BktConn<'a> {
  addr: SocketAddr,
  host: &'a str,
  bucket: &'a str,
  creds: (&'a str, &'a [u8]),
}

async fn complete_two_part_upload(
  conn: &BktConn<'_>,
  key: &str,
  part1: &[u8],
  part2: &[u8],
  obj: &CountObjStore,
) {
  let path = format!("/{}/{key}", conn.bucket);
  let init = send_signed(
    conn.addr,
    conn.host,
    "POST",
    &format!("{path}?uploads"),
    conn.creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("UploadId");

  obj.reset_writes();
  let r1 = send_signed(
    conn.addr,
    conn.host,
    "PUT",
    &format!("{path}?partNumber=1&uploadId={uid}"),
    conn.creds,
    &[],
    part1,
  )
  .await;
  assert_eq!(r1.status, 200);
  let r2 = send_signed(
    conn.addr,
    conn.host,
    "PUT",
    &format!("{path}?partNumber=2&uploadId={uid}"),
    conn.creds,
    &[],
    part2,
  )
  .await;
  assert_eq!(r2.status, 200);
  assert_eq!(
    obj.writes(),
    0,
    "inline-sized multipart parts must not touch ObjStore"
  );

  let e1 = r1.header("etag").expect("etag1").trim_matches('"');
  let e2 = r2.header("etag").expect("etag2").trim_matches('"');
  let xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part></CompleteMultipartUpload>"
  );
  let comp = send_signed(
    conn.addr,
    conn.host,
    "POST",
    &format!("{path}?uploadId={uid}"),
    conn.creds,
    &[],
    xml.as_bytes(),
  )
  .await;
  assert_eq!(comp.status, 200, "complete failed: {}", comp.body_str());

  let got = send_signed(conn.addr, conn.host, "GET", &path, conn.creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body.len(), part1.len() + part2.len());
  assert_eq!(&got.body[..part1.len()], part1);
  assert_eq!(&got.body[part1.len()..], part2);
}

#[hio::test]
async fn os2_02_exact_placement_boundaries_sse_and_multipart_inline() {
  let kv = MemKvStore::new();
  let obj = CountObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "os2-02b", "os202b", b"secret-os2-02b").await;

  let kms_key = "arn:aws:kms:us-east-1:123456789012:key/os2-02-bounds";
  let mut sse_provider =
    SseKeyProvider::with_local_master_key(1, [0x41_u8; 32]).expect("sse-s3 provider");
  sse_provider
    .register_kms_key(kms_key, 1, [0x52_u8; 32], true)
    .expect("kms provider");

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    sse_key_provider: Some(sse_provider),
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    cfg,
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed(addr, &host, "PUT", "/b-tier", creds, &[], b"")
      .await
      .status,
    200
  );
  let bid = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "b-tier")
    .await
    .expect("res")
    .expect("bkt")
    .resource_id;

  let inline_max = INLINE_MAX_BYTE as usize;
  let pack_max = PACK_MAX_BYTE as usize;

  // 1. Exact 16384 B (Inline, 0 ObjStore writes) vs 16385 B (Pack tier label, 1 ObjStore write, packed=false).
  obj.reset_writes();
  let p_16k = vec![0x1au8; inline_max];
  put_and_verify_get(addr, &host, "b-tier", "exact-16k.bin", creds, &[], &p_16k).await;
  assert_eq!(obj.writes(), 0);
  let c_16k = load_cur(&kv, bid, "exact-16k.bin").await;
  assert_eq!(c_16k.placement, Placement::Inline);
  assert!(c_16k.blob_ref.is_none());
  assert_eq!(c_16k.inline_data.len(), inline_max);

  obj.reset_writes();
  let p_16k_plus1 = vec![0x1bu8; inline_max + 1];
  put_and_verify_get(
    addr,
    &host,
    "b-tier",
    "over-16k.bin",
    creds,
    &[],
    &p_16k_plus1,
  )
  .await;
  assert_eq!(obj.writes(), 1);
  let c_16k_plus1 = load_cur(&kv, bid, "over-16k.bin").await;
  assert_eq!(c_16k_plus1.placement, Placement::Pack);
  assert!(c_16k_plus1.inline_data.is_empty());
  let br_16k_plus1 = c_16k_plus1.blob_ref.expect("blob_ref");
  assert!(!br_16k_plus1.packed);
  assert_eq!(br_16k_plus1.pack_id, 0);
  assert_eq!(br_16k_plus1.len, (inline_max + 1) as u64);

  // 2. Exact 1048576 B (Pack) vs 1048577 B (Strip), both keeping packed == false.
  obj.reset_writes();
  let p_1m = vec![0x2au8; pack_max];
  put_and_verify_get(addr, &host, "b-tier", "exact-1m.bin", creds, &[], &p_1m).await;
  assert_eq!(obj.writes(), 1);
  let c_1m = load_cur(&kv, bid, "exact-1m.bin").await;
  assert_eq!(c_1m.placement, Placement::Pack);
  let br_1m = c_1m.blob_ref.expect("blob_ref 1m");
  assert!(!br_1m.packed);
  assert_eq!(br_1m.len, pack_max as u64);

  obj.reset_writes();
  let p_1m_plus1 = vec![0x2bu8; pack_max + 1];
  put_and_verify_get(
    addr,
    &host,
    "b-tier",
    "over-1m.bin",
    creds,
    &[],
    &p_1m_plus1,
  )
  .await;
  assert_eq!(obj.writes(), 1);
  let c_1m_plus1 = load_cur(&kv, bid, "over-1m.bin").await;
  assert_eq!(c_1m_plus1.placement, Placement::Strip);
  let br_1m_plus1 = c_1m_plus1.blob_ref.expect("blob_ref >1m");
  assert!(!br_1m_plus1.packed);
  assert_eq!(br_1m_plus1.len, (pack_max + 1) as u64);

  // 3. SSE-S3/SSE-KMS container sealing (+52 B) crossing the 16 KiB inline ceiling.
  let sse_fit_len = inline_max - SSE_CHUNK_OVERHEAD;
  let sse_s3_hdrs = [("x-amz-server-side-encryption", "AES256")];
  obj.reset_writes();
  let p_sse_fit = vec![0x3au8; sse_fit_len];
  put_and_verify_get(
    addr,
    &host,
    "b-tier",
    "sse-inline.bin",
    creds,
    &sse_s3_hdrs,
    &p_sse_fit,
  )
  .await;
  assert_eq!(obj.writes(), 0);
  let c_sse_fit = load_cur(&kv, bid, "sse-inline.bin").await;
  assert_eq!(c_sse_fit.placement, Placement::Inline);
  assert!(c_sse_fit.blob_ref.is_none());
  assert_eq!(c_sse_fit.inline_data.len(), inline_max);

  obj.reset_writes();
  let p_sse_spill = vec![0x3bu8; sse_fit_len + 1];
  put_and_verify_get(
    addr,
    &host,
    "b-tier",
    "sse-s3-spill.bin",
    creds,
    &sse_s3_hdrs,
    &p_sse_spill,
  )
  .await;
  assert_eq!(obj.writes(), 1);
  let c_sse_spill = load_cur(&kv, bid, "sse-s3-spill.bin").await;
  assert_eq!(c_sse_spill.placement, Placement::Pack);
  let br_sse_spill = c_sse_spill.blob_ref.expect("sse-s3 spill blob_ref");
  assert!(!br_sse_spill.packed);
  assert_eq!(br_sse_spill.len, (inline_max + 1) as u64);

  let sse_kms_hdrs = [
    ("x-amz-server-side-encryption", "aws:kms"),
    ("x-amz-server-side-encryption-aws-kms-key-id", kms_key),
  ];
  obj.reset_writes();
  put_and_verify_get(
    addr,
    &host,
    "b-tier",
    "sse-kms-16k.bin",
    creds,
    &sse_kms_hdrs,
    &p_16k,
  )
  .await;
  assert_eq!(obj.writes(), 1);
  let c_kms_16k = load_cur(&kv, bid, "sse-kms-16k.bin").await;
  assert_eq!(c_kms_16k.placement, Placement::Pack);
  let br_kms = c_kms_16k.blob_ref.expect("kms blob_ref");
  assert!(!br_kms.packed);
  assert_eq!(br_kms.len, (inline_max + SSE_CHUNK_OVERHEAD) as u64);

  // 4. CompleteMultipartUpload: 16384 B stays Inline (0 ObjStore writes) vs 16385 B becomes Strip (packed=false).
  let half = inline_max / 2;
  let mp_p1 = vec![0x4au8; half];
  let mp_p2_fit = vec![0x4bu8; half];
  let conn = BktConn {
    addr,
    host: &host,
    bucket: "b-tier",
    creds,
  };
  complete_two_part_upload(&conn, "mp-inline.bin", &mp_p1, &mp_p2_fit, &obj).await;
  assert_eq!(obj.writes(), 0);
  let c_mp_inline = load_cur(&kv, bid, "mp-inline.bin").await;
  assert_eq!(c_mp_inline.placement, Placement::Inline);
  assert!(c_mp_inline.blob_ref.is_none());
  assert_eq!(c_mp_inline.inline_data.len(), inline_max);
  assert_eq!(c_mp_inline.multipart_parts, 2);

  let mp_p2_spill = vec![0x4cu8; half + 1];
  complete_two_part_upload(&conn, "mp-strip.bin", &mp_p1, &mp_p2_spill, &obj).await;
  assert_eq!(obj.writes(), 1);
  let c_mp_strip = load_cur(&kv, bid, "mp-strip.bin").await;
  assert_eq!(c_mp_strip.placement, Placement::Strip);
  assert!(c_mp_strip.inline_data.is_empty());
  assert_eq!(c_mp_strip.multipart_parts, 2);
  let br_mp_strip = c_mp_strip.blob_ref.expect("mp strip blob_ref");
  assert!(!br_mp_strip.packed);
  assert_eq!(br_mp_strip.len, (inline_max + 1) as u64);

  stop.trigger();
  let _ = srv.await;
}
