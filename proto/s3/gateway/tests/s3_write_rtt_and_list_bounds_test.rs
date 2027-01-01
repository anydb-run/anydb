//! Regression tests for quota-unconfigured duplicate RTT removal, unversioned VersionList
//! scan skip (preserving `Enabled -> Suspended`), and `CommonPrefix` listing bounds.

mod common;
#[path = "common/gw.rs"]
mod gw;

use core::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  str::from_utf8,
};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_obj_s3::{INLINE_MAX_BYTE, PACK_MAX_BYTE, key::OBJ_PREFIX};
use anydb_s3_gateway::{
  SigV4SignReq,
  meta::{OBJ_VERSION_LIST, bucket_cfg_key},
  sign_sigv4_headers,
  sigv4::sha256_hex,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use common::{HttpResp, read_http_resp, send_signed, setup_tenant_owner, write_all, xml_tag};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};
use hio::{current_net_core, tcp::TcpStream, time::set_wall_clock_us};
use hio_trait::AsyncReadRent;

const CFG_QUOTA_KIND: u8 = 9;

#[derive(Default)]
struct RttCounters {
  quota_cfg_key: RefCell<Option<Vec<u8>>>,
  quota_cfg_reads: Cell<usize>,
  version_list_scans: Cell<usize>,
}

impl RttCounters {
  fn reset(&self) {
    self.quota_cfg_reads.set(0);
    self.version_list_scans.set(0);
  }

  fn set_quota_key(&self, key: Vec<u8>) {
    *self.quota_cfg_key.borrow_mut() = Some(key);
  }

  fn note_read(&self, key: &[u8]) {
    if self
      .quota_cfg_key
      .borrow()
      .as_deref()
      .is_some_and(|target| target == key)
    {
      self.quota_cfg_reads.set(self.quota_cfg_reads.get() + 1);
    }
  }

  fn note_scan(&self, start: &[u8]) {
    if start.len() >= 2 && start[0] == OBJ_PREFIX && start[1] == OBJ_VERSION_LIST {
      self
        .version_list_scans
        .set(self.version_list_scans.get() + 1);
    }
  }
}

#[derive(Clone)]
struct RttMeteredKvStore {
  inner: MemKvStore,
  cnt: Rc<RttCounters>,
}

impl RttMeteredKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      cnt: Rc::new(RttCounters::default()),
    }
  }
}

struct RttMeteredTxn {
  inner: MemKvTxn,
  cnt: Rc<RttCounters>,
}

impl KvTxn for RttMeteredTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.cnt.note_read(key);
    self.inner.get(key, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for key in keys {
      self.cnt.note_read(key);
    }
    self.inner.batch_get(keys, dl).await
  }

  async fn scan(&self, r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.cnt.note_scan(&r.start);
    self.inner.scan(r, dl).await
  }

  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.cnt.note_scan(&r.start);
    self.inner.scan_into(r, out, dl).await
  }

  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.inner.put(k, v)
  }

  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.put_cond(k, v, c)
  }

  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.inner.delete(k)
  }

  fn delete_cond(&mut self, k: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(k, c)
  }

  fn set_txn_source(&mut self, src: u64) {
    self.inner.set_txn_source(src);
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(keys, m, w, dl).await
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(fences, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for RttMeteredKvStore {
  type Txn = RttMeteredTxn;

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
    self.cnt.note_read(key);
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.cnt.note_read(key);
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for key in keys {
      self.cnt.note_read(key);
    }
    self.inner.batch_get(keys, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.cnt.note_scan(&range.start);
    self.inner.scan(range, ts, dl).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.cnt.note_scan(&range.start);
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
    Ok(RttMeteredTxn {
      inner: self.inner.begin(dl).await?,
      cnt: Rc::clone(&self.cnt),
    })
  }
}

impl CdcSource for RttMeteredKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, dl).await
  }
}

async fn read_100_continue(stream: &mut TcpStream) {
  let mut raw = Vec::new();
  loop {
    if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
      let head = ok_or_fail(from_utf8(&raw[..end]), "utf8 100");
      assert!(
        head.starts_with("HTTP/1.1 100"),
        "expected 100 Continue, got: {head}"
      );
      return;
    }
    let (res, buf) = stream.read(vec![0u8; 512]).await;
    let n = ok_or_fail(res, "read 100 continue");
    assert!(n > 0, "unexpected EOF waiting for 100 Continue");
    raw.extend_from_slice(&buf[..n]);
  }
}

async fn start_expect_put(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  target: &str,
  body: &[u8],
) -> TcpStream {
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let payload_hash = sha256_hex(body);
  let (auth, amz_date, _) = ok_or_fail(
    sign_sigv4_headers(&SigV4SignReq {
      method: "PUT",
      host,
      path,
      raw_query,
      access_key: creds.0,
      secret: creds.1,
      region: "us-east-1",
      body,
    }),
    "sign expect put",
  );
  let head = format!(
    "PUT {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
    body.len()
  );
  let mut stream = ok_or_fail(
    TcpStream::connect(current_net_core(), addr).await,
    "tcp connect",
  );
  write_all(&mut stream, head.as_bytes()).await;
  read_100_continue(&mut stream).await;
  stream
}

async fn finish_expect_put(mut stream: TcpStream, body: &[u8]) -> HttpResp {
  write_all(&mut stream, body).await;
  let resp = read_http_resp(&mut stream, false).await;
  let _ = stream.close().await;
  resp
}

fn tag_blocks<'a>(xml: &'a str, open: &str, close: &str) -> Vec<&'a str> {
  let mut out = Vec::new();
  let mut pos = 0usize;
  while let Some(rel) = xml[pos..].find(open) {
    let start = pos + rel + open.len();
    let Some(end_rel) = xml[start..].find(close) else {
      break;
    };
    out.push(&xml[start..start + end_rel]);
    pos = start + end_rel + close.len();
  }
  out
}

fn common_prefixes(xml: &str) -> Vec<String> {
  tag_blocks(xml, "<CommonPrefixes>", "</CommonPrefixes>")
    .into_iter()
    .filter_map(|block| xml_tag(block, "Prefix"))
    .collect()
}

fn listed_keys(xml: &str, open: &str, close: &str) -> Vec<String> {
  tag_blocks(xml, open, close)
    .into_iter()
    .filter_map(|block| xml_tag(block, "Key"))
    .collect()
}

#[hio::test]
async fn unconfigured_quota_put_avoids_duplicate_kv_read_across_tiers() {
  let raw_kv = MemKvStore::new();
  let metered = RttMeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "rttquota-t", "rttquota", b"sec-rtt-quota").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(metered.clone(), None).await;
  let ep = (addr, host.as_str());

  assert_eq!(
    send_signed(ep, "PUT", "/rtt-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bucket_id = ok_or_fail(
    ok_or_fail(
      plane
        .resource_by_name(tid, "default", EngineId::S3.get(), "rtt-bkt")
        .await,
      "lookup bucket",
    )
    .ok_or("missing bucket"),
    "bucket exists",
  )
  .resource_id;
  metered
    .cnt
    .set_quota_key(bucket_cfg_key(bucket_id, CFG_QUOTA_KIND));

  let inline_body = vec![b'i'; 512];
  let pack_body = vec![b'p'; (INLINE_MAX_BYTE as usize) + 1_024];
  let strip_body = vec![b's'; (PACK_MAX_BYTE as usize) + 1_024];

  // Preflight `reserve_object_write_quota` + publication `check_publication` = 2 reads total
  // (no duplicate payload-finish `reserve_object_write_quota` read).
  for (key, body) in [
    ("inline.bin", inline_body.as_slice()),
    ("pack.bin", pack_body.as_slice()),
    ("strip.bin", strip_body.as_slice()),
  ] {
    metered.cnt.reset();
    let resp = send_signed(ep, "PUT", &format!("/rtt-bkt/{key}"), creds, &[], body).await;
    assert_eq!(resp.status, 200, "put {key} failed: {}", resp.body_str());
    assert_eq!(
      metered.cnt.quota_cfg_reads.get(),
      2,
      "expected 2 CFG_QUOTA reads (preflight + check_publication) for {key}, got {}",
      metered.cnt.quota_cfg_reads.get()
    );
  }

  // Concurrent `PUT ?quota` during paused Expect upload still fails closed with 503.
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>10485760</MaxLogicalBytes><MaxObjectCount>100</MaxObjectCount></QuotaConfiguration>";
  for (key, body) in [
    ("race-pack.bin", pack_body.as_slice()),
    ("race-strip.bin", strip_body.as_slice()),
  ] {
    assert_eq!(
      send_signed(ep, "DELETE", "/rtt-bkt?quota", creds, &[], b"")
        .await
        .status,
      204
    );
    let paused = start_expect_put(addr, &host, creds, &format!("/rtt-bkt/{key}"), body).await;
    assert_eq!(
      send_signed(ep, "PUT", "/rtt-bkt?quota", creds, &[], quota_xml)
        .await
        .status,
      200
    );
    let raced = finish_expect_put(paused, body).await;
    assert_s3_err(
      &raced,
      503,
      "ServiceUnavailable",
      &format!("concurrent quota enable must reject in-flight {key}"),
    );
  }

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn unversioned_put_skips_version_list_scan_and_suspended_keeps_it() {
  const MS: u64 = 1_700_000_000_000;
  set_wall_clock_us(MS * 1_000);

  let raw_kv = MemKvStore::new();
  let metered = RttMeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "verrtt-t", "verrtt", b"sec-ver-rtt").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(metered.clone(), None).await;
  let ep = (addr, host.as_str());

  assert_eq!(
    send_signed(ep, "PUT", "/ver-rtt-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  let pack_v1 = vec![b'A'; (INLINE_MAX_BYTE as usize) + 512];
  let pack_v2 = vec![b'B'; (INLINE_MAX_BYTE as usize) + 768];

  metered.cnt.reset();
  for (key, body) in [
    ("k.txt", b"v1".as_slice()),
    ("k.txt", b"v2".as_slice()),
    ("p.bin", pack_v1.as_slice()),
    ("p.bin", pack_v2.as_slice()),
  ] {
    let put = send_signed(ep, "PUT", &format!("/ver-rtt-bkt/{key}"), creds, &[], body).await;
    assert_eq!(put.status, 200, "put {key}: {}", put.body_str());
  }
  assert_eq!(
    metered.cnt.version_list_scans.get(),
    0,
    "unversioned puts/overwrites must not scan VersionList"
  );
  assert_eq!(
    send_signed(ep, "GET", "/ver-rtt-bkt/k.txt", creds, &[], b"")
      .await
      .body,
    b"v2"
  );
  assert_eq!(
    send_signed(ep, "GET", "/ver-rtt-bkt/p.bin", creds, &[], b"")
      .await
      .body,
    pack_v2
  );

  // Transition Enabled -> Suspended with a same-ms delete marker in VersionList (`prev_cur = None`).
  let enable_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(ep, "PUT", "/ver-rtt-bkt?versioning", creds, &[], enable_xml)
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(ep, "PUT", "/ver-rtt-bkt/edge", creds, &[], b"enabled-v1")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(ep, "DELETE", "/ver-rtt-bkt/edge", creds, &[], b"")
      .await
      .status,
    204
  );
  let suspend_xml =
    b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(
      ep,
      "PUT",
      "/ver-rtt-bkt?versioning",
      creds,
      &[],
      suspend_xml
    )
    .await
    .status,
    200
  );

  metered.cnt.reset();
  let put_susp = send_signed(ep, "PUT", "/ver-rtt-bkt/edge", creds, &[], b"null-v2").await;
  assert_eq!(put_susp.status, 200);
  assert!(
    metered.cnt.version_list_scans.get() >= 1,
    "Suspended write must still scan VersionList for historical markers"
  );
  let cur = send_signed(ep, "GET", "/ver-rtt-bkt/edge", creds, &[], b"").await;
  assert_eq!(
    cur.status,
    200,
    "null version after Enabled->Suspended delete marker must be current, got {}",
    cur.body_str()
  );
  assert_eq!(cur.body, b"null-v2");
  assert_eq!(cur.header("x-amz-version-id"), Some("null"));

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn list_objects_and_versions_delimiter_common_prefix_and_delete_markers() {
  let raw_kv = MemKvStore::new();
  let plane = init_plane(raw_kv.clone()).await;
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "listbounds-t", "listbounds", b"sec-list-bounds").await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(raw_kv, None).await;
  let ep = (addr, host.as_str());

  assert_eq!(
    send_signed(ep, "PUT", "/lb-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let enable_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  assert_eq!(
    send_signed(ep, "PUT", "/lb-bkt?versioning", creds, &[], enable_xml)
      .await
      .status,
    200
  );

  for key in ["p/a/1", "p/a/2", "p/b/1", "p/c/1", "p/top", "q/1"] {
    assert_eq!(
      send_signed(ep, "PUT", &format!("/lb-bkt/{key}"), creds, &[], b"data")
        .await
        .status,
      200
    );
  }
  assert_eq!(
    send_signed(ep, "DELETE", "/lb-bkt/p/c/1", creds, &[], b"")
      .await
      .status,
    204
  );

  // ListObjectsV2 paginated by max-keys=1 with prefix + delimiter skips delete marker `p/c/1`.
  let mut v2_commons = Vec::new();
  let mut v2_keys = Vec::new();
  let mut tok: Option<String> = None;
  loop {
    let q = match &tok {
      Some(t) => {
        format!("/lb-bkt?list-type=2&prefix=p%2F&delimiter=%2F&max-keys=1&continuation-token={t}")
      }
      None => String::from("/lb-bkt?list-type=2&prefix=p%2F&delimiter=%2F&max-keys=1"),
    };
    let resp = send_signed(ep, "GET", &q, creds, &[], b"").await;
    assert_eq!(resp.status, 200);
    let body = resp.body_str();
    v2_commons.extend(common_prefixes(body));
    v2_keys.extend(listed_keys(body, "<Contents>", "</Contents>"));
    if xml_tag(body, "IsTruncated").as_deref() == Some("true") {
      tok = Some(ok_or_fail(
        xml_tag(body, "NextContinuationToken").ok_or("NextContinuationToken"),
        "next token",
      ));
    } else {
      assert!(xml_tag(body, "NextContinuationToken").is_none());
      break;
    }
  }
  assert_eq!(v2_commons, vec!["p/a/", "p/b/"]);
  assert_eq!(v2_keys, vec!["p/top"]);

  // ListObjectVersions paginated by max-keys=1 folds `p/c/` too (delete marker visible in versions).
  let mut ver_commons = Vec::new();
  let mut ver_keys = Vec::new();
  let mut km: Option<String> = None;
  loop {
    let q = match &km {
      Some(m) => format!(
        "/lb-bkt?versions&prefix=p%2F&delimiter=%2F&max-keys=1&key-marker={}",
        anydb_s3_gateway::uri_encode(m, true)
      ),
      None => String::from("/lb-bkt?versions&prefix=p%2F&delimiter=%2F&max-keys=1"),
    };
    let resp = send_signed(ep, "GET", &q, creds, &[], b"").await;
    assert_eq!(resp.status, 200);
    let body = resp.body_str();
    ver_commons.extend(common_prefixes(body));
    ver_keys.extend(listed_keys(body, "<Version>", "</Version>"));
    if xml_tag(body, "IsTruncated").as_deref() == Some("true") {
      km = Some(ok_or_fail(
        xml_tag(body, "NextKeyMarker").ok_or("NextKeyMarker"),
        "next key marker",
      ));
    } else {
      assert!(xml_tag(body, "NextKeyMarker").is_none());
      break;
    }
  }
  assert_eq!(ver_commons, vec!["p/a/", "p/b/", "p/c/"]);
  assert_eq!(ver_keys, vec!["p/top"]);

  stop.trigger();
  let _ = srv.await;
}
