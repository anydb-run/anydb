//! Regression tests for R2L5_01, R2L5_05, and R2L5_06:
//! - Malformed multi-byte UTF-8 x-amz-date, query params, and XML ISO dates return 4xx/5xx without panicking
//! - Future presigned URL rejection, missing x-amz-content-sha256 rejection, and policy NotPrincipal / JSON hardening
//! - Multi-window streaming Range > 4 GiB, streaming SSE-C CopyObject without ObjStore::get, and background cleanup sweep

mod common;

use core::{
  cell::Cell,
  future::{Future, ready},
  str::from_utf8,
  time::Duration,
};
use std::{
  net::SocketAddr,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::crypto::md5;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{ObjectCurrentRecord, key::object_current_key};
use anydb_s3_gateway::{
  BoundS3Server, S3GatewayCfg, SigV4SignReq, bind_s3_gateway,
  checksum::base64_encode,
  meta::{mp_part_range, parse_upload_id},
  sign_sigv4_headers, uri_encode,
  xml::utc_components_from_secs,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{EngineMask, Epoch, TenantId};
use anydb_tenant::TenantPlane;
use common::{
  HttpResp, hex_lower, send_raw_http, send_signed, setup_tenant_owner, write_all, xml_tag,
};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::sleep};
use hio_trait::AsyncReadRent;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

#[derive(Clone)]
struct ProbeObjStore {
  inner: MemObjStore,
  fail_delete: Rc<Cell<bool>>,
  get_calls: Rc<Cell<usize>>,
  get_stream_calls: Rc<Cell<usize>>,
  put_stream_calls: Rc<Cell<usize>>,
  synthetic_len: Rc<Cell<Option<u64>>>,
  range_mode: Rc<Cell<u8>>,
}

impl ProbeObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_delete: Rc::new(Cell::new(false)),
      get_calls: Rc::new(Cell::new(0)),
      get_stream_calls: Rc::new(Cell::new(0)),
      put_stream_calls: Rc::new(Cell::new(0)),
      synthetic_len: Rc::new(Cell::new(None)),
      range_mode: Rc::new(Cell::new(0)),
    }
  }

  fn reset_counters(&self) {
    self.get_calls.set(0);
    self.get_stream_calls.set(0);
    self.put_stream_calls.set(0);
  }
}

impl ObjStore for ProbeObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.set(self.get_calls.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.synthetic_len.get().is_some() {
      let mut out = vec![0u8; range.len as usize];
      for (i, b) in out.iter_mut().enumerate() {
        *b = ((range.off + i as u64) & 0xff) as u8;
      }
      return Ok(out);
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let mut meta = self.inner.head(key).await?;
    if let Some(len) = self.synthetic_len.get() {
      meta.size_byte = len;
    }
    Ok(meta)
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail_delete.get() {
      return Err(ObjErr::InvalidArg("injected delete failure".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ProbeObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.put_stream_calls.set(self.put_stream_calls.get() + 1);
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let call_idx = self.get_stream_calls.get() + 1;
    self.get_stream_calls.set(call_idx);
    let mode = self.range_mode.get();
    if mode == 1 {
      let mut chunks = Vec::new();
      let total = self
        .inner
        .get_stream(req, |c| {
          chunks.push(c);
          ready(Ok(()))
        })
        .await?;
      for c in chunks {
        for piece in c.chunks(1024) {
          on_chunk(piece.to_vec()).await?;
        }
      }
      return Ok(total);
    }
    if call_idx == 2 && matches!(mode, 2 | 3) {
      // Let the HTTP/1.1 connection writer drain Window 1's buffered chunks to TCP
      // before tx.abort() closes the stream on the injected short-read or error.
      sleep(Duration::from_millis(5)).await;
    }
    if call_idx == 2 && mode == 2 {
      let mut popped = false;
      return self
        .inner
        .get_stream(req, |mut c| {
          if !popped {
            popped = true;
            c.pop();
          }
          on_chunk(c)
        })
        .await;
    }
    if call_idx == 2 && mode == 3 {
      let _ = self.inner.get_stream(req, on_chunk).await?;
      return Err(ObjErr::Backend("injected range stream error".into()));
    }
    if let Some(total) = self.synthetic_len.get() {
      let (start, len) = match req.range {
        Some(r) => (r.off, u64::from(r.len)),
        None => (0, total),
      };
      let mut sent = 0u64;
      while sent < len {
        let take = (len - sent).min(DEFAULT_CHUNK_BYTE as u64) as usize;
        let mut chunk = vec![0u8; take];
        for (i, b) in chunk.iter_mut().enumerate() {
          *b = ((start + sent + i as u64) & 0xff) as u8;
        }
        on_chunk(chunk).await?;
        sent += take as u64;
      }
      return Ok(sent);
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

fn now_unix_secs() -> i64 {
  i64::try_from(
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .expect("time")
      .as_secs(),
  )
  .expect("i64 secs")
}

fn presign_at_unix_sec(
  method: &str,
  host: &str,
  path: &str,
  (ak, sk): (&str, &[u8]),
  (unix_sec, expires_sec): (i64, u64),
) -> String {
  let (year, month, day, hour, minute, second, _) = utc_components_from_secs(unix_sec);
  let date = format!("{year:04}{month:02}{day:02}");
  let amz_date = format!("{date}T{hour:02}{minute:02}{second:02}Z");
  let scope = format!("{date}/us-east-1/s3/aws4_request");
  let cred_enc = uri_encode(&format!("{ak}/{scope}"), true);
  let qs = format!(
    "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={cred_enc}&X-Amz-Date={amz_date}&X-Amz-Expires={expires_sec}&X-Amz-SignedHeaders=host"
  );
  let canon_req = format!("{method}\n{path}\n{qs}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD");
  let hmac_bytes = |key: &[u8], msg: &[u8]| -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac");
    mac.update(msg);
    let out = mac.finalize().into_bytes();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
  };
  let req_hash = hex_lower(&Sha256::digest(canon_req.as_bytes()));
  let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
  let mut k_sec = Vec::with_capacity(4 + sk.len());
  k_sec.extend_from_slice(b"AWS4");
  k_sec.extend_from_slice(sk);
  let k_date = hmac_bytes(&k_sec, date.as_bytes());
  let k_reg = hmac_bytes(&k_date, b"us-east-1");
  let k_svc = hmac_bytes(&k_reg, b"s3");
  let k_sig = hmac_bytes(&k_svc, b"aws4_request");
  let sig = hex_lower(&hmac_bytes(&k_sig, sts.as_bytes()));
  format!("{qs}&X-Amz-Signature={sig}")
}

fn ssec_headers<'a>(key: &[u8; 32], copy_src: bool) -> (String, String, &'a str, &'a str) {
  let key_b64 = base64_encode(key);
  let key_md5 = md5(key);
  let md5_b64 = base64_encode(&key_md5);
  if copy_src {
    (
      key_b64,
      md5_b64,
      "x-amz-copy-source-server-side-encryption-customer-algorithm",
      "AES256",
    )
  } else {
    (
      key_b64,
      md5_b64,
      "x-amz-server-side-encryption-customer-algorithm",
      "AES256",
    )
  }
}

async fn setup_gateway(
  stream_range_window_bytes: u64,
  cleanup_sweep_interval: Option<Duration>,
) -> (
  MemKvStore,
  ProbeObjStore,
  TenantPlane<MemKvStore>,
  TenantId,
  SocketAddr,
  String,
  Vec<u8>,
  Shutdown,
  BoundS3Server<MemKvStore, ProbeObjStore>,
) {
  let kv = MemKvStore::new();
  let obj = ProbeObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _owner, ak, sk) =
    setup_tenant_owner(&plane, "r2l5-org", "r2l5", b"r2l5-secret-key").await;
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    stream_range_window_bytes,
    cleanup_sweep_interval,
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
  let addr = bound.local_addr().expect("addr");
  (kv, obj, plane, tid, addr, ak, sk, stop, bound)
}

struct Gw<'a> {
  addr: SocketAddr,
  host: String,
  creds: (&'a str, &'a [u8]),
}

impl<'a> Gw<'a> {
  async fn req(&self, method: &str, path: &str, hdrs: &[(&str, &str)], body: &[u8]) -> HttpResp {
    send_signed(
      (self.addr, &self.host),
      method,
      path,
      self.creds,
      hdrs,
      body,
    )
    .await
  }
}

fn assert_aborted_206_prefix(wire: &[u8], expected: &[u8], max_win: usize) {
  let hdr_end = wire.windows(4).position(|w| w == b"\r\n\r\n").expect("hdr");
  let hdr = from_utf8(&wire[..hdr_end])
    .expect("utf8")
    .to_ascii_lowercase();
  assert!(hdr.starts_with("http/1.1 206 partial content\r\n"));
  let body_wire = &wire[hdr_end + 4..];
  assert!(!body_wire.starts_with(b"0\r\n") && !body_wire.ends_with(b"\r\n0\r\n\r\n"));
  let mut cur = body_wire;
  let mut dec = 0_usize;
  while let Some(sz_end) = cur.windows(2).position(|w| w == b"\r\n") {
    let len =
      usize::from_str_radix(from_utf8(&cur[..sz_end]).expect("hex").trim(), 16).expect("chunk");
    assert!(len > 0 && dec + len <= max_win);
    let d = &cur[sz_end + 2..];
    let take = d.len().min(len);
    assert_eq!(&d[..take], &expected[dec..dec + take]);
    dec += take;
    if d.len() < len + 2 {
      break;
    }
    cur = &d[len + 2..];
  }
  assert!(dec > 0);
}

#[hio::test]
async fn r2l5_01_utf8_malformed_dates_and_query_params_return_errors_without_panic() {
  let (_kv, _obj, _plane, _tid, addr, ak, sk, stop, bound) =
    setup_gateway(256 * 1024 * 1024, None).await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = format!("127.0.0.1:{}", addr.port());
  let gw = Gw {
    addr,
    host: host.clone(),
    creds: (ak.as_str(), sk.as_slice()),
  };

  let lock_hdr = [("x-amz-bucket-object-lock-enabled", "true")];
  assert_eq!(gw.req("PUT", "/utf8-bkt", &lock_hdr, b"").await.status, 200);
  assert_eq!(
    gw.req("PUT", "/utf8-bkt/ok.txt", &[], b"hello")
      .await
      .status,
    200
  );

  // 1. Unauthenticated 16-byte non-ASCII x-amz-date with byte 8 == 'T' and suffix 'Z'.
  let bad_date_req = format!(
    "GET /utf8-bkt/ok.txt HTTP/1.1\r\nHost: {host}\r\nAuthorization: AWS4-HMAC-SHA256 Credential=a/20261225/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00\r\nx-amz-date: aa中中Taaa中Z\r\nConnection: close\r\n\r\n"
  );
  let resp1 = send_raw_http(addr, bad_date_req.as_bytes(), false).await;
  assert_eq!(resp1.status, 400);
  assert!(
    resp1
      .body_str()
      .contains("<Code>AuthorizationHeaderMalformed</Code>")
  );

  // 2. Query parameter whose decoded key crosses multi-byte UTF-8 boundary at byte index 6.
  let resp2 = gw
    .req("GET", "/utf8-bkt/ok.txt?aa%E4%B8%AD%E4%B8%AD=1", &[], b"")
    .await;
  assert_eq!(resp2.status, 501);
  assert!(resp2.body_str().contains("<Code>NotImplemented</Code>"));

  // 3. Retention XML carrying a 20-byte multi-byte UTF-8 RetainUntilDate string.
  let bad_ret_xml = b"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>aa\xe4\xb8\xadaaaaaaaT00:00:00Z</RetainUntilDate></Retention>";
  let resp3 = gw
    .req("PUT", "/utf8-bkt/ok.txt?retention", &[], bad_ret_xml)
    .await;
  assert_eq!(resp3.status, 400);
  assert!(resp3.body_str().contains("<Code>InvalidArgument</Code>"));

  // 4. Subsequent legitimate request continues succeeding on the same worker core.
  let ok = gw.req("GET", "/utf8-bkt/ok.txt", &[], b"").await;
  assert_eq!(ok.status, 200);
  assert_eq!(ok.body, b"hello");

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn r2l5_05_future_presign_missing_hash_header_and_policy_not_principal() {
  let (_kv, _obj, _plane, _tid, addr, ak, sk, stop, bound) =
    setup_gateway(256 * 1024 * 1024, None).await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = format!("127.0.0.1:{}", addr.port());
  let gw = Gw {
    addr,
    host: host.clone(),
    creds: (ak.as_str(), sk.as_slice()),
  };

  assert_eq!(gw.req("PUT", "/sec-bkt", &[], b"").await.status, 200);
  assert_eq!(
    gw.req("PUT", "/sec-bkt/secret.txt", &[], b"top-secret")
      .await
      .status,
    200
  );

  // 1. Future presigned URL (> max_skew_secs = 900s) rejected with 403 RequestTimeTooSkewed.
  let now = now_unix_secs();
  let future_qs = presign_at_unix_sec(
    "GET",
    &host,
    "/sec-bkt/secret.txt",
    (&ak, &sk),
    (now + 3600, 604_800),
  );
  let future_resp = send_raw_http(
    addr,
    format!(
      "GET /sec-bkt/secret.txt?{future_qs} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
    )
    .as_bytes(),
    false,
  )
  .await;
  assert_eq!(future_resp.status, 403);
  assert!(
    future_resp
      .body_str()
      .contains("<Code>RequestTimeTooSkewed</Code>")
  );

  // 2. Streaming PUT without x-amz-content-sha256 rejected with 400 MissingSecurityHeader.
  let date_ok = {
    let (y, m, d, hh, mm, ss, _) = utc_components_from_secs(now);
    format!("{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z")
  };
  let scope_date = &date_ok[..8];
  let no_hash_put = format!(
    "PUT /sec-bkt/unsigned.bin HTTP/1.1\r\nHost: {host}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={ak}/{scope_date}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=00\r\nx-amz-date: {date_ok}\r\nContent-Length: 16\r\nConnection: close\r\n\r\n0123456789abcdef"
  );
  let missing_hash_resp = send_raw_http(addr, no_hash_put.as_bytes(), false).await;
  assert_eq!(missing_hash_resp.status, 400);
  assert!(
    missing_hash_resp
      .body_str()
      .contains("<Code>MissingSecurityHeader</Code>")
  );

  // 3. BlockPublicPolicy = true rejects Allow + NotPrincipal policies as public (403 AccessDenied).
  let pab_xml = b"<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>";
  assert_eq!(
    gw.req("PUT", "/sec-bkt?publicAccessBlock", &[], pab_xml)
      .await
      .status,
    200
  );
  let not_principal_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotPrincipal":{"AWS":"arn:aws:iam::123:user/none"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::sec-bkt/*"}]}"#;
  let np_resp = gw
    .req("PUT", "/sec-bkt?policy", &[], not_principal_pol)
    .await;
  assert_eq!(np_resp.status, 403);
  assert!(np_resp.body_str().contains("<Code>AccessDenied</Code>"));

  // 4. Duplicate keys and malformed JSON numbers return 400 MalformedPolicy.
  let dup_key_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::sec-bkt/*"}]}"#;
  let dup_resp = gw.req("PUT", "/sec-bkt?policy", &[], dup_key_pol).await;
  assert_eq!(dup_resp.status, 400);
  assert!(dup_resp.body_str().contains("<Code>MalformedPolicy</Code>"));

  let bad_num_pol = br#"{"Version":1..2e++--,"Statement":[]}"#;
  let num_resp = gw.req("PUT", "/sec-bkt?policy", &[], bad_num_pol).await;
  assert_eq!(num_resp.status, 400);
  assert!(num_resp.body_str().contains("<Code>MalformedPolicy</Code>"));

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn r2l5_06_multiwindow_range_over_4gib_ssec_streaming_copy_and_cleanup_sweep() {
  let (kv, obj, plane, tid, addr, ak, sk, stop, bound) =
    setup_gateway(1_500_000, Some(Duration::from_millis(20))).await;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = format!("127.0.0.1:{}", addr.port());
  let gw = Gw {
    addr,
    host: host.clone(),
    creds: (ak.as_str(), sk.as_slice()),
  };

  assert_eq!(gw.req("PUT", "/big-bkt", &[], b"").await.status, 200);
  let res = plane
    .resources_of(tid)
    .await
    .expect("resources")
    .into_iter()
    .find(|r| r.name == "big-bkt")
    .expect("bucket");
  let bucket_id = res.resource_id;

  // 1. Multi-window streaming Range > MAX_SMALL_OBJ_BYTE (4 MiB) splices exact SHA-256 across 4 windows.
  let payload_5m: Vec<u8> = (0..5_200_000_usize)
    .map(|i| ((i.wrapping_mul(131) ^ (i >> 5)) & 0xff) as u8)
    .collect();
  assert_eq!(
    gw.req("PUT", "/big-bkt/win.bin", &[], &payload_5m)
      .await
      .status,
    200
  );
  obj.reset_counters();
  let rng_hdr = [("range", "bytes=137-4900136")];
  let range_resp = gw.req("GET", "/big-bkt/win.bin", &rng_hdr, b"").await;
  assert_eq!(range_resp.status, 206);
  assert_eq!(
    range_resp.header("content-range"),
    Some("bytes 137-4900136/5200000")
  );
  assert_eq!(obj.get_calls.get(), 0);
  assert_eq!(obj.get_stream_calls.get(), 4);
  assert_eq!(
    Sha256::digest(&range_resp.body).as_slice(),
    Sha256::digest(&payload_5m[137..=4_900_136]).as_slice()
  );

  let (auth_r, date_r, ph_r) = sign_sigv4_headers(&SigV4SignReq {
    method: "GET",
    host: &host,
    path: "/big-bkt/win.bin",
    raw_query: "",
    access_key: &ak,
    secret: &sk,
    region: "us-east-1",
    body: b"",
  })
  .expect("sign");
  let win_req = |rng: &str| {
    format!(
      "GET /big-bkt/win.bin HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth_r}\r\nx-amz-date: {date_r}\r\nx-amz-content-sha256: {ph_r}\r\nRange: {rng}\r\nConnection: close\r\n\r\n"
    )
  };

  // Three interleaved rounds: fragmented normal vs window-2 short-read vs backend error.
  let bad_req = win_req("bytes=137-4900136");
  for _ in 0..3 {
    obj.range_mode.set(1);
    obj.reset_counters();
    let ok = gw.req("GET", "/big-bkt/win.bin", &rng_hdr, b"").await;
    assert_eq!(ok.status, 206);
    assert_eq!(ok.body, payload_5m[137..=4_900_136]);
    for mode in [2_u8, 3] {
      obj.range_mode.set(mode);
      obj.reset_counters();
      let mut s = TcpStream::connect(current_net_core(), addr)
        .await
        .expect("conn");
      write_all(&mut s, bad_req.as_bytes()).await;
      let mut wire = Vec::new();
      while let (Ok(n), b) = s.read(vec![0u8; 64 * 1024]).await
        && n > 0
      {
        wire.extend_from_slice(&b[..n]);
      }
      let _ = s.close().await;
      assert_aborted_206_prefix(&wire, &payload_5m[137..], 1_500_000);
      assert_eq!(obj.get_stream_calls.get(), 2);
    }
  }
  obj.range_mode.set(0);

  // 2. Range exceeding u32::MAX (> 4 GiB) on 5 GB object enters 206 streaming without 416 InvalidRange.
  let cur_k = object_current_key(bucket_id, "win.bin");
  let mut cur: ObjectCurrentRecord =
    icode::decode(&kv.get(&cur_k, None, None).await.expect("kv").expect("cur")).expect("cur dec");
  cur.size_byte = 5_000_000_000;
  let f_cur = kv.shard_fence(&cur_k).expect("f_cur");
  let mut txn = kv.begin(None).await.expect("txn");
  txn.put(cur_k, icode::encode(&cur)).expect("put cur");
  txn.commit(&[f_cur], None).await.expect("commit");
  obj.synthetic_len.set(Some(5_000_000_000));

  let head_4g = win_req("bytes=0-4294967296");
  let mut stream_4g = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect");
  write_all(&mut stream_4g, head_4g.as_bytes()).await;
  let mut head_buf = Vec::new();
  loop {
    let (res, b) = stream_4g.read(vec![0u8; 4096]).await;
    let n = res.expect("read 4g head");
    assert!(n > 0);
    head_buf.extend_from_slice(&b[..n]);
    if head_buf.windows(4).any(|w| w == b"\r\n\r\n") {
      break;
    }
  }
  let head_end = head_buf
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .expect("head end");
  let head_txt = from_utf8(&head_buf[..head_end]).expect("utf8 head");
  assert!(head_txt.starts_with("HTTP/1.1 206 Partial Content\r\n"));
  assert!(
    head_txt
      .to_ascii_lowercase()
      .contains("content-range: bytes 0-4294967296/5000000000")
  );
  let _ = stream_4g.close().await;
  sleep(Duration::from_millis(25)).await;
  assert!(
    obj.get_stream_calls.get() <= 32,
    "closing 4GiB range receiver must stop further window fetches"
  );
  obj.synthetic_len.set(None);

  // 3. CopyObject SSE-C key rotation streams without calling ObjStore::get.
  let (k1, k2) = ([0x33u8; 32], [0x77u8; 32]);
  let (k1_b64, k1_md5, k1_alg_h, k1_alg_v) = ssec_headers(&k1, false);
  let (src_b64, src_md5, src_alg_h, src_alg_v) = ssec_headers(&k1, true);
  let (k2_b64, k2_md5, k2_alg_h, k2_alg_v) = ssec_headers(&k2, false);
  let src_hdrs = [
    (k1_alg_h, k1_alg_v),
    ("x-amz-server-side-encryption-customer-key", &k1_b64),
    ("x-amz-server-side-encryption-customer-key-md5", &k1_md5),
  ];
  assert_eq!(
    gw.req("PUT", "/big-bkt/ssec-src.bin", &src_hdrs, &payload_5m)
      .await
      .status,
    200
  );
  obj.reset_counters();
  let copy_hdrs = [
    ("x-amz-copy-source", "/big-bkt/ssec-src.bin"),
    (src_alg_h, src_alg_v),
    (
      "x-amz-copy-source-server-side-encryption-customer-key",
      &src_b64,
    ),
    (
      "x-amz-copy-source-server-side-encryption-customer-key-md5",
      &src_md5,
    ),
    (k2_alg_h, k2_alg_v),
    ("x-amz-server-side-encryption-customer-key", &k2_b64),
    ("x-amz-server-side-encryption-customer-key-md5", &k2_md5),
  ];
  let copy_resp = gw
    .req("PUT", "/big-bkt/ssec-dst.bin", &copy_hdrs, b"")
    .await;
  assert_eq!(copy_resp.status, 200);
  assert_eq!(
    obj.get_calls.get(),
    0,
    "CopyObject SSE-C must not call full-object ObjStore::get"
  );
  assert!(obj.put_stream_calls.get() >= 1);

  let dst_hdrs = [
    (k2_alg_h, k2_alg_v),
    ("x-amz-server-side-encryption-customer-key", &k2_b64),
    ("x-amz-server-side-encryption-customer-key-md5", &k2_md5),
  ];
  let dst_get = gw.req("GET", "/big-bkt/ssec-dst.bin", &dst_hdrs, b"").await;
  assert_eq!(dst_get.status, 200);
  assert_eq!(
    Sha256::digest(&dst_get.body).as_slice(),
    Sha256::digest(&payload_5m).as_slice()
  );

  // 4. BoundS3Server::serve background cleanup sweep drains leftover multipart parts.
  let init = gw
    .req("POST", "/big-bkt/bg-clean.bin?uploads", &[], b"")
    .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("uid");
  let part_32k = vec![0x5Au8; 32 * 1024];
  let mut et1 = String::new();
  for pn in 1..=2 {
    let path = format!("/big-bkt/bg-clean.bin?partNumber={pn}&uploadId={uid}");
    let p = gw.req("PUT", &path, &[], &part_32k).await;
    assert_eq!(p.status, 200);
    if pn == 1 {
      et1 = p.header("etag").expect("et1").to_owned();
    }
  }
  obj.fail_delete.set(true);
  let comp_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part></CompleteMultipartUpload>"
  );
  let comp = gw
    .req(
      "POST",
      &format!("/big-bkt/bg-clean.bin?uploadId={uid}"),
      &[],
      comp_xml.as_bytes(),
    )
    .await;
  assert_eq!(comp.status, 200);
  let uid_num = parse_upload_id(&uid).expect("uid");
  let (ps, pe) = mp_part_range(bucket_id, uid_num);
  assert!(
    !kv
      .scan(&KeyRange::forward(ps.clone(), pe.clone(), 16), None, None)
      .await
      .expect("scan")
      .is_empty()
  );

  obj.fail_delete.set(false);
  let mut swept = false;
  for _ in 0..40 {
    sleep(Duration::from_millis(25)).await;
    if kv
      .scan(&KeyRange::forward(ps.clone(), pe.clone(), 16), None, None)
      .await
      .expect("scan")
      .is_empty()
    {
      swept = true;
      break;
    }
  }
  assert!(
    swept,
    "background sweep_pending_cleanups must clear leftover parts"
  );

  stop.trigger();
  let _ = srv.await;
}
