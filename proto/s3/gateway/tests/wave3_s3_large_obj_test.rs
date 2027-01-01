//! Integration tests for Wave 3 item 10 (large-object & streaming S3 hot paths):
//! - Pipelined & 256 KiB coalesced streaming PUT (plain & SSE-C) with digest/checksum verification
//! - Double-buffered streaming Range GET window prefetch & mid-stream abort isolation
//! - Bounded-wave concurrent multipart assembly (> 8 MiB spill coalescing & ObjReadSession reuse)
//! - SSE-C multipart streaming GET with session-backed lookahead part header prefetch

mod common;

use core::{
  cell::{Cell, RefCell},
  fmt::Debug,
  future::Future,
  hint::{black_box, spin_loop},
  str::from_utf8,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::crypto::md5;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  BoundS3Server, S3GatewayCfg, SigV4SignReq, bind_s3_gateway, checksum::base64_encode,
  error::S3Error, sign_sigv4_headers,
};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, MAX_INFLIGHT_CHUNKS, ObjData, ObjErr,
  ObjKey, ObjMeta, ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, write_all, xml_tag};
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream, time::sleep};
use hio_trait::AsyncReadRent;
use sha2::{Digest, Sha256};

fn ok_or_fail<T, E: Debug>(res: Result<T, E>, msg: &str) -> T {
  match res {
    Ok(val) => val,
    Err(err) => {
      assert!(black_box(false), "{msg}: {err:?}");
      loop {
        spin_loop();
      }
    }
  }
}

#[derive(Clone)]
struct LargeObjProbeStore {
  inner: MemObjStore,
  put_stream_chunk_lens: Rc<RefCell<Vec<usize>>>,
  active_range_reads: Rc<Cell<usize>>,
  max_concurrent_range_reads: Rc<Cell<usize>>,
  open_session_calls: Rc<Cell<usize>>,
  session_range_calls: Rc<Cell<usize>>,
  get_stream_calls: Rc<Cell<usize>>,
  fail_get_stream_on_call: Rc<Cell<Option<usize>>>,
  pace_range_reads: Rc<Cell<bool>>,
}

impl LargeObjProbeStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_stream_chunk_lens: Rc::new(RefCell::new(Vec::new())),
      active_range_reads: Rc::new(Cell::new(0)),
      max_concurrent_range_reads: Rc::new(Cell::new(0)),
      open_session_calls: Rc::new(Cell::new(0)),
      session_range_calls: Rc::new(Cell::new(0)),
      get_stream_calls: Rc::new(Cell::new(0)),
      fail_get_stream_on_call: Rc::new(Cell::new(None)),
      pace_range_reads: Rc::new(Cell::new(false)),
    }
  }

  fn reset_trace(&self) {
    self.put_stream_chunk_lens.borrow_mut().clear();
    self.active_range_reads.set(0);
    self.max_concurrent_range_reads.set(0);
    self.open_session_calls.set(0);
    self.session_range_calls.set(0);
    self.get_stream_calls.set(0);
    self.fail_get_stream_on_call.set(None);
    self.pace_range_reads.set(false);
  }
}

impl ObjStore for LargeObjProbeStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let cur = self.active_range_reads.get() + 1;
    self.active_range_reads.set(cur);
    if cur > self.max_concurrent_range_reads.get() {
      self.max_concurrent_range_reads.set(cur);
    }
    if self.pace_range_reads.get() {
      sleep(Duration::from_millis(4)).await;
    }
    let res = self.inner.range_read(key, range).await;
    self
      .active_range_reads
      .set(self.active_range_reads.get().saturating_sub(1));
    res
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self
      .open_session_calls
      .set(self.open_session_calls.get() + 1);
    self.inner.open_read_session(key).await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self
      .session_range_calls
      .set(self.session_range_calls.get() + 1);
    self.range_read(session.key(), range).await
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

impl ObjStreamStore for LargeObjProbeStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let lens = Rc::clone(&self.put_stream_chunk_lens);
    self
      .inner
      .put_stream(init, move || {
        let lens = Rc::clone(&lens);
        let fut = next_chunk();
        async move {
          let opt = fut.await?;
          if let Some(ref c) = opt {
            lens.borrow_mut().push(c.len());
          }
          Ok(opt)
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let call_idx = self.get_stream_calls.get() + 1;
    self.get_stream_calls.set(call_idx);
    if self.fail_get_stream_on_call.get() == Some(call_idx) {
      sleep(Duration::from_millis(5)).await;
      return Err(ObjErr::Backend("injected range window fault".into()));
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn setup_gateway(
  stream_range_window_bytes: u64,
) -> (
  MemKvStore,
  LargeObjProbeStore,
  SocketAddr,
  String,
  Vec<u8>,
  Shutdown,
  BoundS3Server<MemKvStore, LargeObjProbeStore>,
) {
  let kv = MemKvStore::new();
  let obj = LargeObjProbeStore::new();
  let plane = ok_or_fail(TenantPlane::new(kv.clone()), "init tenant plane");
  ok_or_fail(plane.bootstrap_root(EngineMask::ALL).await, "bootstrap");
  let (_tid, _owner, ak, sk) =
    setup_tenant_owner(&plane, "w3-large-org", "w3large", b"w3-large-secret").await;
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    stream_range_window_bytes,
    cleanup_sweep_interval: None,
    ..S3GatewayCfg::default()
  };
  let addr: SocketAddr = ok_or_fail("127.0.0.1:0".parse(), "parse addr");
  let bound = ok_or_fail(
    bind_s3_gateway(addr, kv.clone(), obj.clone(), cfg, stop.clone()),
    "bind s3 gateway",
  );
  let local = ok_or_fail(bound.local_addr(), "local addr");
  (kv, obj, local, ak, sk, stop, bound)
}

fn make_pattern(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| (((i.wrapping_mul(29) ^ (i >> 6)).wrapping_add(seed as usize)) & 0xff) as u8)
    .collect()
}

#[test]
fn wave3_s3_large_obj_streaming_coalescing_pipeline_and_multipart() {
  let rt = ok_or_fail(Runtime::new(), "wave3 large obj runtime");
  ok_or_fail(
    rt.block_on(Box::pin(async {
      let (_kv, obj, addr, ak, sk, stop, bound) = setup_gateway(1_500_000).await;
      let srv = spawn_local(async move {
        let _ = bound.serve().await;
      });
      let host = format!("127.0.0.1:{}", addr.port());
      let creds = (ak.as_str(), sk.as_slice());

      assert_eq!(
        send_signed((addr, &host), "PUT", "/w3-bkt", creds, &[], b"")
          .await
          .status,
        200
      );

      // 1. Plaintext 6.5 MiB streaming PUT coalesces incoming 64 KiB slices into 256 KiB chunks
      //    while verifying x-amz-checksum-sha256 in the pipelined producer.
      let payload_len = 6 * 1024 * 1024 + 512 * 1024 + 321;
      let big_plain = make_pattern(7, payload_len);
      let sha_b64 = base64_encode(&Sha256::digest(&big_plain));
      obj.reset_trace();
      let put_ok = send_signed(
        (addr, &host),
        "PUT",
        "/w3-bkt/plain-6m.bin",
        creds,
        &[
          ("x-amz-checksum-algorithm", "SHA256"),
          ("x-amz-checksum-sha256", sha_b64.as_str()),
        ],
        &big_plain,
      )
      .await;
      assert_eq!(put_ok.status, 200);
      assert_eq!(put_ok.header("x-amz-checksum-sha256"), Some(sha_b64.as_str()));

      let chunk_lens = obj.put_stream_chunk_lens.borrow().clone();
      let expected_chunks = payload_len.div_ceil(DEFAULT_CHUNK_BYTE);
      assert_eq!(
        chunk_lens.len(),
        expected_chunks,
        "plain streaming PUT must coalesce into {expected_chunks} chunks, got {}",
        chunk_lens.len()
      );
      for &len in &chunk_lens[..chunk_lens.len() - 1] {
        assert_eq!(len, DEFAULT_CHUNK_BYTE);
      }
      assert_eq!(
        chunk_lens[chunk_lens.len() - 1],
        payload_len % DEFAULT_CHUNK_BYTE
      );

      // Mismatched x-amz-checksum-sha256 must fail with 400 BadDigest and leave no committed key.
      let bad_sha = base64_encode(&[0xaa_u8; 32]);
      let bad_put = send_signed(
        (addr, &host),
        "PUT",
        "/w3-bkt/plain-bad-csum.bin",
        creds,
        &[
          ("x-amz-checksum-algorithm", "SHA256"),
          ("x-amz-checksum-sha256", bad_sha.as_str()),
        ],
        &big_plain,
      )
      .await;
      assert_eq!(bad_put.status, 400);
      assert!(bad_put.body_str().contains("<Code>BadDigest</Code>"));
      assert_eq!(
        send_signed((addr, &host), "GET", "/w3-bkt/plain-bad-csum.bin", creds, &[], b"")
          .await
          .status,
        404
      );

      // 2. Full streaming GET and double-buffered Range GET across 4 windows (1.5 MiB each).
      let full_get = send_signed((addr, &host), "GET", "/w3-bkt/plain-6m.bin", creds, &[], b"").await;
      assert_eq!(full_get.status, 200);
      assert_eq!(full_get.body, big_plain);

      obj.reset_trace();
      let range_get = send_signed(
        (addr, &host),
        "GET",
        "/w3-bkt/plain-6m.bin",
        creds,
        &[("range", "bytes=137-5999999")],
        b"",
      )
      .await;
      assert_eq!(range_get.status, 206);
      assert_eq!(range_get.body, big_plain[137..=5_999_999]);
      assert_eq!(obj.get_stream_calls.get(), 4);

      // Fault on window #2 aborts stream cleanly after window #1 without calling window #3.
      obj.reset_trace();
      obj.fail_get_stream_on_call.set(Some(2));
      let (auth_r, date_r, sha_r) = ok_or_fail(
        sign_sigv4_headers(&SigV4SignReq {
          method: "GET",
          host: &host,
          path: "/w3-bkt/plain-6m.bin",
          raw_query: "",
          access_key: creds.0,
          secret: creds.1,
          region: "us-east-1",
          body: b"",
        }),
        "sign raw range",
      );
      let raw_req = format!(
        "GET /w3-bkt/plain-6m.bin HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth_r}\r\nx-amz-date: {date_r}\r\nx-amz-content-sha256: {sha_r}\r\nRange: bytes=137-5999999\r\nConnection: close\r\n\r\n"
      );
      let mut sock = ok_or_fail(
        TcpStream::connect(current_net_core(), addr).await,
        "connect range abort",
      );
      write_all(&mut sock, raw_req.as_bytes()).await;
      let mut wire = Vec::new();
      while let (Ok(n), buf) = sock.read(vec![0_u8; 64 * 1024]).await
        && n > 0
      {
        wire.extend_from_slice(&buf[..n]);
      }
      let _ = sock.close().await;
      let hdr_end = ok_or_fail(
        wire.windows(4).position(|w| w == b"\r\n\r\n").ok_or("hdr"),
        "find hdr end",
      );
      let head_str = ok_or_fail(from_utf8(&wire[..hdr_end]), "utf8 head");
      assert!(head_str.starts_with("HTTP/1.1 206 Partial Content"));
      let body_wire = &wire[hdr_end + 4..];
      assert!(!body_wire.ends_with(b"0\r\n\r\n"));
      assert_eq!(obj.get_stream_calls.get(), 2);

      // 3. Large SSE-C streaming PUT (> 4 MiB) coalesces to 256 KiB blocks without intermediate copies.
      let ssec_key = [0x6b_u8; 32];
      let ssec_b64 = base64_encode(&ssec_key);
      let ssec_md5 = base64_encode(&md5(&ssec_key));
      let ssec_hdrs = [
        ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
        (
          "x-amz-server-side-encryption-customer-key",
          ssec_b64.as_str(),
        ),
        (
          "x-amz-server-side-encryption-customer-key-md5",
          ssec_md5.as_str(),
        ),
      ];
      let ssec_5m = make_pattern(19, 5 * 1024 * 1024 + 4096);
      obj.reset_trace();
      assert_eq!(
        send_signed(
          (addr, &host),
          "PUT",
          "/w3-bkt/ssec-5m.bin",
          creds,
          &ssec_hdrs,
          &ssec_5m,
        )
        .await
        .status,
        200
      );
      let ssec_chunks = obj.put_stream_chunk_lens.borrow().clone();
      assert!(!ssec_chunks.is_empty());
      for &len in &ssec_chunks[..ssec_chunks.len() - 1] {
        assert_eq!(len, DEFAULT_CHUNK_BYTE);
      }
      let got_ssec = send_signed(
        (addr, &host),
        "GET",
        "/w3-bkt/ssec-5m.bin",
        creds,
        &ssec_hdrs,
        b"",
      )
      .await;
      assert_eq!(got_ssec.status, 200);
      assert_eq!(got_ssec.body, ssec_5m);

      // 4. Large Multipart (> 8 MiB spill threshold) with mixed inline & multi-chunk parts:
      //    exercises bounded-wave concurrent assembly, ObjReadSession reuse, and spill coalescing.
      let init_mp = send_signed(
        (addr, &host),
        "POST",
        "/w3-bkt/mp-10m.bin?uploads",
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(init_mp.status, 200);
      let uid_mp = ok_or_fail(
        xml_tag(init_mp.body_str(), "UploadId").ok_or("uid"),
        "parse UploadId",
      );

      let mut expected_mp = Vec::new();
      let mut comp_xml = String::from("<CompleteMultipartUpload>");
      // 4 small inline parts (10 KiB each) + 5 large parts (2.1 MiB each) > 10.5 MiB total (> 8 MiB spill).
      for part_num in 1_u32..=9 {
        let part_len = if part_num <= 4 {
          10 * 1024 + part_num as usize
        } else {
          2 * 1024 * 1024 + 128 * 1024 + (part_num as usize * 17)
        };
        let part_data = make_pattern(part_num as u8 + 30, part_len);
        expected_mp.extend_from_slice(&part_data);
        let up = send_signed(
          (addr, &host),
          "PUT",
          &format!("/w3-bkt/mp-10m.bin?partNumber={part_num}&uploadId={uid_mp}"),
          creds,
          &[],
          &part_data,
        )
        .await;
        assert_eq!(up.status, 200);
        let etag = ok_or_fail(up.header("etag").ok_or("etag"), "part etag");
        comp_xml.push_str(&format!(
          "<Part><PartNumber>{part_num}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
      }
      comp_xml.push_str("</CompleteMultipartUpload>");

      obj.reset_trace();
      obj.pace_range_reads.set(true);
      let comp_resp = send_signed(
        (addr, &host),
        "POST",
        &format!("/w3-bkt/mp-10m.bin?uploadId={uid_mp}"),
        creds,
        &[],
        comp_xml.as_bytes(),
      )
      .await;
      obj.pace_range_reads.set(false);
      assert_eq!(comp_resp.status, 200);

      // Verify bounded concurrent reads (> 1, <= MAX_INFLIGHT_CHUNKS), ObjReadSession reuse,
      // and coalesced 256 KiB output chunks across inline + spilled chunks.
      assert!(
        obj.max_concurrent_range_reads.get() > 1
          && obj.max_concurrent_range_reads.get() <= MAX_INFLIGHT_CHUNKS,
        "expected bounded concurrent assembly reads in 2..={MAX_INFLIGHT_CHUNKS}, got {}",
        obj.max_concurrent_range_reads.get()
      );
      assert_eq!(obj.open_session_calls.get(), 5);
      assert!(obj.session_range_calls.get() > 5);

      let mp_put_lens = obj.put_stream_chunk_lens.borrow().clone();
      let exp_mp_chunks = expected_mp.len().div_ceil(DEFAULT_CHUNK_BYTE);
      assert_eq!(mp_put_lens.len(), exp_mp_chunks);
      for &len in &mp_put_lens[..mp_put_lens.len() - 1] {
        assert_eq!(len, DEFAULT_CHUNK_BYTE);
      }
      assert_eq!(
        mp_put_lens[mp_put_lens.len() - 1],
        expected_mp.len() % DEFAULT_CHUNK_BYTE
      );

      let got_mp = send_signed((addr, &host), "GET", "/w3-bkt/mp-10m.bin", creds, &[], b"").await;
      assert_eq!(got_mp.status, 200);
      assert_eq!(got_mp.body.len(), expected_mp.len());
      assert_eq!(Sha256::digest(&got_mp.body), Sha256::digest(&expected_mp));

      // 5. SSE-C 6-part (> 5 MiB) streaming GET uses ObjReadSession and lookahead header prefetch.
      let init_ssec_mp = send_signed(
        (addr, &host),
        "POST",
        "/w3-bkt/ssec-mp-6m.bin?uploads",
        creds,
        &ssec_hdrs,
        b"",
      )
      .await;
      assert_eq!(init_ssec_mp.status, 200);
      let uid_ssec = ok_or_fail(
        xml_tag(init_ssec_mp.body_str(), "UploadId").ok_or("uid"),
        "parse ssec UploadId",
      );
      let mut expected_ssec_mp = Vec::new();
      let mut ssec_comp_xml = String::from("<CompleteMultipartUpload>");
      for part_num in 1_u32..=6 {
        let part_data = make_pattern(part_num as u8 + 70, 900 * 1024 + part_num as usize * 13);
        expected_ssec_mp.extend_from_slice(&part_data);
        let up = send_signed(
          (addr, &host),
          "PUT",
          &format!("/w3-bkt/ssec-mp-6m.bin?partNumber={part_num}&uploadId={uid_ssec}"),
          creds,
          &ssec_hdrs,
          &part_data,
        )
        .await;
        assert_eq!(up.status, 200);
        let etag = ok_or_fail(up.header("etag").ok_or("etag"), "ssec part etag");
        ssec_comp_xml.push_str(&format!(
          "<Part><PartNumber>{part_num}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
      }
      ssec_comp_xml.push_str("</CompleteMultipartUpload>");
      assert_eq!(
        send_signed(
          (addr, &host),
          "POST",
          &format!("/w3-bkt/ssec-mp-6m.bin?uploadId={uid_ssec}"),
          creds,
          &[],
          ssec_comp_xml.as_bytes(),
        )
        .await
        .status,
        200
      );

      obj.reset_trace();
      let got_ssec_mp = send_signed(
        (addr, &host),
        "GET",
        "/w3-bkt/ssec-mp-6m.bin",
        creds,
        &ssec_hdrs,
        b"",
      )
      .await;
      assert_eq!(got_ssec_mp.status, 200);
      assert_eq!(got_ssec_mp.body, expected_ssec_mp);
      assert!(obj.open_session_calls.get() >= 1);
      assert!(obj.session_range_calls.get() >= 6);

      // Cross-part Range GET on SSE-C multipart (> 4 MiB) streams accurately.
      let cross_range = send_signed(
        (addr, &host),
        "GET",
        "/w3-bkt/ssec-mp-6m.bin",
        creds,
        &[
          ssec_hdrs[0],
          ssec_hdrs[1],
          ssec_hdrs[2],
          ("range", "bytes=100000-4999999"),
        ],
        b"",
      )
      .await;
      assert_eq!(cross_range.status, 206);
      assert_eq!(cross_range.body, expected_ssec_mp[100_000..=4_999_999]);

      stop.trigger();
      let _ = srv.await;
      Ok::<(), S3Error>(())
    })),
    "wave3 large obj runtime",
  );
}
