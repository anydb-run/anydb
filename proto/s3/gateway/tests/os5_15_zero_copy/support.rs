//! Shared backing store mock and HTTP helpers for `os5_15_zero_copy_test`.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  net::SocketAddr,
  str::from_utf8,
};
#[cfg(target_os = "linux")]
use std::fs::metadata;
#[cfg(unix)]
use std::fs::read_dir;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::{
  fs::{File, OpenOptions, TryLockError},
  io::{Error as StdIoError, ErrorKind as StdErrorKind, Read as _, Seek as _, SeekFrom},
  path::{Path, PathBuf},
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  BitrotSpanMeta, Checksum, ChecksumAlg, CodecKind, DeleteCond, DirectBypassReason,
  DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PinnedClone, PinnedDirectFile, PinnedSource, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use aws_sigv4::{SignReq, sign_headers};
use crc32c_simd::crc32c;
use hio::{current_net_core, tcp::TcpStream, time::sleep};
use hio_trait::AsyncReadRent;

use crate::{
  common::{HttpResp, write_all},
  gw_base::ok_or_fail,
};

pub fn now_secs_test() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

#[derive(Clone)]
pub struct DirectEntry {
  pub key: ObjKey,
  pub path: PathBuf,
  pub base_off: u64,
  pub len: u64,
  pub use_cloner: bool,
  pub checksum_override: Option<Checksum>,
  pub bitrot: Option<BitrotSpanMeta>,
  pub expected_disk_crc: Option<u32>,
}

pub struct OpaqueSegmentHandle(PathBuf);

impl PinnedSource for OpaqueSegmentHandle {
  type Duplicate = File;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    let cloned = match OpenOptions::new().read(true).open(&self.0) {
      Ok(file) => file,
      Err(err) => return PinnedClone::Failed(Box::from(err.to_string())),
    };
    if let Err(err) = cloned.try_lock_shared() {
      let err = match err {
        TryLockError::WouldBlock => StdIoError::from(StdErrorKind::WouldBlock),
        TryLockError::Error(io) => io,
      };
      return PinnedClone::Failed(Box::from(err.to_string()));
    }
    PinnedClone::Duplicated(cloned)
  }
}

pub struct PinnedStdFile(File);

impl PinnedSource for PinnedStdFile {
  type Duplicate = File;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    match self.0.try_clone() {
      Ok(file) => PinnedClone::Duplicated(file),
      Err(err) => PinnedClone::Failed(Box::from(err.to_string())),
    }
  }
}

pub enum MockPinnedSource {
  Opaque(OpaqueSegmentHandle),
  Std(PinnedStdFile),
}

impl PinnedSource for MockPinnedSource {
  type Duplicate = File;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    match self {
      Self::Opaque(source) => source.clone_pinned(),
      Self::Std(source) => source.clone_pinned(),
    }
  }
}

#[derive(Clone)]
pub struct DirectTestObjStore {
  inner: MemObjStore,
  recorded_puts: Rc<RefCell<Vec<(ObjKey, PutCond)>>>,
  direct_entries: Rc<RefCell<Vec<DirectEntry>>>,
  pub probe_calls: Rc<Cell<usize>>,
  /// Counts `DirectTransferProbe::Direct` responses returned by the mock backing store
  /// (including probes the gateway later bypasses for `bitrot` or checksum mismatch).
  /// This counts probe outcomes, unlike `get_stream_calls`, which counts actual streaming
  /// fallbacks.
  pub direct_probes: Rc<Cell<usize>>,
  pub disable_direct: Rc<Cell<bool>>,
  pub get_stream_calls: Rc<Cell<usize>>,
  pub stream_bytes: Rc<Cell<u64>>,
  pub open_session_calls: Rc<Cell<usize>>,
  pub session_range_calls: Rc<Cell<usize>>,
}

impl DirectTestObjStore {
  pub fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      recorded_puts: Rc::new(RefCell::new(Vec::new())),
      direct_entries: Rc::new(RefCell::new(Vec::new())),
      probe_calls: Rc::new(Cell::new(0)),
      direct_probes: Rc::new(Cell::new(0)),
      disable_direct: Rc::new(Cell::new(false)),
      get_stream_calls: Rc::new(Cell::new(0)),
      stream_bytes: Rc::new(Cell::new(0)),
      open_session_calls: Rc::new(Cell::new(0)),
      session_range_calls: Rc::new(Cell::new(0)),
    }
  }

  pub fn register_entry(&self, entry: DirectEntry) {
    self.direct_entries.borrow_mut().push(entry);
  }

  fn find_entry(&self, key: &ObjKey) -> Option<DirectEntry> {
    self
      .direct_entries
      .borrow()
      .iter()
      .find(|e| e.key == *key)
      .cloned()
  }

  fn verify_disk_crc(&self, key: &ObjKey) -> ObjResult<()> {
    let Some(entry) = self.find_entry(key) else {
      return Ok(());
    };
    let Some(expected) = entry.expected_disk_crc else {
      return Ok(());
    };
    let mut f = File::open(&entry.path).map_err(|err| ObjErr::Backend(err.to_string().into()))?;
    f.seek(SeekFrom::Start(entry.base_off))
      .map_err(|err| ObjErr::Backend(err.to_string().into()))?;
    let len =
      usize::try_from(entry.len).map_err(|_| ObjErr::InvalidArg("entry length overflow".into()))?;
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf)
      .map_err(|err| ObjErr::Backend(err.to_string().into()))?;
    let actual = crc32c(&buf);
    if actual != expected {
      return Err(ObjErr::Corrupt { expected, actual });
    }
    Ok(())
  }

  pub fn last_put_for_codec(&self, target_idx: usize) -> (ObjKey, PutCond) {
    self.recorded_puts.borrow()[target_idx].clone()
  }
}

impl ObjStore for DirectTestObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self
      .recorded_puts
      .borrow_mut()
      .push((key.clone(), cond.clone()));
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.verify_disk_crc(key)?;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.verify_disk_crc(key)?;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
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
    self.inner.range_read_with_session(session, range).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for DirectTestObjStore {
  type PinnedFile = PinnedDirectFile<MockPinnedSource>;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let cond = init.cond.clone();
    let key = init.key.clone();
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.recorded_puts.borrow_mut().push((key, cond));
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.get_stream_calls.set(self.get_stream_calls.get() + 1);
    self.verify_disk_crc(&req.key)?;
    let stream_bytes = Rc::clone(&self.stream_bytes);
    self
      .inner
      .get_stream(req, move |chunk| {
        stream_bytes.set(stream_bytes.get().saturating_add(chunk.len() as u64));
        on_chunk(chunk)
      })
      .await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.probe_calls.set(self.probe_calls.get() + 1);
    if self.disable_direct.get() {
      return Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len: 0,
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      });
    }
    let Some(entry) = self.find_entry(key) else {
      return Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
        len: 0,
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      });
    };
    let checksum = match entry.checksum_override {
      Some(cs) => cs,
      None => self.inner.head(key).await?.checksum,
    };
    let (file_offset, len) = match range {
      Some(spec) => {
        let (start, end) = spec.resolve(entry.len)?;
        (entry.base_off + start, end - start)
      }
      None => (entry.base_off, entry.len),
    };
    let source = if entry.use_cloner {
      MockPinnedSource::Opaque(OpaqueSegmentHandle(entry.path.clone()))
    } else {
      let file = OpenOptions::new()
        .read(true)
        .open(&entry.path)
        .map_err(|err| ObjErr::Backend(err.to_string().into()))?;
      MockPinnedSource::Std(PinnedStdFile(file))
    };
    let pinned = PinnedDirectFile::new(Rc::new(source));
    self.direct_probes.set(self.direct_probes.get() + 1);
    Ok(DirectTransferProbe::Direct {
      file: pinned,
      file_offset,
      len,
      checksum,
      bitrot: entry.bitrot,
    })
  }
}

pub fn find_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
  headers
    .iter()
    .find(|(k, _)| k.eq_ignore_ascii_case(name))
    .map(|(_, v)| v.as_str())
}

pub async fn read_one_http_message(stream: &mut TcpStream, raw: &mut Vec<u8>) -> HttpResp {
  let hdr_end = loop {
    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
      break pos;
    }
    let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
    let n = ok_or_fail(res, "tcp read head");
    assert!(n > 0, "unexpected EOF waiting for HTTP head");
    raw.extend_from_slice(&buf[..n]);
  };
  let head_str = ok_or_fail(from_utf8(&raw[..hdr_end]), "utf8 head").to_owned();
  raw.drain(..hdr_end + 4);

  let mut lines = head_str.split("\r\n");
  let status_line = lines.next().map_or("", |s| s);
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|s| s.parse::<u16>().ok())
    .unwrap_or(0);
  let mut headers = Vec::new();
  let mut content_len: Option<usize> = None;
  for line in lines {
    if let Some((k, v)) = line.split_once(':') {
      let (kt, vt) = (k.trim().to_owned(), v.trim().to_owned());
      if kt.eq_ignore_ascii_case("content-length") {
        content_len = vt.parse::<usize>().ok();
      }
      headers.push((kt, vt));
    }
  }
  if status == 100 || status == 204 || status == 304 {
    return HttpResp {
      status,
      headers,
      body: Vec::new(),
    };
  }
  let body = match content_len {
    Some(cl) => {
      while raw.len() < cl {
        let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
        let n = ok_or_fail(res, "tcp read body");
        assert!(n > 0, "unexpected EOF inside HTTP body");
        raw.extend_from_slice(&buf[..n]);
      }
      raw.drain(..cl).collect()
    }
    None => Vec::new(),
  };
  HttpResp {
    status,
    headers,
    body,
  }
}

pub async fn assert_get_rejected_or_aborted(
  addr: SocketAddr,
  host: &str,
  target: &str,
  creds: (&str, &[u8]),
  range: Option<&str>,
) {
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let signed = ok_or_fail(
    sign_headers(
      &SignReq {
        method: "GET",
        host,
        path,
        raw_query,
        access_key: creds.0,
        secret: creds.1,
        region: "us-east-1",
        service: "s3",
        body: b"",
        payload_sha256: None,
        security_token: None,
        extra_headers: &[],
      },
      now_secs_test(),
    ),
    "sign rejected get",
  );
  let mut head = format!(
    "GET {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: 0\r\nConnection: close\r\n",
    signed.authorization, signed.amz_date, signed.content_sha256
  );
  if let Some(r) = range {
    head.push_str(&format!("range: {r}\r\n"));
  }
  head.push_str("\r\n");
  let mut sock = ok_or_fail(
    TcpStream::connect(current_net_core(), addr).await,
    "connect rejected get",
  );
  write_all(&mut sock, head.as_bytes()).await;
  let mut raw = Vec::new();
  loop {
    let (res, buf) = sock.read(vec![0u8; 64 * 1024]).await;
    let Ok(n) = res else { break };
    if n == 0 {
      break;
    }
    raw.extend_from_slice(&buf[..n]);
  }
  let _ = sock.close().await;
  let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
    panic!(
      "expected HTTP response header before disconnect, got {} bytes",
      raw.len()
    );
  };
  let head_str = ok_or_fail(from_utf8(&raw[..pos]), "utf8 abort head");
  if head_str.starts_with("HTTP/1.1 200") || head_str.starts_with("HTTP/1.1 206") {
    assert!(
      head_str
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked"),
      "corrupted payload must abort a chunked 200/206 transfer, got {head_str}"
    );
    assert!(
      !raw[pos + 4..].ends_with(b"0\r\n\r\n"),
      "corrupted payload completed chunked 200/206 transfer"
    );
  } else {
    assert!(
      head_str.starts_with("HTTP/1.1 500"),
      "expected 500 InternalError on corrupt read, got {head_str}"
    );
  }
}

pub fn build_expect_head(
  host: &str,
  target: &str,
  creds: (&str, &[u8]),
  content_len: usize,
  payload_sha256: &str,
) -> Vec<u8> {
  let signed = ok_or_fail(
    sign_headers(
      &SignReq {
        method: "PUT",
        host,
        path: target,
        raw_query: "",
        access_key: creds.0,
        secret: creds.1,
        region: "us-east-1",
        service: "s3",
        body: b"",
        payload_sha256: Some(payload_sha256),
        security_token: None,
        extra_headers: &[],
      },
      now_secs_test(),
    ),
    "sign_headers",
  );
  format!(
    "PUT {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {content_len}\r\nExpect: 100-continue\r\n\r\n",
    signed.authorization, signed.amz_date, signed.content_sha256
  )
  .into_bytes()
}

#[cfg(unix)]
fn open_fd_count() -> usize {
  #[cfg(target_os = "linux")]
  let fd_dir = "/proc/self/fd";
  #[cfg(not(target_os = "linux"))]
  let fd_dir = "/dev/fd";
  ok_or_fail(read_dir(fd_dir), "read process fd directory").count()
}

#[cfg(unix)]
async fn settle_fd_baseline() -> usize {
  // Prior `send_signed` server `handle_conn` tasks may still be finishing `shutdown()` and
  // dropping their `TcpStream` / `Body::File` descriptors when `send_raw_http` returns.
  let mut prev = open_fd_count();
  let mut stable = 0_usize;
  for _ in 0..40 {
    sleep(Duration::from_millis(10)).await;
    let cur = open_fd_count();
    if cur == prev {
      stable += 1;
    } else {
      stable = 0;
      prev = cur;
    }
    if stable >= 2 {
      break;
    }
  }
  prev
}

pub async fn wait_path_unlocked(path: &Path, ctx: &str) {
  let probe = ok_or_fail(OpenOptions::new().read(true).write(true).open(path), ctx);
  for _ in 0..80 {
    match probe.try_lock() {
      Ok(()) => {
        ok_or_fail(probe.unlock(), ctx);
        return;
      }
      Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(25)).await,
      Err(TryLockError::Error(err)) => {
        ok_or_fail::<(), StdIoError>(Err(err), ctx);
        return;
      }
    }
  }
  ok_or_fail::<(), StdIoError>(Err(StdIoError::from(StdErrorKind::WouldBlock)), ctx);
}

#[cfg(target_os = "linux")]
fn open_backing_fd_count(target: &Path) -> usize {
  let target_meta = ok_or_fail(metadata(target), "stat backing path");
  let want = (target_meta.dev(), target_meta.ino());
  let Ok(entries) = read_dir("/proc/self/fd") else {
    return 0;
  };
  let mut cnt = 0_usize;
  for entry in entries.flatten() {
    if let Ok(st) = metadata(entry.path())
      && (st.dev(), st.ino()) == want
    {
      cnt += 1;
    }
  }
  cnt
}

pub async fn assert_direct_get_partial_disconnect(
  addr: SocketAddr,
  host: &str,
  target: &str,
  creds: (&str, &[u8]),
  expected_content_len: usize,
  cancel_path: &PathBuf,
) {
  let probe = ok_or_fail(
    OpenOptions::new().read(true).write(true).open(cancel_path),
    "open cancel backing lock probe",
  );
  match probe.try_lock() {
    Ok(()) => ok_or_fail(probe.unlock(), "unlock pre-disconnect probe"),
    Err(err) => panic!("cancel backing file locked before stalled GET: {err:?}"),
  }
  #[cfg(unix)]
  let fd_baseline = settle_fd_baseline().await;
  #[cfg(target_os = "linux")]
  let backing_baseline = open_backing_fd_count(cancel_path);
  #[cfg(target_os = "linux")]
  assert!(backing_baseline >= 1);

  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let signed = ok_or_fail(
    sign_headers(
      &SignReq {
        method: "GET",
        host,
        path,
        raw_query,
        access_key: creds.0,
        secret: creds.1,
        region: "us-east-1",
        service: "s3",
        body: b"",
        payload_sha256: None,
        security_token: None,
        extra_headers: &[],
      },
      now_secs_test(),
    ),
    "sign partial disconnect get",
  );
  let head = format!(
    "GET {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    signed.authorization, signed.amz_date, signed.content_sha256
  );
  let mut sock = ok_or_fail(
    TcpStream::connect(current_net_core(), addr).await,
    "connect partial disconnect get",
  );
  write_all(&mut sock, head.as_bytes()).await;
  let mut raw = Vec::new();
  let hdr_end = loop {
    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
      break pos;
    }
    let (res, buf) = sock.read(vec![0u8; 16 * 1024]).await;
    let n = ok_or_fail(res, "read partial disconnect head");
    assert!(n > 0, "unexpected EOF before direct response headers");
    raw.extend_from_slice(&buf[..n]);
  };
  let head_str = ok_or_fail(from_utf8(&raw[..hdr_end]), "utf8 partial head");
  assert!(
    head_str.starts_with("HTTP/1.1 200"),
    "expected 200 OK on direct transfer before disconnect, got {head_str}"
  );
  let expected_cl_hdr = format!("content-length: {expected_content_len}");
  assert!(
    head_str.to_ascii_lowercase().contains(&expected_cl_hdr),
    "expected `{expected_cl_hdr}` header, got {head_str}"
  );
  if raw.len() == hdr_end + 4 {
    let (res, buf) = sock.read(vec![0u8; 4096]).await;
    let n = ok_or_fail(res, "read first body bytes");
    assert!(n > 0, "unexpected EOF before initial body chunk");
    raw.extend_from_slice(&buf[..n]);
  }
  let body_read = raw.len().saturating_sub(hdr_end + 4);
  assert!(
    body_read > 0 && body_read < expected_content_len,
    "expected partial body before mid-stream disconnect, read {body_read} of {expected_content_len}"
  );

  // While the client stalls mid-transfer, `Body::File` / `AdoptedDriverFile` still holds
  // its cloned `std::fs::File` descriptor and shared flock.
  assert!(
    matches!(probe.try_lock(), Err(TryLockError::WouldBlock)),
    "Body::File must remain open and locked while transfer is stalled mid-flight"
  );
  #[cfg(unix)]
  {
    let active_fds = open_fd_count();
    assert!(
      active_fds > fd_baseline,
      "expected active direct transfer fds ({active_fds}) > baseline ({fd_baseline})"
    );
  }
  #[cfg(target_os = "linux")]
  {
    let active_backing = open_backing_fd_count(cancel_path);
    assert!(
      active_backing > backing_baseline,
      "expected active backing fds ({active_backing}) > baseline ({backing_baseline})"
    );
  }

  drop(sock);

  let mut released = false;
  for _ in 0..80 {
    let unlocked = match probe.try_lock() {
      Ok(()) => {
        ok_or_fail(probe.unlock(), "unlock probe after disconnect");
        true
      }
      Err(TryLockError::WouldBlock) => false,
      Err(TryLockError::Error(err)) => panic!("lock probe failed after disconnect: {err}"),
    };
    #[cfg(unix)]
    let fds_returned = open_fd_count() <= fd_baseline;
    #[cfg(not(unix))]
    let fds_returned = true;
    #[cfg(target_os = "linux")]
    let backing_closed = open_backing_fd_count(cancel_path) == backing_baseline;
    #[cfg(not(target_os = "linux"))]
    let backing_closed = true;
    if unlocked && fds_returned && backing_closed {
      released = true;
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  assert!(
    released,
    "server leaked Body::File descriptor or flock after disconnect"
  );
}
