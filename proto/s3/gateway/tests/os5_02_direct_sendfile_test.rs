//! Loopback S3 `send_file_exact` verification for OS5_02:
//! - Compares real direct file bytes vs `get_stream` fallback bytes across 3 rounds
//! - Cancels a 24 MiB direct GET mid-transfer while `Body::File` is actively sending,
//!   verifies the cloned `std::fs::File` lock & open descriptor are held until disconnect
//!   and released immediately after cancel, then confirms reopen & re-GET integrity.

mod common;
#[path = "common/gw_base.rs"]
mod gw_base;

use core::{
  cell::{Cell, RefCell},
  future::Future,
  str::from_utf8,
  time::Duration,
};
#[cfg(target_os = "linux")]
use std::fs::metadata;
#[cfg(unix)]
use std::fs::read_dir;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "linux")]
use std::path::Path;
use std::{
  env::temp_dir,
  fs::{File, OpenOptions, TryLockError, remove_file},
  io::{
    Error as StdIoError, ErrorKind as StdErrorKind, Read as _, Seek as _, SeekFrom, Write as _,
  },
  path::PathBuf,
  process::id as process_id,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_s3_gateway::{SigV4SignReq, error::S3Error, sign_sigv4_headers};
use anydb_spi_obj::{
  BitrotSpanMeta, Checksum, ChecksumAlg, CodecKind, DeleteCond, DirectBypassReason,
  DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PinnedClone, PinnedDirectFile, PinnedSource, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::Epoch;
use common::{send_signed, setup_tenant_owner, write_all};
use crc32c_simd::crc32c;
use gw_base::{assert_s3_err, init_plane, ok_or_fail, start_gateway_with_obj};
use hio::{Runtime, current_net_core, tcp::TcpStream, time::sleep};
use hio_trait::AsyncReadRent;

const DIRECT_PAD: u64 = 256;
const SMALL_OBJ_LEN: usize = 96 * 1024;
const BIG_DIRECT_LEN: usize = 24 * 1024 * 1024;

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
  fn drop(&mut self) {
    let _ = remove_file(&self.0);
  }
}

#[cfg(unix)]
fn open_fd_count() -> usize {
  #[cfg(target_os = "linux")]
  let fd_dir = "/proc/self/fd";
  #[cfg(not(target_os = "linux"))]
  let fd_dir = "/dev/fd";
  ok_or_fail(read_dir(fd_dir), "read process fd directory").count()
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

#[derive(Clone)]
struct DirectSpec {
  key: ObjKey,
  path: PathBuf,
  offset: u64,
  len: u64,
  bitrot: Option<BitrotSpanMeta>,
}

struct PinnedPathCloner {
  path: PathBuf,
  direct_clones: Rc<Cell<usize>>,
  direct_bytes: Rc<Cell<u64>>,
  len: u64,
}

impl PinnedSource for PinnedPathCloner {
  type Duplicate = File;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    let cloned = match OpenOptions::new().read(true).open(&self.path) {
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
    self.direct_clones.set(self.direct_clones.get() + 1);
    self
      .direct_bytes
      .set(self.direct_bytes.get().saturating_add(self.len));
    PinnedClone::Duplicated(cloned)
  }
}

#[derive(Clone)]
struct LoopbackDirectStore {
  inner: MemObjStore,
  specs: Rc<RefCell<Vec<DirectSpec>>>,
  last_puts: Rc<RefCell<Vec<ObjKey>>>,
  direct_clones: Rc<Cell<usize>>,
  direct_file_bytes: Rc<Cell<u64>>,
  fallback_get_bytes: Rc<Cell<u64>>,
  fallback_stream_bytes: Rc<Cell<u64>>,
}

impl LoopbackDirectStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      specs: Rc::new(RefCell::new(Vec::new())),
      last_puts: Rc::new(RefCell::new(Vec::new())),
      direct_clones: Rc::new(Cell::new(0)),
      direct_file_bytes: Rc::new(Cell::new(0)),
      fallback_get_bytes: Rc::new(Cell::new(0)),
      fallback_stream_bytes: Rc::new(Cell::new(0)),
    }
  }

  fn reset_counters(&self) {
    self.direct_clones.set(0);
    self.direct_file_bytes.set(0);
    self.fallback_get_bytes.set(0);
    self.fallback_stream_bytes.set(0);
  }

  fn register(&self, spec: DirectSpec) {
    self.specs.borrow_mut().push(spec);
  }

  fn find_spec(&self, key: &ObjKey) -> Option<DirectSpec> {
    self
      .specs
      .borrow()
      .iter()
      .find(|entry| entry.key == *key)
      .cloned()
  }

  fn last_put_key(&self, idx: usize) -> ObjKey {
    self.last_puts.borrow()[idx].clone()
  }
}

impl ObjStore for LoopbackDirectStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.last_puts.borrow_mut().push(key.clone());
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let data = self.inner.get(key).await?;
    self.fallback_get_bytes.set(
      self
        .fallback_get_bytes
        .get()
        .saturating_add(data.data.len() as u64),
    );
    Ok(data)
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

impl ObjStreamStore for LoopbackDirectStore {
  type PinnedFile = PinnedDirectFile<PinnedPathCloner>;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let key = init.key.clone();
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.last_puts.borrow_mut().push(key);
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let counter = Rc::clone(&self.fallback_stream_bytes);
    self
      .inner
      .get_stream(req, move |chunk| {
        counter.set(counter.get().saturating_add(chunk.len() as u64));
        on_chunk(chunk)
      })
      .await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    let Some(spec) = self.find_spec(key) else {
      return Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(CodecKind::Lz4Fast),
        len: 0,
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      });
    };
    let checksum = self.inner.head(key).await?.checksum;
    let (file_offset, len) = match range {
      Some(r) => {
        let (start, end) = r.resolve(spec.len)?;
        (spec.offset + start, end - start)
      }
      None => (spec.offset, spec.len),
    };
    // Open an independent file description per cloned `Body::File` and hold an
    // advisory shared lock so the test observes the exact server descriptor lifetime.
    let pinned = PinnedDirectFile::new(Rc::new(PinnedPathCloner {
      path: spec.path,
      direct_clones: Rc::clone(&self.direct_clones),
      direct_bytes: Rc::clone(&self.direct_file_bytes),
      len,
    }));
    Ok(DirectTransferProbe::Direct {
      file: pinned,
      file_offset,
      len,
      checksum,
      bitrot: spec.bitrot,
    })
  }
}

fn build_signed_get_head(host: &str, path: &str, creds: (&str, &[u8])) -> Vec<u8> {
  let (auth, amz_date, sha) = ok_or_fail(
    sign_sigv4_headers(&SigV4SignReq {
      method: "GET",
      host,
      path,
      raw_query: "",
      access_key: creds.0,
      secret: creds.1,
      region: "us-east-1",
      body: b"",
    }),
    "sign raw get",
  );
  format!(
    "GET {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {sha}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
  )
  .into_bytes()
}

fn assert_backing_unlocked(probe_file: &File, ctx: &str) {
  match probe_file.try_lock() {
    Ok(()) => ok_or_fail(probe_file.unlock(), ctx),
    Err(err) => panic!("{ctx}: backing file still locked: {err:?}"),
  }
}

async fn wait_backing_unlocked(probe_file: &File, ctx: &str) {
  for _ in 0..80 {
    match probe_file.try_lock() {
      Ok(()) => {
        ok_or_fail(probe_file.unlock(), ctx);
        return;
      }
      Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(25)).await,
      Err(TryLockError::Error(err)) => panic!("{ctx}: lock probe failed: {err}"),
    }
  }
  assert_backing_unlocked(probe_file, ctx);
}

async fn wait_fds_and_backing_released(
  probe_file: &File,
  backing_path: &PathBuf,
  fd_baseline: usize,
  backing_baseline: usize,
  ctx: &str,
) {
  let _ = (backing_path, fd_baseline, backing_baseline);
  let mut released = false;
  for _ in 0..80 {
    let unlocked = match probe_file.try_lock() {
      Ok(()) => {
        ok_or_fail(probe_file.unlock(), ctx);
        true
      }
      Err(TryLockError::WouldBlock) => false,
      Err(TryLockError::Error(err)) => panic!("{ctx}: lock probe failed: {err}"),
    };
    #[cfg(unix)]
    let fds_returned = open_fd_count() <= fd_baseline;
    #[cfg(not(unix))]
    let fds_returned = true;
    #[cfg(target_os = "linux")]
    let backing_closed = open_backing_fd_count(backing_path) == backing_baseline;
    #[cfg(not(target_os = "linux"))]
    let backing_closed = true;
    if unlocked && fds_returned && backing_closed {
      released = true;
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  assert!(released, "{ctx}");
  assert_backing_unlocked(probe_file, ctx);
  #[cfg(unix)]
  assert!(open_fd_count() <= fd_baseline, "{ctx}: fd leak");
  #[cfg(target_os = "linux")]
  assert_eq!(
    open_backing_fd_count(backing_path),
    backing_baseline,
    "{ctx}: backing fd leak"
  );
}

#[test]
fn os5_02_loopback_sendfile_bytes_cancel_release_and_reopen_across_rounds() {
  let rt = ok_or_fail(Runtime::new(), "os5_02 test runtime");
  ok_or_fail(
    rt.block_on(Box::pin(async {
      let small_raw: Vec<u8> = (0..SMALL_OBJ_LEN)
        .map(|i| ((i * 13 + 5) & 0xff) as u8)
        .collect();
      let small_lz4: Vec<u8> = (0..SMALL_OBJ_LEN)
        .map(|i| ((i / 32) & 0xff) as u8)
        .collect();
      let big_raw: Vec<u8> = (0..BIG_DIRECT_LEN)
        .map(|i| ((i * 29 + 3) & 0xff) as u8)
        .collect();
      let big_crc = crc32c(&big_raw);
      let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());

      for round in 0..3_u32 {
        let kv = MemKvStore::new();
        let obj = LoopbackDirectStore::new();
        let plane = init_plane(kv.clone()).await;
        let (_tid, _session, ak, sk) = setup_tenant_owner(
          &plane,
          &format!("os502-t{round}"),
          &format!("os502t{round}"),
          b"os502-secret-key-0123456789abcdef",
        )
        .await;
        let creds = (ak.as_str(), sk.as_slice());
        let (addr, host, stop, srv) = start_gateway_with_obj(kv, obj.clone(), None).await;

        assert_eq!(
          send_signed(addr, &host, "PUT", "/os502-bkt", creds, &[], b"")
            .await
            .status,
          200
        );
        assert_eq!(
          send_signed(
            addr,
            &host,
            "PUT",
            "/os502-bkt/direct-96k.bin",
            creds,
            &[("content-type", "application/octet-stream")],
            &small_raw,
          )
          .await
          .status,
          200
        );
        let direct_96k_key = obj.last_put_key(0);

        assert_eq!(
          send_signed(
            addr,
            &host,
            "PUT",
            "/os502-bkt/fallback-lz4.txt",
            creds,
            &[("content-type", "text/plain")],
            &small_lz4,
          )
          .await
          .status,
          200
        );

        assert_eq!(
          send_signed(
            addr,
            &host,
            "PUT",
            "/os502-bkt/fallback-bitrot.bin",
            creds,
            &[("content-type", "application/octet-stream")],
            &small_raw,
          )
          .await
          .status,
          200
        );
        let bitrot_96k_key = obj.last_put_key(2);

        assert_eq!(
          send_signed(
            addr,
            &host,
            "PUT",
            "/os502-bkt/direct-24m.bin",
            creds,
            &[("content-type", "application/octet-stream")],
            &big_raw,
          )
          .await
          .status,
          200
        );
        let direct_24m_key = obj.last_put_key(3);

        let small_path = temp_dir().join(format!(
          "os5_02_small_{}_{}_{}.seg",
          process_id(),
          nanos,
          round
        ));
        let big_path = temp_dir().join(format!(
          "os5_02_big_{}_{}_{}.seg",
          process_id(),
          nanos,
          round
        ));
        let _small_guard = TempFileGuard(small_path.clone());
        let _big_guard = TempFileGuard(big_path.clone());
        {
          let mut f = ok_or_fail(
            OpenOptions::new()
              .create(true)
              .truncate(true)
              .write(true)
              .open(&small_path),
            "create small seg",
          );
          ok_or_fail(f.write_all(&[0xaa; DIRECT_PAD as usize]), "write small pad");
          ok_or_fail(f.write_all(&small_raw), "write small raw");
          ok_or_fail(f.flush(), "flush small seg");
        }
        {
          let mut f = ok_or_fail(
            OpenOptions::new()
              .create(true)
              .truncate(true)
              .write(true)
              .open(&big_path),
            "create big seg",
          );
          ok_or_fail(f.write_all(&[0xbb; DIRECT_PAD as usize]), "write big pad");
          ok_or_fail(f.write_all(&big_raw), "write big raw");
          ok_or_fail(f.flush(), "flush big seg");
        }

        obj.register(DirectSpec {
          key: direct_96k_key,
          path: small_path.clone(),
          offset: DIRECT_PAD,
          len: SMALL_OBJ_LEN as u64,
          bitrot: None,
        });
        obj.register(DirectSpec {
          key: bitrot_96k_key,
          path: small_path.clone(),
          offset: DIRECT_PAD,
          len: SMALL_OBJ_LEN as u64,
          bitrot: Some(BitrotSpanMeta {
            trailer_file_off: DIRECT_PAD + SMALL_OBJ_LEN as u64,
            payload_file_off: DIRECT_PAD,
            obj_size_byte: SMALL_OBJ_LEN as u64,
            block_bytes: 65_536,
            first_blk: 0,
            last_blk: 1,
          }),
        });
        obj.register(DirectSpec {
          key: direct_24m_key,
          path: big_path.clone(),
          offset: DIRECT_PAD,
          len: BIG_DIRECT_LEN as u64,
          bitrot: None,
        });

        let probe_small = ok_or_fail(
          OpenOptions::new().read(true).write(true).open(&small_path),
          "open small lock probe",
        );
        let probe_big = ok_or_fail(
          OpenOptions::new().read(true).write(true).open(&big_path),
          "open big lock probe",
        );

        // 1. Compare real file bytes sent on direct vs fallback (Lz4 + bitrot).
        obj.reset_counters();
        let got_direct = send_signed(
          addr,
          &host,
          "GET",
          "/os502-bkt/direct-96k.bin",
          creds,
          &[],
          b"",
        )
        .await;
        assert_eq!(got_direct.status, 200);
        assert_eq!(got_direct.body, small_raw);
        assert_eq!(obj.direct_clones.get(), 1);
        assert_eq!(obj.direct_file_bytes.get(), SMALL_OBJ_LEN as u64);
        assert_eq!(obj.fallback_stream_bytes.get(), 0);
        wait_backing_unlocked(
          &probe_small,
          "small direct body must release after completion",
        )
        .await;

        let got_lz4 = send_signed(
          addr,
          &host,
          "GET",
          "/os502-bkt/fallback-lz4.txt",
          creds,
          &[],
          b"",
        )
        .await;
        assert_eq!(got_lz4.status, 200);
        assert_eq!(got_lz4.body, small_lz4);

        let got_bitrot = send_signed(
          addr,
          &host,
          "GET",
          "/os502-bkt/fallback-bitrot.bin",
          creds,
          &[],
          b"",
        )
        .await;
        assert_eq!(got_bitrot.status, 200);
        assert_eq!(got_bitrot.body, small_raw);
        assert_eq!(obj.direct_clones.get(), 1);
        assert_eq!(obj.direct_file_bytes.get(), SMALL_OBJ_LEN as u64);
        assert_eq!(obj.fallback_get_bytes.get(), (SMALL_OBJ_LEN * 2) as u64);
        assert_eq!(obj.fallback_stream_bytes.get(), 0);

        // 2. First-send-then-cancel mid-transfer on 24 MiB direct file (> loopback socket buffers).
        // Verify `Body::File` (`std::fs::File`) stays locked & open while stalled, and releases after cancel.
        assert_backing_unlocked(&probe_big, "big file unlocked before stalled GET");
        #[cfg(unix)]
        let fd_baseline = open_fd_count();
        #[cfg(not(unix))]
        let fd_baseline = 0;
        #[cfg(target_os = "linux")]
        let backing_baseline = open_backing_fd_count(&big_path);
        #[cfg(not(target_os = "linux"))]
        let backing_baseline = 0;
        #[cfg(target_os = "linux")]
        assert!(backing_baseline >= 1);

        let mut sock = ok_or_fail(
          TcpStream::connect(current_net_core(), addr).await,
          "connect cancel test",
        );
        let req_head = build_signed_get_head(&host, "/os502-bkt/direct-24m.bin", creds);
        write_all(&mut sock, &req_head).await;
        let mut raw = Vec::new();
        let hdr_end = loop {
          if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
          }
          let (res, buf) = sock.read(vec![0_u8; 16 * 1024]).await;
          let n = ok_or_fail(res, "read cancel head");
          assert!(n > 0);
          raw.extend_from_slice(&buf[..n]);
        };
        let head_str = ok_or_fail(from_utf8(&raw[..hdr_end]), "utf8 cancel head");
        assert!(head_str.starts_with("HTTP/1.1 200"));
        if raw.len() == hdr_end + 4 {
          let (res, buf) = sock.read(vec![0_u8; 4096]).await;
          let n = ok_or_fail(res, "read first body bytes");
          assert!(n > 0);
          raw.extend_from_slice(&buf[..n]);
        }
        assert!(raw.len() > hdr_end + 4);

        // Because the client stops draining at the first chunk, `send_file_exact` / `Body::File`
        // still holds the cloned `std::fs::File` descriptor and its shared flock.
        assert!(
          matches!(probe_big.try_lock(), Err(TryLockError::WouldBlock)),
          "Body::File must remain open and locked while transfer is stalled mid-flight"
        );
        #[cfg(unix)]
        assert!(open_fd_count() > fd_baseline);
        #[cfg(target_os = "linux")]
        assert!(open_backing_fd_count(&big_path) > backing_baseline);

        drop(sock);

        wait_fds_and_backing_released(
          &probe_big,
          &big_path,
          fd_baseline,
          backing_baseline,
          "server leaked Body::File descriptor or flock after cancel",
        )
        .await;

        // 3. Reopen backing file directly and re-GET full 24 MiB object intact.
        let mut disk_reopen = ok_or_fail(File::open(&big_path), "reopen backing seg");
        ok_or_fail(disk_reopen.seek(SeekFrom::Start(DIRECT_PAD)), "seek pad");
        let mut disk_buf = vec![0_u8; BIG_DIRECT_LEN];
        ok_or_fail(disk_reopen.read_exact(&mut disk_buf), "read reopened big");
        assert_eq!(crc32c(&disk_buf), big_crc);
        drop(disk_reopen);

        let full_24m = send_signed(
          addr,
          &host,
          "GET",
          "/os502-bkt/direct-24m.bin",
          creds,
          &[],
          b"",
        )
        .await;
        assert_eq!(full_24m.status, 200);
        assert_eq!(full_24m.body.len(), BIG_DIRECT_LEN);
        assert_eq!(crc32c(&full_24m.body), big_crc);
        assert_eq!(full_24m.body, big_raw);
        wait_fds_and_backing_released(
          &probe_big,
          &big_path,
          fd_baseline,
          backing_baseline,
          "big file must release after full GET",
        )
        .await;

        let missing = send_signed(
          addr,
          &host,
          "GET",
          "/os502-bkt/missing.bin",
          creds,
          &[],
          b"",
        )
        .await;
        assert_s3_err(&missing, 404, "NoSuchKey", "missing object");

        drop((probe_small, probe_big));
        stop.trigger();
        let _ = srv.await;
      }
      Ok::<(), S3Error>(())
    })),
    "os5_02 test runtime",
  );
}
