//! Unit tests for `FileReloader`:
//! 1. Zero disk reads when `(mtime_ns, ino, size)` fingerprint is unchanged.
//! 2. Invalid content across 5 consecutive rounds emits only 1 warning and keeps LKG.
//! 3. Files exceeding `max_bytes` (via stat or streaming read) are explicitly rejected.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  future::Future,
  path::Path,
  rc::Rc,
  str::from_utf8,
  time::Duration,
};

use hio_fs::{FileReloader, ReloadErr, ReloadOutcome, create_dir_all, write, write_atomic};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_test_support::block_on_steps;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, DriverCfg, ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut,
  IoDriver, IoResult, OpenOpt as DriverOpenOpt, PathView, SyncMode,
};

const MOCK_ROOT: &str = "/w";

/// Staging chunk size the reloader must allocate once per loaded file.
const CHUNK_BYTES: usize = 64 * 1024;

/// Metadata fingerprint distinct from any timestamp the mock clock produces.
const TEARED_MTIME_NS: i64 = i64::MAX;

thread_local! {
  /// Whether the running thread counts chunk-sized allocations.
  static CHUNK_CNT_ARMED: Cell<bool> = const { Cell::new(false) };
  /// Chunk-sized allocations observed while armed.
  static CHUNK_ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

struct ChunkCountAlloc;

impl ChunkCountAlloc {
  #[inline]
  fn note(size: usize) {
    if size != CHUNK_BYTES {
      return;
    }
    CHUNK_CNT_ARMED.with(|armed| {
      if armed.get() {
        CHUNK_ALLOC_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
      }
    });
  }
}

// SAFETY: every method forwards to `System` with the caller's layout unchanged.
unsafe impl GlobalAlloc for ChunkCountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    Self::note(layout.size());
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    Self::note(layout.size());
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    Self::note(new_size);
    // SAFETY: the caller upholds the `GlobalAlloc::realloc` contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.dealloc(ptr, layout) };
  }
}

#[global_allocator]
static GLOBAL_ALLOC: ChunkCountAlloc = ChunkCountAlloc;

fn count_chunk_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
  CHUNK_ALLOC_CNT.with(|cnt| cnt.set(0));
  CHUNK_CNT_ARMED.with(|armed| armed.set(true));
  let out = f();
  CHUNK_CNT_ARMED.with(|armed| armed.set(false));
  (out, CHUNK_ALLOC_CNT.with(Cell::get))
}

fn new_driver() -> (Rc<MockDriver>, MockWake) {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("create mock driver");
  block_on_mock(&driver, create_dir_all(&*driver, MOCK_ROOT)).expect("create mock root");
  (driver, wake)
}

fn block_on_mock<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  block_on_steps(fut, || {
    let _ = driver.tick();
  })
}

struct CountingFsDriver {
  inner: Rc<MockDriver>,
  stat_cnt: Cell<u64>,
  open_cnt: Cell<u64>,
  read_cnt: Cell<u64>,
  override_stat_size: Cell<Option<u64>>,
  override_mtime_ns: Cell<Option<i64>>,
  /// Read ordinal after which the next stat reports a replaced file.
  tear_after_reads: Cell<Option<u64>>,
  /// When set, a read completion lies about one extra byte over the buffer.
  lie_read_len: Cell<bool>,
}

impl CountingFsDriver {
  fn new(inner: Rc<MockDriver>) -> Self {
    Self {
      inner,
      stat_cnt: Cell::new(0),
      open_cnt: Cell::new(0),
      read_cnt: Cell::new(0),
      override_stat_size: Cell::new(None),
      override_mtime_ns: Cell::new(None),
      tear_after_reads: Cell::new(None),
      lie_read_len: Cell::new(false),
    }
  }

  fn reset_counters(&self) {
    self.stat_cnt.set(0);
    self.open_cnt.set(0);
    self.read_cnt.set(0);
  }

  /// Applies the per-test metadata overrides to a stat result.
  fn apply_overrides(&self, st: &mut FileStat) {
    if let Some(sz) = self.override_stat_size.get() {
      st.size = sz;
    }
    if let Some(mt) = self.override_mtime_ns.get() {
      st.mtime_ns = mt;
    }
  }
}

impl IoDriver for CountingFsDriver {
  type Wake = MockWake;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for CountingFsDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.open_cnt.set(self.open_cnt.get().saturating_add(1));
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let seen = self.read_cnt.get().saturating_add(1);
    self.read_cnt.set(seen);
    let (res, back) = self.inner.file_read_at(file, buf, off).await;
    if self.tear_after_reads.get() == Some(seen) {
      // Mid-read replacement: the post-read stat must no longer match.
      self.override_mtime_ns.set(Some(TEARED_MTIME_NS));
    }
    let res = match res {
      Ok(n) if self.lie_read_len.get() => Ok(n.saturating_add(1)),
      other => other,
    };
    (res, back)
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise(&self, file: &MockFile, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat(&self, file: &MockFile) -> IoResult<FileStat> {
    let mut st = self.inner.file_stat(file).await?;
    self.apply_overrides(&mut st);
    Ok(st)
  }

  async fn file_close(&self, file: MockFile) -> IoResult<()> {
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: MockFile) {
    self.inner.file_drop(file);
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    self.stat_cnt.set(self.stat_cnt.get().saturating_add(1));
    let mut st = self.inner.fs_stat(path).await?;
    self.apply_overrides(&mut st);
    Ok(st)
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir(path).await
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir_all(path).await
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_unlink(path).await
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rmdir(path).await
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

fn parse_valid_cfg(bytes: &[u8]) -> Result<String, &'static str> {
  let text = from_utf8(bytes).map_err(|_| "non-utf8")?;
  if text.starts_with("valid:") {
    Ok(text.to_owned())
  } else {
    Err("invalid prefix")
  }
}

#[test]
fn unchanged_fingerprint_performs_zero_disk_reads() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/cfg.nt");
  block_on_mock(&mock, write(&mock, path, b"valid:v1")).expect("seed file");

  let mut reloader = FileReloader::new(4096);
  let first = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect("initial load must succeed");
  assert!(matches!(first, ReloadOutcome::Reloaded(v) if v == "valid:v1"));
  assert_eq!(drv.open_cnt.get(), 1);
  assert!(drv.read_cnt.get() >= 1);

  drv.reset_counters();
  for _ in 0..5 {
    let outcome = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
      .expect("unchanged poll must succeed");
    assert!(matches!(outcome, ReloadOutcome::Unchanged));
  }
  assert_eq!(drv.stat_cnt.get(), 5);
  assert_eq!(drv.open_cnt.get(), 0, "unchanged stat must not open file");
  assert_eq!(drv.read_cnt.get(), 0, "unchanged stat must not read file");
  assert_eq!(reloader.lkg().map(String::as_str), Some("valid:v1"));
}

#[test]
fn invalid_content_for_five_rounds_warns_once_and_preserves_lkg() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/hot.nt");
  block_on_mock(&mock, write(&mock, path, b"valid:v1")).expect("seed v1");

  let mut reloader = FileReloader::new(4096);
  assert!(matches!(
    block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg)).expect("load v1"),
    ReloadOutcome::Reloaded(v) if v == "valid:v1"
  ));

  // Atomic rewrite with invalid payload (new inode) must warn once and preserve v1 LKG.
  block_on_mock(&mock, write_atomic(&mock, path, b"corrupt:payload")).expect("write corrupt");
  let mut warn_cnt = 0_u32;
  for round in 0..5 {
    if round == 3 {
      // Even if metadata changes via another atomic write with the exact same invalid bytes,
      // the cached content digest must continue suppressing duplicate warnings.
      block_on_mock(&mock, write_atomic(&mock, path, b"corrupt:payload"))
        .expect("rewrite identical corrupt");
    }
    let outcome = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
      .expect("invalid parse stays non-fatal I/O outcome");
    match outcome {
      ReloadOutcome::Rejected {
        err,
        first_for_digest,
      } => {
        if first_for_digest {
          warn_cnt += 1;
          assert!(err.is_some());
        }
      }
      other => panic!("round {round} expected Rejected, got {other:?}"),
    }
    assert_eq!(reloader.lkg().map(String::as_str), Some("valid:v1"));
  }
  assert_eq!(warn_cnt, 1, "5 invalid rounds must produce exactly 1 warn");

  // Recover with v2, then write corrupt again: fresh failure must warn once more.
  block_on_mock(&mock, write_atomic(&mock, path, b"valid:v2")).expect("write v2");
  assert!(matches!(
    block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg)).expect("load v2"),
    ReloadOutcome::Reloaded(v) if v == "valid:v2"
  ));
  assert_eq!(reloader.lkg().map(String::as_str), Some("valid:v2"));

  block_on_mock(&mock, write_atomic(&mock, path, b"corrupt:payload")).expect("re-corrupt");
  assert!(matches!(
    block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg)).expect("reject"),
    ReloadOutcome::Rejected {
      first_for_digest: true,
      err: Some(_)
    }
  ));
  assert_eq!(reloader.lkg().map(String::as_str), Some("valid:v2"));
}

#[test]
fn oversize_file_is_explicitly_rejected_without_oom_or_lkg_loss() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/limit.nt");
  block_on_mock(&mock, write(&mock, path, b"valid:ok")).expect("seed valid");

  let mut reloader = FileReloader::new(32);
  assert!(matches!(
    block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg)).expect("load valid"),
    ReloadOutcome::Reloaded(v) if v == "valid:ok"
  ));

  // Case A: stat size exceeds max_bytes -> explicit refusal with zero open/read calls.
  drv.reset_counters();
  let huge = vec![b'x'; 64];
  block_on_mock(&mock, write_atomic(&mock, path, &huge)).expect("write oversize");
  let err = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect_err("stat > max_bytes must fail explicitly");
  assert!(matches!(
    err,
    ReloadErr::TooLarge {
      size: 64,
      max_bytes: 32
    }
  ));
  assert_eq!(
    drv.open_cnt.get(),
    0,
    "oversize stat must refuse before open"
  );
  assert_eq!(
    drv.read_cnt.get(),
    0,
    "oversize stat must refuse before read"
  );
  assert_eq!(reloader.lkg().map(String::as_str), Some("valid:ok"));

  // Case B: lying stat (reports 8 bytes) while file actually holds 64 bytes -> stream read aborts.
  drv.override_stat_size.set(Some(8));
  let stream_err = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect_err("stream > max_bytes must fail explicitly even when stat lies");
  assert!(matches!(
    stream_err,
    ReloadErr::TooLarge { max_bytes: 32, .. }
  ));
  assert_eq!(reloader.lkg().map(String::as_str), Some("valid:ok"));
}

#[test]
fn large_file_load_allocates_one_chunk_buffer() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/large.nt");
  const LARGE_LEN: usize = 600 * 1024;
  let mut payload = vec![b'x'; LARGE_LEN];
  payload[..6].copy_from_slice(b"valid:");
  block_on_mock(&mock, write(&mock, path, &payload)).expect("seed large file");

  let mut reloader = FileReloader::new(1024 * 1024);
  let (result, chunk_allocs) =
    count_chunk_allocs(|| block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg)));
  let outcome = result.expect("large load must succeed");
  assert!(matches!(outcome, ReloadOutcome::Reloaded(v) if v.len() == LARGE_LEN));
  assert_eq!(
    chunk_allocs, 1,
    "a multi-chunk load must allocate its staging chunk exactly once"
  );
}

#[test]
fn torn_replacement_mid_read_is_rejected_and_keeps_lkg() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/torn.nt");
  const TORN_LEN: usize = 600 * 1024;
  let mut v1 = vec![b'a'; TORN_LEN];
  v1[..6].copy_from_slice(b"valid:");
  block_on_mock(&mock, write(&mock, path, &v1)).expect("seed torn v1");

  let mut reloader = FileReloader::new(1024 * 1024);
  let first = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect("initial large load must succeed");
  assert!(matches!(first, ReloadOutcome::Reloaded(_)));
  let loaded_fp = reloader
    .loaded_fingerprints()
    .expect("fingerprints recorded")[0];
  assert_eq!(reloader.lkg().map(String::len), Some(TORN_LEN));

  let mut v2 = vec![b'b'; TORN_LEN];
  v2[..6].copy_from_slice(b"valid:");
  block_on_mock(&mock, write_atomic(&mock, path, &v2)).expect("publish v2");
  drv.reset_counters();
  drv.tear_after_reads.set(Some(1));

  let err = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect_err("torn read must be rejected");
  assert!(
    matches!(err, ReloadErr::Io(e) if e.kind() == ErrorKind::InvalidData),
    "torn read must report invalid data"
  );
  assert_eq!(
    reloader.loaded_fingerprints().expect("fingerprints")[0],
    loaded_fp,
    "torn content must not enter loaded_fps"
  );
  assert_eq!(
    reloader.lkg().map(|text| text.as_bytes()[TORN_LEN - 1]),
    Some(b'a'),
    "torn content must not replace the LKG payload"
  );

  drv.tear_after_reads.set(None);
  drv.override_mtime_ns.set(None);
  let clean = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect("clean reload after a cleared tear must succeed");
  assert!(matches!(clean, ReloadOutcome::Reloaded(_)));
  assert_eq!(
    reloader.lkg().map(|text| text.as_bytes()[TORN_LEN - 1]),
    Some(b'b')
  );
}

#[test]
fn completion_len_beyond_buffer_is_an_explicit_error() {
  let (mock, _wake) = new_driver();
  let drv = Rc::new(CountingFsDriver::new(Rc::clone(&mock)));
  let path = Path::new("/w/len.nt");
  block_on_mock(&mock, write(&mock, path, b"valid:v1")).expect("seed valid");

  let mut reloader = FileReloader::new(4096);
  drv.lie_read_len.set(true);
  let err = block_on_mock(&mock, reloader.reload(&drv, path, parse_valid_cfg))
    .expect_err("a completion beyond the buffer must fail explicitly");
  assert!(
    matches!(err, ReloadErr::Io(e) if e.kind() == ErrorKind::InvalidData),
    "an impossible completion length must report invalid data"
  );
  assert!(reloader.loaded_fingerprints().is_none());
  assert!(reloader.lkg().is_none());
}
