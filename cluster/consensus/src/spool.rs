//! Asynchronous temporary snapshot spooling backed by static [`SnapSpoolStore`] implementations.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  hash::BuildHasher,
  io::ErrorKind,
  mem::take,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
  time::{SystemTime, UNIX_EPOCH},
};

use hio_trait::{FsDriver, IntoPathView, OpenOpt};
use ihash::IBuildHasher;

use crate::{
  error::{DriverErr, DriverResult},
  store::{map_io, stat_exists, write_all_at},
};

pub(crate) const SNAP_TMP_DIR: &str = "snap_tmp";
const SPOOL_READ_CHUNK_BYTE: usize = 64 * 1024;

struct SpoolThreadSalt {
  salt: u64,
  seq: Cell<u64>,
}

thread_local! {
  static SPOOL_THREAD: SpoolThreadSalt = SpoolThreadSalt {
    salt: compute_thread_salt(),
    seq: Cell::new(0),
  };
}

fn compute_thread_salt() -> u64 {
  let tid = thread::current().id();
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |d| d.as_nanos());
  IBuildHasher::default().hash_one((process::id(), tid, nanos))
}

/// Static single-core storage strategy for receiver-side oversized snapshot spooling.
pub trait SnapSpoolStore: Clone + 'static {
  /// Open temporary spool handle type.
  type File: 'static;

  /// Creates a fresh temporary snapshot spool using `total_hint` as an optional size hint.
  fn create_spool(&self, total_hint: usize) -> impl Future<Output = DriverResult<Self::File>>;

  /// Appends `chunk` to `file`.
  fn write_chunk(
    &self,
    file: &mut Self::File,
    chunk: Vec<u8>,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Reads all spooled bytes from `file`, closes and unlinks it, and records cleanup errors.
  fn finish_read(
    &self,
    file: Self::File,
    cleanup_errs: &Cell<u64>,
  ) -> impl Future<Output = DriverResult<Vec<u8>>>;

  /// Aborts and deletes an unfinished spool file, recording any cleanup errors.
  fn cleanup_file(&self, file: Self::File, cleanup_errs: &Cell<u64>) -> impl Future<Output = ()>;

  /// Attempts to unlink temporary files left behind when an in-flight handle was dropped.
  fn drain_pending_unlinks(&self, cleanup_errs: &Cell<u64>) -> impl Future<Output = ()>;
}

/// Filesystem-backed snapshot spool store rooted inside a consensus directory.
pub struct FsSnapSpoolStore<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  pending_unlinks: Rc<RefCell<Vec<PathBuf>>>,
}

impl<D: FsDriver> Clone for FsSnapSpoolStore<D> {
  fn clone(&self) -> Self {
    Self {
      driver: Rc::clone(&self.driver),
      dir: self.dir.clone(),
      pending_unlinks: Rc::clone(&self.pending_unlinks),
    }
  }
}

impl<D: FsDriver> FsSnapSpoolStore<D> {
  pub(crate) fn new(driver: Rc<D>, dir: PathBuf) -> Self {
    Self {
      driver,
      dir,
      pending_unlinks: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

/// Open temporary filesystem handle for an incoming snapshot stream.
pub struct FsSnapSpoolFile<D: FsDriver> {
  driver: Rc<D>,
  path: PathBuf,
  file: Option<D::File>,
  len: u64,
  pending_unlinks: Rc<RefCell<Vec<PathBuf>>>,
}

impl<D: FsDriver> Drop for FsSnapSpoolFile<D> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      self.driver.file_drop(file);
      self.pending_unlinks.borrow_mut().push(self.path.clone());
    }
  }
}

/// In-memory snapshot spool store used by volatile test logs.
#[derive(Clone, Default)]
pub struct MemSnapSpoolStore;

/// In-memory temporary snapshot buffer handle.
pub struct MemSnapSpoolFile(Vec<u8>);

impl SnapSpoolStore for MemSnapSpoolStore {
  type File = MemSnapSpoolFile;

  async fn create_spool(&self, total_hint: usize) -> DriverResult<Self::File> {
    Ok(MemSnapSpoolFile(Vec::with_capacity(
      total_hint.min(SPOOL_READ_CHUNK_BYTE),
    )))
  }

  async fn write_chunk(&self, file: &mut Self::File, chunk: Vec<u8>) -> DriverResult<()> {
    file.0.extend_from_slice(&chunk);
    Ok(())
  }

  async fn finish_read(
    &self,
    file: Self::File,
    _cleanup_errs: &Cell<u64>,
  ) -> DriverResult<Vec<u8>> {
    Ok(file.0)
  }

  async fn cleanup_file(&self, _file: Self::File, _cleanup_errs: &Cell<u64>) {}

  async fn drain_pending_unlinks(&self, _cleanup_errs: &Cell<u64>) {}
}

pub(crate) async fn unlink_ignoring_not_found<D: FsDriver>(driver: &D, path: &Path) -> u64 {
  match driver.fs_unlink(path.into_path_view()).await {
    Ok(()) => 0,
    Err(err) if err.kind() == ErrorKind::NotFound => 0,
    Err(_) => 1,
  }
}

pub(crate) async fn cleanup_snap_tmp_dir<D: FsDriver>(driver: &D, dir: &Path) -> DriverResult<()> {
  let snap_tmp_dir = dir.join(SNAP_TMP_DIR);
  if stat_exists(driver, &snap_tmp_dir).await? {
    let entries = driver
      .fs_read_dir(snap_tmp_dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;
    for entry in entries {
      if entry.is_file {
        let orphan = snap_tmp_dir.join(entry.name.to_path_buf());
        match driver.fs_unlink(orphan.as_path().into_path_view()).await {
          Ok(()) => {}
          Err(err) if err.kind() == ErrorKind::NotFound => {}
          Err(err) => return Err(map_io(err)),
        }
      }
    }
  }
  Ok(())
}

async fn read_spool_all_yielding<D: FsDriver>(driver: &D, file: &D::File) -> DriverResult<Vec<u8>> {
  let stat = driver.file_stat(file).await.map_err(map_io)?;
  let hint = usize::try_from(stat.size).map_err(|_| DriverErr::SnapshotBudgetExceeded)?;
  let mut out = Vec::with_capacity(hint);
  let mut chunk = Vec::with_capacity(SPOOL_READ_CHUNK_BYTE);
  let mut off = 0_u64;
  let mut chunks = 0_u32;
  loop {
    chunk.clear();
    let (res, returned) = driver.file_read_at(file, chunk, off).await;
    chunk = returned;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Ok(out);
    }
    out.extend_from_slice(&chunk[..n]);
    off = off.saturating_add(n as u64);
    chunks = chunks.wrapping_add(1);
    if chunks.is_multiple_of(4) {
      hio::yield_now().await;
    }
  }
}

impl<D: FsDriver + 'static> SnapSpoolStore for FsSnapSpoolStore<D> {
  type File = FsSnapSpoolFile<D>;

  async fn create_spool(&self, _total_hint: usize) -> DriverResult<Self::File> {
    self
      .driver
      .fs_mkdir_all(self.dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;
    let (salt, seq) = SPOOL_THREAD.with(|st| {
      let next = st.seq.get().wrapping_add(1);
      st.seq.set(next);
      (st.salt, next)
    });
    let path = self
      .dir
      .join(format!("snap_{}_{salt:016x}_{seq}.tmp", process::id()));
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create_new(true);
    let file = self
      .driver
      .file_open(path.as_path().into_path_view(), opt)
      .await
      .map_err(map_io)?;
    Ok(FsSnapSpoolFile {
      driver: Rc::clone(&self.driver),
      path,
      file: Some(file),
      len: 0,
      pending_unlinks: Rc::clone(&self.pending_unlinks),
    })
  }

  async fn write_chunk(&self, file: &mut Self::File, chunk: Vec<u8>) -> DriverResult<()> {
    let chunk_len = chunk.len() as u64;
    let Some(handle) = file.file.as_ref() else {
      return Err(DriverErr::InvalidState("spool handle closed".into()));
    };
    write_all_at(&*self.driver, handle, chunk, file.len).await?;
    file.len = file.len.saturating_add(chunk_len);
    Ok(())
  }

  async fn finish_read(
    &self,
    mut file: Self::File,
    cleanup_errs: &Cell<u64>,
  ) -> DriverResult<Vec<u8>> {
    let Some(handle) = file.file.take() else {
      return Err(DriverErr::InvalidState("spool handle closed".into()));
    };
    struct SpoolReadGuard<'a, D: FsDriver> {
      driver: &'a D,
      handle: Option<D::File>,
      path: Option<PathBuf>,
      pending_unlinks: &'a RefCell<Vec<PathBuf>>,
    }
    impl<D: FsDriver> Drop for SpoolReadGuard<'_, D> {
      fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
          self.driver.file_drop(h);
        }
        if let Some(p) = self.path.take() {
          self.pending_unlinks.borrow_mut().push(p);
        }
      }
    }
    let mut guard = SpoolReadGuard {
      driver: &*self.driver,
      handle: Some(handle),
      path: Some(file.path.clone()),
      pending_unlinks: &self.pending_unlinks,
    };
    let read_res = match guard.handle.as_ref() {
      Some(h) => read_spool_all_yielding(&*self.driver, h).await,
      None => Err(DriverErr::InvalidState("spool handle closed".into())),
    };
    let close_res = match guard.handle.take() {
      Some(h) => self.driver.file_close(h).await.map_err(map_io),
      None => Ok(()),
    };
    let unlink_err = match guard.path.take() {
      Some(p) => unlink_ignoring_not_found(&*self.driver, &p).await,
      None => 0,
    };
    let close_cleanup_err = u64::from(read_res.is_err() && close_res.is_err());
    let total_cleanup_errs = unlink_err.saturating_add(close_cleanup_err);
    if total_cleanup_errs > 0 {
      cleanup_errs.set(cleanup_errs.get().saturating_add(total_cleanup_errs));
    }
    let bytes = read_res?;
    close_res?;
    Ok(bytes)
  }

  async fn cleanup_file(&self, mut file: Self::File, cleanup_errs: &Cell<u64>) {
    let mut err_cnt = 0_u64;
    if let Some(handle) = file.file.take()
      && self.driver.file_close(handle).await.is_err()
    {
      err_cnt = err_cnt.saturating_add(1);
    }
    err_cnt = err_cnt.saturating_add(unlink_ignoring_not_found(&*self.driver, &file.path).await);
    if err_cnt > 0 {
      cleanup_errs.set(cleanup_errs.get().saturating_add(err_cnt));
    }
  }

  async fn drain_pending_unlinks(&self, cleanup_errs: &Cell<u64>) {
    let paths = take(&mut *self.pending_unlinks.borrow_mut());
    let mut err_cnt = 0_u64;
    for p in paths {
      err_cnt = err_cnt.saturating_add(unlink_ignoring_not_found(&*self.driver, &p).await);
    }
    if err_cnt > 0 {
      cleanup_errs.set(cleanup_errs.get().saturating_add(err_cnt));
    }
  }
}

const fn build_crc32_table() -> [u32; 256] {
  let mut t = [0_u32; 256];
  let mut i = 0_usize;
  while i < 256 {
    let mut c = i as u32;
    let mut j = 0;
    while j < 8 {
      c = if (c & 1) != 0 {
        0xEDB8_8320 ^ (c >> 1)
      } else {
        c >> 1
      };
      j += 1;
    }
    t[i] = c;
    i += 1;
  }
  t
}

const CRC32_TABLE: [u32; 256] = build_crc32_table();

/// Incremental IEEE CRC32 accumulator avoiding full-snapshot heap reads on mismatch.
pub(crate) struct Crc32Stream(u32);

impl Crc32Stream {
  pub(crate) const fn new() -> Self {
    Self(!0)
  }

  pub(crate) fn update(&mut self, bytes: &[u8]) {
    let mut c = self.0;
    for &b in bytes {
      c = CRC32_TABLE[((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8);
    }
    self.0 = c;
  }

  pub(crate) const fn finalize(&self) -> u32 {
    !self.0
  }
}
