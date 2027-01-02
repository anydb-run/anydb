//! Asynchronous temporary snapshot spooling backed by static [`SnapSpoolStore`] implementations.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  io::ErrorKind,
  mem::take,
  path::{Path, PathBuf},
  rc::Rc,
};

use hio_exec::{salt::instance_salt, yield_now};
use hio_trait::{FsDriver, IntoPathView, OpenOpt};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{DriverErr, DriverResult},
  store::{map_io, stat_exists, write_all_at},
};

pub(crate) const SNAP_TMP_DIR: &str = "snap_tmp";
pub(crate) const SPOOL_READ_CHUNK_BYTE: usize = 64 * 1024;
const MAX_PENDING_UNLINKS: usize = 256;
const SPOOL_CREATE_RETRY_CAP: usize = 16;

struct PendingUnlinkState {
  queue: VecDeque<PathBuf>,
  active: HashSet<PathBuf>,
  overflowed: bool,
  dropped_cnt: u64,
}

impl PendingUnlinkState {
  fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      active: HashSet::new(),
      overflowed: false,
      dropped_cnt: 0,
    }
  }

  fn push(&mut self, path: PathBuf) {
    self.active.remove(&path);
    while self.queue.len() >= MAX_PENDING_UNLINKS {
      if self.queue.pop_front().is_some() {
        self.overflowed = true;
        self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      }
    }
    self.queue.push_back(path);
  }
}

/// Owns a temporary spool path until it is unlinked or confirmed absent.
///
/// Dropping the guard, including during future cancellation, returns the path
/// to the bounded pending-unlink queue for a later drain.
struct SpoolPathGuard {
  path: Option<PathBuf>,
  pending_unlinks: Rc<RefCell<PendingUnlinkState>>,
}

impl SpoolPathGuard {
  fn new(pending_unlinks: Rc<RefCell<PendingUnlinkState>>, path: PathBuf) -> Self {
    Self {
      path: Some(path),
      pending_unlinks,
    }
  }

  async fn unlink_on<D: FsDriver>(mut self, driver: &D) -> u64 {
    let err = match self.path.as_deref() {
      Some(path) => {
        self.pending_unlinks.borrow_mut().active.remove(path);
        unlink_ignoring_not_found(driver, path).await
      }
      None => return 0,
    };
    if err == 0 {
      self.path = None;
    }
    err
  }
}

impl Drop for SpoolPathGuard {
  fn drop(&mut self) {
    if let Some(path) = self.path.take() {
      self.pending_unlinks.borrow_mut().push(path);
    }
  }
}

/// Chunked streaming reader over a completed temporary snapshot spool.
pub trait SnapSpoolReader: 'static {
  /// Reads the next chunk (bounded to `<= 64 KiB`) into an internal buffer, returning `&[]` on EOF.
  fn next_chunk(&mut self) -> impl Future<Output = DriverResult<&[u8]>>;

  /// Reads the next chunk directly into caller-owned `dst` without extra copies, returning bytes read.
  fn next_chunk_into(&mut self, dst: &mut Vec<u8>) -> impl Future<Output = DriverResult<usize>> {
    async move {
      let chunk = self.next_chunk().await?;
      dst.clear();
      dst.extend_from_slice(chunk);
      Ok(chunk.len())
    }
  }

  /// Closes and unlinks the underlying spool handle, recording cleanup errors in `cleanup_errs`.
  fn finish(self, cleanup_errs: &Cell<u64>) -> impl Future<Output = DriverResult<()>>;
}

/// Static single-core storage strategy for receiver-side oversized snapshot spooling.
pub trait SnapSpoolStore: Clone + 'static {
  /// Open temporary spool handle type.
  type File: 'static;
  /// Bounded chunk reader over a finished temporary spool.
  type Reader: SnapSpoolReader;

  /// Creates a fresh temporary snapshot spool using `total_hint` as an optional size hint.
  fn create_spool(&self, total_hint: usize) -> impl Future<Output = DriverResult<Self::File>>;

  /// Appends `chunk` to `file`.
  fn write_chunk(
    &self,
    file: &mut Self::File,
    chunk: Vec<u8>,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Converts `file` into a bounded chunked streaming reader without loading all bytes into heap.
  fn open_reader(&self, file: Self::File) -> DriverResult<Self::Reader>;

  /// Streams all spooled bytes in bounded chunks to `on_chunk`, then closes and unlinks `file`.
  fn stream_read<F>(
    &self,
    file: Self::File,
    cleanup_errs: &Cell<u64>,
    mut on_chunk: F,
  ) -> impl Future<Output = DriverResult<()>>
  where
    F: FnMut(&[u8]) -> DriverResult<()>,
  {
    async move {
      let mut reader = self.open_reader(file)?;
      let mut read_res = Ok(());
      loop {
        match reader.next_chunk().await {
          Ok([]) => break,
          Ok(chunk) => {
            if let Err(err) = on_chunk(chunk) {
              read_res = Err(err);
              break;
            }
          }
          Err(err) => {
            read_res = Err(err);
            break;
          }
        }
      }
      let before = cleanup_errs.get();
      let close_res = reader.finish(cleanup_errs).await;
      if let Err(err) = read_res {
        if close_res.is_err() && cleanup_errs.get() == before {
          cleanup_errs.set(before.saturating_add(1));
        }
        return Err(err);
      }
      close_res
    }
  }

  /// Aborts and deletes an unfinished spool file, recording any cleanup errors.
  fn cleanup_file(&self, file: Self::File, cleanup_errs: &Cell<u64>) -> impl Future<Output = ()>;

  /// Attempts to unlink temporary files left behind when an in-flight handle was dropped.
  fn drain_pending_unlinks(&self, cleanup_errs: &Cell<u64>) -> impl Future<Output = ()>;
}

/// Filesystem-backed snapshot spool store rooted inside a consensus directory.
pub struct FsSnapSpoolStore<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  next_seq: Rc<Cell<u64>>,
  pending_unlinks: Rc<RefCell<PendingUnlinkState>>,
}

impl<D: FsDriver> Clone for FsSnapSpoolStore<D> {
  fn clone(&self) -> Self {
    Self {
      driver: Rc::clone(&self.driver),
      dir: self.dir.clone(),
      next_seq: Rc::clone(&self.next_seq),
      pending_unlinks: Rc::clone(&self.pending_unlinks),
    }
  }
}

impl<D: FsDriver> FsSnapSpoolStore<D> {
  pub(crate) fn new(driver: Rc<D>, dir: PathBuf) -> Self {
    Self {
      driver,
      dir,
      next_seq: Rc::new(Cell::new(0)),
      pending_unlinks: Rc::new(RefCell::new(PendingUnlinkState::new())),
    }
  }

  /// Test-only hook returning the number of paths awaiting deferred unlink.
  #[cfg(feature = "test-hooks")]
  pub fn pending_unlink_len(&self) -> usize {
    self.pending_unlinks.borrow().queue.len()
  }
}

/// Open temporary filesystem handle for an incoming snapshot stream.
pub struct FsSnapSpoolFile<D: FsDriver> {
  driver: Rc<D>,
  path: Option<SpoolPathGuard>,
  file: Option<D::File>,
  len: u64,
}

impl<D: FsDriver> Drop for FsSnapSpoolFile<D> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      self.driver.file_drop(file);
    }
  }
}

/// Bounded chunked reader streaming from a temporary [`FsSnapSpoolFile`].
pub struct FsSnapSpoolReader<D: FsDriver> {
  driver: Rc<D>,
  path: Option<SpoolPathGuard>,
  file: Option<D::File>,
  chunk: Vec<u8>,
  valid_len: usize,
  off: u64,
  chunks: u32,
}

impl<D: FsDriver> Drop for FsSnapSpoolReader<D> {
  fn drop(&mut self) {
    if let Some(h) = self.file.take() {
      self.driver.file_drop(h);
    }
  }
}

impl<D: FsDriver + 'static> FsSnapSpoolReader<D> {
  async fn read_into_buf(&mut self, dst: &mut Vec<u8>) -> DriverResult<usize> {
    let Some(handle) = self.file.as_ref() else {
      return Err(DriverErr::InvalidState("spool handle closed".into()));
    };
    let mut buf = take(dst);
    buf.clear();
    let (res, returned) = self.driver.file_read_at(handle, buf, self.off).await;
    *dst = returned;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Ok(0);
    }
    self.off = self.off.saturating_add(n as u64);
    self.chunks = self.chunks.wrapping_add(1);
    if self.chunks.is_multiple_of(4) {
      yield_now().await;
    }
    Ok(n)
  }
}

impl<D: FsDriver + 'static> SnapSpoolReader for FsSnapSpoolReader<D> {
  async fn next_chunk(&mut self) -> DriverResult<&[u8]> {
    let mut buf = take(&mut self.chunk);
    let res = self.read_into_buf(&mut buf).await;
    self.chunk = buf;
    let n = res?;
    self.valid_len = n;
    Ok(&self.chunk[..n])
  }

  async fn next_chunk_into(&mut self, dst: &mut Vec<u8>) -> DriverResult<usize> {
    let n = self.read_into_buf(dst).await?;
    dst.truncate(n);
    Ok(n)
  }

  async fn finish(mut self, cleanup_errs: &Cell<u64>) -> DriverResult<()> {
    let mut err_cnt = 0_u64;
    let close_res = match self.file.take() {
      Some(h) => self.driver.file_close(h).await.map_err(map_io),
      None => Ok(()),
    };
    if close_res.is_err() {
      err_cnt = err_cnt.saturating_add(1);
    }
    if let Some(guard) = self.path.take() {
      err_cnt = err_cnt.saturating_add(guard.unlink_on(&*self.driver).await);
    }
    if err_cnt > 0 {
      cleanup_errs.set(cleanup_errs.get().saturating_add(err_cnt));
    }
    close_res
  }
}

/// Closes and unlinks `reader` on a fallback or post-commit cleanup path, ensuring any
/// close or unlink error is counted in `cleanup_errs` without double-counting.
pub(crate) async fn finish_spool_cleanup<R: SnapSpoolReader>(reader: R, cleanup_errs: &Cell<u64>) {
  let before = cleanup_errs.get();
  if reader.finish(cleanup_errs).await.is_err() && cleanup_errs.get() == before {
    cleanup_errs.set(before.saturating_add(1));
  }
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
    let mut unlinked = false;
    for entry in entries {
      if entry.is_file {
        let orphan = snap_tmp_dir.join(entry.name.to_path_buf());
        match driver.fs_unlink(orphan.as_path().into_path_view()).await {
          Ok(()) => unlinked = true,
          Err(err) if err.kind() == ErrorKind::NotFound => {}
          Err(err) => return Err(map_io(err)),
        }
      }
    }
    if unlinked {
      driver
        .fs_sync_dir(snap_tmp_dir.as_path().into_path_view())
        .await
        .map_err(map_io)?;
    }
  }
  Ok(())
}

#[inline]
fn add_cleanup_errs(cleanup_errs: &Cell<u64>, n: u64) {
  if n > 0 {
    cleanup_errs.set(cleanup_errs.get().saturating_add(n));
  }
}

struct OverflowSweepGuard<'a> {
  pending: &'a RefCell<PendingUnlinkState>,
  armed: bool,
}

impl Drop for OverflowSweepGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.pending.borrow_mut().overflowed = true;
    }
  }
}

impl<D: FsDriver + 'static> SnapSpoolStore for FsSnapSpoolStore<D> {
  type File = FsSnapSpoolFile<D>;
  type Reader = FsSnapSpoolReader<D>;

  async fn create_spool(&self, _total_hint: usize) -> DriverResult<Self::File> {
    self
      .driver
      .fs_mkdir_all(self.dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create_new(true);
    let mut attempt = 0_usize;
    loop {
      let seq = self.next_seq.get().wrapping_add(1);
      self.next_seq.set(seq);
      let salt = instance_salt(seq);
      let path = self.dir.join(format!("snap_{salt:x}.tmp"));
      match self
        .driver
        .file_open(path.as_path().into_path_view(), opt)
        .await
      {
        Ok(file) => {
          self
            .pending_unlinks
            .borrow_mut()
            .active
            .insert(path.clone());
          return Ok(FsSnapSpoolFile {
            driver: Rc::clone(&self.driver),
            path: Some(SpoolPathGuard::new(Rc::clone(&self.pending_unlinks), path)),
            file: Some(file),
            len: 0,
          });
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists && attempt < SPOOL_CREATE_RETRY_CAP => {
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(map_io(err)),
      }
    }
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

  fn open_reader(&self, mut file: Self::File) -> DriverResult<Self::Reader> {
    let Some(path) = file.path.take() else {
      return Err(DriverErr::InvalidState("spool path missing".into()));
    };
    let Some(handle) = file.file.take() else {
      return Err(DriverErr::InvalidState("spool handle closed".into()));
    };
    let buf_cap = usize::try_from(file.len)
      .unwrap_or(SPOOL_READ_CHUNK_BYTE)
      .clamp(1, SPOOL_READ_CHUNK_BYTE);
    Ok(FsSnapSpoolReader {
      driver: Rc::clone(&self.driver),
      path: Some(path),
      file: Some(handle),
      chunk: Vec::with_capacity(buf_cap),
      valid_len: 0,
      off: 0,
      chunks: 0,
    })
  }

  async fn cleanup_file(&self, mut file: Self::File, cleanup_errs: &Cell<u64>) {
    let mut err_cnt = 0_u64;
    if let Some(handle) = file.file.take()
      && self.driver.file_close(handle).await.is_err()
    {
      err_cnt = err_cnt.saturating_add(1);
    }
    if let Some(guard) = file.path.take() {
      err_cnt = err_cnt.saturating_add(guard.unlink_on(&*self.driver).await);
    }
    if err_cnt > 0 {
      cleanup_errs.set(cleanup_errs.get().saturating_add(err_cnt));
    }
  }

  async fn drain_pending_unlinks(&self, cleanup_errs: &Cell<u64>) {
    let mut remaining = self.pending_unlinks.borrow().queue.len();
    while remaining > 0 {
      remaining = remaining.saturating_sub(1);
      let Some(path) = self.pending_unlinks.borrow_mut().queue.pop_front() else {
        break;
      };
      let guard = SpoolPathGuard::new(Rc::clone(&self.pending_unlinks), path);
      let err = guard.unlink_on(&*self.driver).await;
      add_cleanup_errs(cleanup_errs, err);
    }
    let (was_overflowed, dropped_cnt) = {
      let mut st = self.pending_unlinks.borrow_mut();
      let ov = st.overflowed;
      let dc = st.dropped_cnt;
      st.overflowed = false;
      st.dropped_cnt = 0;
      (ov, dc)
    };
    add_cleanup_errs(cleanup_errs, dropped_cnt);
    if !was_overflowed {
      return;
    }

    // Re-arm `overflowed` on Drop if the directory sweep fails or is cancelled mid-await.
    let mut sweep_guard = OverflowSweepGuard {
      pending: &self.pending_unlinks,
      armed: true,
    };
    let sweep_dir = match stat_exists(&*self.driver, &self.dir).await {
      Ok(exists) => exists,
      Err(_err) => {
        add_cleanup_errs(cleanup_errs, 1);
        return;
      }
    };
    if !sweep_dir {
      sweep_guard.armed = false;
      return;
    }
    match self
      .driver
      .fs_read_dir(self.dir.as_path().into_path_view())
      .await
    {
      Ok(entries) => {
        let mut unlinked = false;
        let mut sweep_failed = false;
        for entry in entries {
          if !entry.is_file {
            continue;
          }
          let Some(name) = entry.name_str() else {
            continue;
          };
          if !name.starts_with("snap_") || !name.ends_with(".tmp") {
            continue;
          }
          let orphan = self.dir.join(name);
          if self.pending_unlinks.borrow().active.contains(&orphan) {
            continue;
          }
          match self
            .driver
            .fs_unlink(orphan.as_path().into_path_view())
            .await
          {
            Ok(()) => unlinked = true,
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(_err) => {
              add_cleanup_errs(cleanup_errs, 1);
              sweep_failed = true;
            }
          }
        }
        if unlinked
          && self
            .driver
            .fs_sync_dir(self.dir.as_path().into_path_view())
            .await
            .is_err()
        {
          add_cleanup_errs(cleanup_errs, 1);
          sweep_failed = true;
        }
        if !sweep_failed {
          sweep_guard.armed = false;
        }
      }
      Err(err) if err.kind() == ErrorKind::NotFound => {
        sweep_guard.armed = false;
      }
      Err(_err) => {
        add_cleanup_errs(cleanup_errs, 1);
      }
    }
  }
}
