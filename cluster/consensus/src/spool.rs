//! Asynchronous temporary snapshot spooling backed by `hio_trait::FsDriver`.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  io::ErrorKind,
  mem::take,
  path::{Path, PathBuf},
  pin::Pin,
  process,
  rc::Rc,
};

use hio_trait::{FsDriver, IntoPathView, OpenOpt};

use crate::{
  error::{DriverErr, DriverResult},
  store::{map_io, stat_exists, write_all_at},
};

pub(crate) const SNAP_TMP_DIR: &str = "snap_tmp";
const SPOOL_READ_CHUNK_BYTE: usize = 64 * 1024;

thread_local! {
  static SPOOL_SEQ: Cell<u64> = const { Cell::new(0) };
}

type SpoolFut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;
type SpoolBoxHandle = Box<dyn SnapSpoolHandle>;
type SpoolReadOut = DriverResult<(Vec<u8>, u64)>;

pub(crate) trait SnapSpoolHandle {
  fn write_chunk<'a>(&'a mut self, data: Vec<u8>) -> SpoolFut<'a, DriverResult<()>>;

  fn read_all(self: Box<Self>) -> SpoolFut<'static, SpoolReadOut>;

  fn cleanup(self: Box<Self>) -> SpoolFut<'static, u64>;
}

pub(crate) trait SnapSpoolOps {
  fn create_spool(&self) -> SpoolFut<'_, DriverResult<SpoolBoxHandle>>;

  fn drain_pending_unlinks(&self) -> SpoolFut<'_, u64>;
}

/// Opaque handle providing asynchronous temporary snapshot spool storage inside the consensus directory.
#[derive(Clone)]
pub struct SnapSpoolRoot(Rc<dyn SnapSpoolOps>);

impl SnapSpoolRoot {
  pub(crate) fn fs<D: FsDriver + 'static>(driver: Rc<D>, dir: PathBuf) -> Self {
    Self(Rc::new(FsSnapSpoolRoot {
      driver,
      dir,
      pending_unlinks: Rc::new(RefCell::new(Vec::new())),
    }))
  }

  pub(crate) async fn create(&self) -> DriverResult<Box<dyn SnapSpoolHandle>> {
    self.0.create_spool().await
  }

  pub(crate) async fn drain_pending_unlinks(&self) -> u64 {
    self.0.drain_pending_unlinks().await
  }
}

struct FsSnapSpoolRoot<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  pending_unlinks: Rc<RefCell<Vec<PathBuf>>>,
}

struct FsSnapSpoolFile<D: FsDriver> {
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
        let _ = unlink_ignoring_not_found(driver, &orphan).await;
      }
    }
  }
  Ok(())
}

async fn read_spool_all_yielding<D: FsDriver>(
  driver: &D,
  file: &D::File,
) -> DriverResult<Vec<u8>> {
  let stat = driver.file_stat(file).await.map_err(map_io)?;
  let hint = usize::try_from(stat.size).unwrap_or(0);
  let mut out = Vec::with_capacity(hint);
  let mut off = 0_u64;
  let mut chunks = 0_u32;
  loop {
    let (res, chunk) = driver
      .file_read_at(file, Vec::with_capacity(SPOOL_READ_CHUNK_BYTE), off)
      .await;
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

impl<D: FsDriver + 'static> SnapSpoolOps for FsSnapSpoolRoot<D> {
  fn create_spool(
    &self,
  ) -> Pin<Box<dyn Future<Output = DriverResult<Box<dyn SnapSpoolHandle>>> + '_>> {
    Box::pin(async move {
      self
        .driver
        .fs_mkdir_all(self.dir.as_path().into_path_view())
        .await
        .map_err(map_io)?;
      let seq = SPOOL_SEQ.with(|c| {
        let next = c.get().wrapping_add(1);
        c.set(next);
        next
      });
      let path = self
        .dir
        .join(format!("snap_{}_{}.tmp", process::id(), seq));
      let opt = OpenOpt::new()
        .with_read(true)
        .with_write(true)
        .with_create_new(true);
      let file = self
        .driver
        .file_open(path.as_path().into_path_view(), opt)
        .await
        .map_err(map_io)?;
      let handle: Box<dyn SnapSpoolHandle> = Box::new(FsSnapSpoolFile {
        driver: Rc::clone(&self.driver),
        path,
        file: Some(file),
        len: 0,
        pending_unlinks: Rc::clone(&self.pending_unlinks),
      });
      Ok(handle)
    })
  }

  fn drain_pending_unlinks(&self) -> Pin<Box<dyn Future<Output = u64> + '_>> {
    Box::pin(async move {
      let paths = take(&mut *self.pending_unlinks.borrow_mut());
      let mut err_cnt = 0_u64;
      for p in paths {
        err_cnt = err_cnt.saturating_add(unlink_ignoring_not_found(&*self.driver, &p).await);
      }
      err_cnt
    })
  }
}

impl<D: FsDriver + 'static> SnapSpoolHandle for FsSnapSpoolFile<D> {
  fn write_chunk<'a>(
    &'a mut self,
    data: Vec<u8>,
  ) -> Pin<Box<dyn Future<Output = DriverResult<()>> + 'a>> {
    Box::pin(async move {
      let chunk_len = data.len() as u64;
      let Some(file) = self.file.as_ref() else {
        return Err(DriverErr::InvalidState("spool handle closed".into()));
      };
      write_all_at(&*self.driver, file, data, self.len).await?;
      self.len = self.len.saturating_add(chunk_len);
      Ok(())
    })
  }

  fn read_all(mut self: Box<Self>) -> SpoolFut<'static, SpoolReadOut> {
    Box::pin(async move {
      let Some(file) = self.file.take() else {
        return Err(DriverErr::InvalidState("spool handle closed".into()));
      };
      let read_res = read_spool_all_yielding(&*self.driver, &file).await;
      let close_res = self.driver.file_close(file).await.map_err(map_io);
      let cleanup_err = unlink_ignoring_not_found(&*self.driver, &self.path).await;
      let bytes = read_res?;
      close_res?;
      Ok((bytes, cleanup_err))
    })
  }

  fn cleanup(mut self: Box<Self>) -> Pin<Box<dyn Future<Output = u64>>> {
    Box::pin(async move {
      let mut err_cnt = 0_u64;
      if let Some(file) = self.file.take()
        && self.driver.file_close(file).await.is_err()
      {
        err_cnt = err_cnt.saturating_add(1);
      }
      err_cnt.saturating_add(unlink_ignoring_not_found(&*self.driver, &self.path).await)
    })
  }
}
