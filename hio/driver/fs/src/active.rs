//! Thread-local active driver binding for hosted file operations.
//!
//! The runtime facade installs its platform driver here for the duration of a
//! run, so downstream crates that depend on this layer directly can open files
//! without naming the concrete driver type.

use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::{
  any::Any,
  cell::{Cell, RefCell, UnsafeCell},
  future::Future,
  pin::Pin,
};
use std::{ffi::OsString, path::PathBuf, thread_local};

use hio_trait::{BufResult, ErrorKind, FileStat, FsDriver, IoError, IoResult};

use crate::{
  File, OpenOpt, create_dir_all, list_file_li, metadata, remove_file, remove_file_if_exists,
  rename, sync_dir,
};

/// Boxed future returned by the active-driver file contract.
pub type ActiveFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Options accepted by [`ActiveDriver::open`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ActiveOpenOpt {
  /// Grant read access.
  pub read: bool,
  /// Grant write access.
  pub write: bool,
  /// Create a missing file.
  pub create: bool,
  /// Truncate an existing file.
  pub truncate: bool,
}

/// Erased file-system driver bound to the active runtime of one core.
pub trait ActiveDriver {
  /// Opens `path` with `opt` and returns an erased file handle.
  fn open(
    &self,
    path: PathBuf,
    opt: ActiveOpenOpt,
  ) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>>;

  /// Creates a new private scratch file with read and write access.
  ///
  /// The file is created exclusively with `0o600` permission bits, so a
  /// colliding name fails with `AlreadyExists` instead of reusing another
  /// instance's file.
  fn create_scratch(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>>;

  /// Removes `path`.
  fn remove_file(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>>;

  /// Removes `path`, treating `NotFound` as `Ok(())`.
  fn remove_file_if_exists(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let _ = path;
    Box::pin(async { Err(IoError::new(ErrorKind::Unsupported)) })
  }

  /// Renames `from` to `to`.
  fn rename(&self, from: PathBuf, to: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let _ = (from, to);
    Box::pin(async { Err(IoError::new(ErrorKind::Unsupported)) })
  }

  /// Flushes directory metadata of `path`.
  fn sync_dir(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let _ = path;
    Box::pin(async { Err(IoError::new(ErrorKind::Unsupported)) })
  }

  /// Creates `path` and any missing parent directories.
  fn create_dir_all(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>>;

  /// Lists names of regular files directly inside `path`.
  fn list_file_li(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Vec<OsString>>>;

  /// Returns metadata of `path`.
  fn metadata(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<FileStat>>;

  /// Returns the underlying concrete driver handle as `Rc<dyn Any>` when
  /// backed by [`bind_active_driver`].
  fn driver_any(&self) -> Option<Rc<dyn Any>> {
    None
  }
}

/// Erased open file handle owned by an [`ActiveDriver`].
pub trait ActiveFile {
  /// Reads the whole file from `off`.
  fn read_to_end(&self, off: u64, prealloc_max: u64) -> ActiveFuture<'_, IoResult<Vec<u8>>>;

  /// Fills `buf` from `off`.
  fn read_exact_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>>;

  /// Writes the whole initialized prefix of `buf` at `off`.
  fn write_all_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>>;

  /// Flushes file content without promising metadata reached the device.
  fn sync_data(&self) -> ActiveFuture<'_, IoResult<()>>;

  /// Truncates or extends the file to `len` bytes.
  fn set_len(&self, len: u64) -> ActiveFuture<'_, IoResult<()>>;

  /// Closes the handle asynchronously.
  fn close(&self) -> ActiveFuture<'_, IoResult<()>>;
}

struct DriverRef<D: FsDriver> {
  driver: Rc<D>,
}

struct FileRef<D: FsDriver> {
  file: UnsafeCell<Option<File<D>>>,
  active_cnt: Cell<usize>,
}

struct ActiveGuard<'a> {
  cnt: &'a Cell<usize>,
}

impl<'a> ActiveGuard<'a> {
  #[inline]
  fn enter(cnt: &'a Cell<usize>) -> Self {
    cnt.set(cnt.get() + 1);
    Self { cnt }
  }
}

impl Drop for ActiveGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.cnt.set(self.cnt.get() - 1);
  }
}

impl<D: FsDriver> FileRef<D> {
  #[inline]
  fn new(file: File<D>) -> Self {
    Self {
      file: UnsafeCell::new(Some(file)),
      active_cnt: Cell::new(0),
    }
  }

  #[inline]
  fn acquire(&self) -> (ActiveGuard<'_>, Option<&File<D>>) {
    let guard = ActiveGuard::enter(&self.active_cnt);
    // SAFETY: `FileRef` is single-core (`!Sync`) and `close` only creates `&mut`
    // to `self.file` when `active_cnt == 0`, so no mutable reference can exist
    // while `guard` stays alive.
    let file = unsafe { (*self.file.get()).as_ref() };
    (guard, file)
  }
}

impl<D: FsDriver + 'static> ActiveDriver for DriverRef<D> {
  fn open(
    &self,
    path: PathBuf,
    opt: ActiveOpenOpt,
  ) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move {
      let file = OpenOpt::new(driver)
        .read(opt.read)
        .write(opt.write)
        .create(opt.create)
        .truncate(opt.truncate)
        .open(path)
        .await?;
      let file: Rc<dyn ActiveFile> = Rc::new(FileRef::new(file));
      Ok(file)
    })
  }

  fn remove_file(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { remove_file(&*driver, path).await })
  }

  fn remove_file_if_exists(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { remove_file_if_exists(&*driver, path).await })
  }

  fn rename(&self, from: PathBuf, to: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { rename(&*driver, from, to).await })
  }

  fn sync_dir(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { sync_dir(&*driver, path).await })
  }

  fn create_scratch(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Rc<dyn ActiveFile>>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move {
      let file = OpenOpt::new(driver)
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .await?;
      let file: Rc<dyn ActiveFile> = Rc::new(FileRef::new(file));
      Ok(file)
    })
  }

  fn create_dir_all(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { create_dir_all(&*driver, path).await })
  }

  fn list_file_li(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Vec<OsString>>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { list_file_li(&*driver, path).await })
  }

  fn metadata(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<FileStat>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { metadata(&*driver, path).await })
  }

  fn driver_any(&self) -> Option<Rc<dyn Any>> {
    Some(Rc::clone(&self.driver) as Rc<dyn Any>)
  }
}

impl<D: FsDriver> ActiveFile for FileRef<D> {
  fn read_to_end(&self, off: u64, prealloc_max: u64) -> ActiveFuture<'_, IoResult<Vec<u8>>> {
    Box::pin(async move {
      let (_guard, file) = self.acquire();
      let Some(file) = file else {
        return Err(IoError::closed());
      };
      file.read_to_end(off, prealloc_max).await
    })
  }

  fn read_exact_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>> {
    Box::pin(async move {
      let (_guard, file) = self.acquire();
      let Some(file) = file else {
        return (Err(IoError::closed()), buf);
      };
      file.read_exact_at(buf, off).await
    })
  }

  fn write_all_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>> {
    Box::pin(async move {
      let (_guard, file) = self.acquire();
      let Some(file) = file else {
        return (Err(IoError::closed()), buf);
      };
      file.write_all_at(buf, off).await
    })
  }

  fn sync_data(&self) -> ActiveFuture<'_, IoResult<()>> {
    Box::pin(async move {
      let (_guard, file) = self.acquire();
      let Some(file) = file else {
        return Err(IoError::closed());
      };
      file.sync_data().await
    })
  }

  fn set_len(&self, len: u64) -> ActiveFuture<'_, IoResult<()>> {
    Box::pin(async move {
      let (_guard, file) = self.acquire();
      let Some(file) = file else {
        return Err(IoError::closed());
      };
      file.set_len(len).await
    })
  }

  fn close(&self) -> ActiveFuture<'_, IoResult<()>> {
    Box::pin(async move {
      if self.active_cnt.get() > 0 {
        return Err(IoError::would_block());
      }
      // SAFETY: `FileRef` is single-core (`!Sync`) and `active_cnt == 0` proves
      // no live `ActiveFile` future borrows `self.file`.
      let file = unsafe { (*self.file.get()).take() };
      match file {
        Some(file) => file.close().await,
        None => Ok(()),
      }
    })
  }
}

thread_local! {
  static ACTIVE_DRIVER: RefCell<Option<Rc<dyn ActiveDriver>>> = const { RefCell::new(None) };
}

/// Wraps one concrete driver as an erased active driver.
#[inline]
pub fn bind_active_driver<D: FsDriver + 'static>(driver: Rc<D>) -> Rc<dyn ActiveDriver> {
  Rc::new(DriverRef { driver })
}

/// Replaces the active driver of the current thread and returns the previous one.
#[inline]
pub fn swap_active_driver(driver: Option<Rc<dyn ActiveDriver>>) -> Option<Rc<dyn ActiveDriver>> {
  ACTIVE_DRIVER.with(|slot| slot.replace(driver))
}

/// Returns the active driver of the current thread, if any.
#[inline]
pub fn try_active_driver() -> Option<Rc<dyn ActiveDriver>> {
  ACTIVE_DRIVER.with(|slot| slot.borrow().as_ref().map(Rc::clone))
}

/// Downcasts the active driver to concrete driver type `D` when registered via
/// [`bind_active_driver`] for the same type.
#[inline]
pub fn try_active_concrete_driver<D: 'static>() -> Option<Rc<D>> {
  let drv = try_active_driver()?.driver_any()?;
  Rc::downcast::<D>(drv).ok()
}
