//! Thread-local active driver binding for hosted file operations.
//!
//! The runtime facade installs its platform driver here for the duration of a
//! run, so downstream crates that depend on this layer directly can open files
//! without naming the concrete driver type.

use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::{cell::RefCell, future::Future, pin::Pin};
use std::{ffi::OsString, path::PathBuf, thread_local};

use hio_trait::{BufResult, FileStat, FsDriver, IoError, IoResult};

use crate::{File, OpenOpt, create_dir_all, list_file_li, metadata, remove_file};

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

  /// Creates `path` and any missing parent directories.
  fn create_dir_all(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>>;

  /// Lists names of regular files directly inside `path`.
  fn list_file_li(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<Vec<OsString>>>;

  /// Returns metadata of `path`.
  fn metadata(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<FileStat>>;
}

/// Erased open file handle owned by an [`ActiveDriver`].
pub trait ActiveFile {
  /// Reads the whole file from `off`.
  fn read_to_end(&self, off: u64, prealloc_max: u64) -> ActiveFuture<'_, IoResult<Vec<u8>>>;

  /// Fills `buf` from `off`.
  fn read_exact_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>>;

  /// Writes the whole initialized prefix of `buf` at `off`.
  fn write_all_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>>;

  /// Closes the handle asynchronously.
  fn close(&self) -> ActiveFuture<'_, IoResult<()>>;
}

struct DriverRef<D: FsDriver> {
  driver: Rc<D>,
}

struct FileRef<D: FsDriver> {
  file: RefCell<Option<Rc<File<D>>>>,
}

impl<D: FsDriver> ActiveDriver for DriverRef<D> {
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
      let file: Rc<dyn ActiveFile> = Rc::new(FileRef {
        file: RefCell::new(Some(Rc::new(file))),
      });
      Ok(file)
    })
  }

  fn remove_file(&self, path: PathBuf) -> ActiveFuture<'static, IoResult<()>> {
    let driver = Rc::clone(&self.driver);
    Box::pin(async move { remove_file(&*driver, path).await })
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
      let file: Rc<dyn ActiveFile> = Rc::new(FileRef {
        file: RefCell::new(Some(Rc::new(file))),
      });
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
}

impl<D: FsDriver> ActiveFile for FileRef<D> {
  fn read_to_end(&self, off: u64, prealloc_max: u64) -> ActiveFuture<'_, IoResult<Vec<u8>>> {
    Box::pin(async move {
      let file = self.file.borrow().as_ref().map(Rc::clone);
      let Some(file) = file else {
        return Err(IoError::closed());
      };
      file.read_to_end(off, prealloc_max).await
    })
  }

  fn read_exact_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>> {
    Box::pin(async move {
      let file = self.file.borrow().as_ref().map(Rc::clone);
      let Some(file) = file else {
        return (Err(IoError::closed()), buf);
      };
      file.read_exact_at(buf, off).await
    })
  }

  fn write_all_at(&self, buf: Vec<u8>, off: u64) -> ActiveFuture<'_, BufResult<(), Vec<u8>>> {
    Box::pin(async move {
      let file = self.file.borrow().as_ref().map(Rc::clone);
      let Some(file) = file else {
        return (Err(IoError::closed()), buf);
      };
      file.write_all_at(buf, off).await
    })
  }

  fn close(&self) -> ActiveFuture<'_, IoResult<()>> {
    Box::pin(async move {
      let file = self.file.borrow_mut().take();
      match file {
        Some(file) => match Rc::try_unwrap(file) {
          Ok(file) => file.close().await,
          Err(_) => Err(IoError::would_block()),
        },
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
