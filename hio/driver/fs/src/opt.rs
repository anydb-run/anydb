//! Chainable builder for the options of a file open.

use alloc::rc::Rc;

use hio_trait::{FsDriver, IoResult, OpenOpt as DriverOpenOpt};

use crate::{file::File, op::PathArg};

/// Options of one open, bound to the driver that will perform it.
///
/// The builder wraps [`hio_trait::OpenOpt`] instead of duplicating its fields, so
/// the option set stays defined by the contract and this layer only adds the
/// driver and the convenience of returning a [`File`] directly.
///
/// ```
/// # use std::rc::Rc;
/// # use hio_fs::OpenOpt;
/// # async fn run<D: hio_trait::FsDriver>(driver: Rc<D>) -> hio_trait::IoResult<()> {
/// let file = OpenOpt::new(driver)
///   .read(true)
///   .write(true)
///   .create(true)
///   .open("payload.bin")
///   .await?;
/// let _ = file;
/// # Ok(())
/// # }
/// ```
pub struct OpenOpt<D: FsDriver> {
  /// Driver that will perform the open.
  driver: Rc<D>,
  /// Options forwarded to the driver.
  opt: DriverOpenOpt,
}

impl<D: FsDriver> OpenOpt<D> {
  /// Options that request no access, performed by `driver`.
  #[inline]
  pub fn new(driver: Rc<D>) -> Self {
    Self {
      driver,
      opt: DriverOpenOpt::new(),
    }
  }

  /// Selects read access.
  #[inline]
  pub fn read(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_read(enabled);
    self
  }

  /// Selects write access.
  #[inline]
  pub fn write(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_write(enabled);
    self
  }

  /// Selects creation of a missing file.
  #[inline]
  pub fn create(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_create(enabled);
    self
  }

  /// Selects exclusive creation, which fails when the file already exists.
  #[inline]
  pub fn create_new(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_create_new(enabled);
    self
  }

  /// Selects truncation of an existing file.
  #[inline]
  pub fn truncate(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_truncate(enabled);
    self
  }

  /// Places every write at the current end of the file.
  #[inline]
  pub fn append(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_append(enabled);
    self
  }

  /// Requests unbuffered transfers.
  ///
  /// The backend fails the open instead of silently buffering when the device
  /// cannot honour the request, so a fallback path is always reachable.
  #[inline]
  pub fn direct(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_direct(enabled);
    self
  }

  /// Keeps the page cache out of the buffered path where the backend can.
  #[inline]
  pub fn no_cache(mut self, enabled: bool) -> Self {
    self.opt = self.opt.with_no_cache(enabled);
    self
  }

  /// Sets the permission bits applied when the file is created.
  #[inline]
  pub fn mode(mut self, mode: u32) -> Self {
    self.opt = self.opt.with_mode(mode);
    self
  }

  /// Options as the driver sees them.
  #[inline]
  pub fn raw_opt(&self) -> DriverOpenOpt {
    self.opt
  }

  /// Driver that will perform the open.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  /// Opens `path` with the options collected so far.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged, which covers a missing file, a
  /// missing permission, an existing file under `create_new` and a device that
  /// rejects the requested alignment.
  pub async fn open(&self, path: impl PathArg) -> IoResult<File<D>> {
    let raw = self.driver.file_open(path.as_path_view(), self.opt).await?;
    Ok(File::from_raw(Rc::clone(&self.driver), raw))
  }
}
