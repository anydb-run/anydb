//! Temporary file helpers.

use std::path::Path;

use hio_linux::{LinuxDriver, LinuxFile};
use hio_trait::{FsDriver, OpenOpt};

use super::{block_on, view};

/// Opens one file with read and write access, creating it when missing.
pub fn open_rw(driver: &LinuxDriver, path: &Path) -> LinuxFile {
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  block_on(driver, driver.file_open(view(path), opt)).expect("file open failed")
}
