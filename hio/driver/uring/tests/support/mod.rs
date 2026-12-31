//! Driver setup shared by io_uring integration tests.

use std::rc::Rc;

use hio_trait::{DriverCfg, ErrorKind};
use hio_uring::UringDriver;

/// Creates one completion-loop driver with `cfg`, or `None` when unsupported.
pub fn new_driver_with(cfg: &DriverCfg) -> Option<Rc<UringDriver>> {
  match UringDriver::new(cfg) {
    Ok((driver, _wake)) => Some(driver),
    Err(err)
      if matches!(
        err.kind(),
        ErrorKind::Unsupported | ErrorKind::PermissionDenied
      ) || matches!(
        err.raw_os_error(),
        Some(libc::ENOSYS | libc::EPERM | libc::EACCES | libc::ENOMEM)
      ) =>
    {
      None
    }
    Err(err) => panic!("io_uring driver creation failed: {err}"),
  }
}
