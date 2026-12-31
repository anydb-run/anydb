//! Disk pool slot owned by one readiness loop.
//!
//! A readiness loop cannot drive a regular file, so each loop keeps one lazily
//! started [`FsPool`] and registers it as an auxiliary drain before the wait
//! sleeps. Linux `epoll` and macOS `kqueue` run the same handshake, so it lives
//! here once instead of in both drivers.

use std::{
  cell::OnceCell,
  rc::{Rc, Weak},
};

use hio_trait::{AuxDrain, ErrorKind, IoError, IoResult, RemoteWake};

use super::FsPool;

/// Disk pool of one readiness loop, started on its first file or scan operation.
pub struct LoopFsPool {
  /// Running pool, absent until the first operation of this loop.
  cell: OnceCell<Rc<FsPool>>,
}

impl LoopFsPool {
  /// Creates the slot without starting a worker thread.
  #[inline]
  pub const fn new() -> Self {
    Self {
      cell: OnceCell::new(),
    }
  }

  /// Reports whether this loop's pool has been started.
  #[inline]
  pub fn started(&self) -> bool {
    self.cell.get().is_some()
  }

  /// Borrows the running pool without starting one.
  #[inline]
  pub fn get(&self) -> Option<&Rc<FsPool>> {
    self.cell.get()
  }

  /// Returns the running pool, starting it on first use.
  ///
  /// `wake` interrupts the owning loop once a completion is ready,
  /// `worker_name` names the disk thread so a caller can account for it, and
  /// `register_drain` receives the pool's weak drain hook, which the loop runs
  /// before every wait so no completion is left sitting in the ring.
  pub fn get_or_start(
    &self,
    wake: impl RemoteWake + 'static,
    worker_name: &'static str,
    register_drain: impl FnOnce(Weak<dyn AuxDrain>),
  ) -> IoResult<&Rc<FsPool>> {
    if let Some(pool) = self.cell.get() {
      return Ok(pool);
    }
    let pool = FsPool::start(wake, worker_name)?;
    register_drain(Rc::downgrade(&pool) as Weak<dyn AuxDrain>);
    // `OnceCell::get_or_try_init` is newer than the MSRV, so the cell is filled
    // here and the stored value is handed back below.
    let _ = self.cell.set(pool);
    self
      .cell
      .get()
      .ok_or_else(|| IoError::new(ErrorKind::Other))
  }
}

impl Default for LoopFsPool {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
