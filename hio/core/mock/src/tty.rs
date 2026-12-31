//! In-memory TTY state inspection and RAII raw-mode tracking ([`TtyDriver`]).

use std::{
  cell::RefCell,
  io,
  rc::{Rc, Weak},
};

use hio_trait::{IoResult, TtyDriver, TtyInfo};
use ihash::HashMap;

use crate::{
  driver::{MockDriver, MockInner},
  error::err,
};

/// Default columns of an interactive mock TTY when none was explicitly configured.
const DEFAULT_COL: u16 = 80;
/// Default rows of an interactive mock TTY when none was explicitly configured.
const DEFAULT_ROW: u16 = 24;

#[derive(Default)]
pub(crate) struct TtyState {
  info_map: HashMap<u64, TtyInfo>,
  raw_depth_map: HashMap<u64, usize>,
}

impl TtyState {
  pub(crate) fn set_info(&mut self, handle: u64, info: TtyInfo) {
    self.info_map.insert(handle, info);
  }

  pub(crate) fn info(&self, handle: u64) -> TtyInfo {
    self.info_map.get(&handle).copied().unwrap_or(TtyInfo {
      is_tty: false,
      col: DEFAULT_COL,
      row: DEFAULT_ROW,
    })
  }

  pub(crate) fn raw_depth(&self, handle: u64) -> usize {
    self.raw_depth_map.get(&handle).copied().unwrap_or(0)
  }

  fn enter_raw(&mut self, handle: u64) -> IoResult<()> {
    let info = self.info(handle);
    if !info.is_tty {
      return Err(err(
        io::ErrorKind::Unsupported,
        "handle is not a simulated TTY",
      ));
    }
    let depth = self.raw_depth_map.entry(handle).or_insert(0);
    *depth += 1;
    Ok(())
  }

  fn leave_raw(&mut self, handle: u64) {
    if let Some(depth) = self.raw_depth_map.get_mut(&handle) {
      *depth = depth.saturating_sub(1);
      if *depth == 0 {
        self.raw_depth_map.remove(&handle);
      }
    }
  }
}

/// RAII raw-mode guard decrements `TtyState` depth on drop.
pub struct MockRawGuard {
  handle: u64,
  active: bool,
  inner: Weak<RefCell<MockInner>>,
}

impl Drop for MockRawGuard {
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    self.active = false;
    if let Some(inner_rc) = self.inner.upgrade() {
      inner_rc.borrow_mut().tty.leave_raw(self.handle);
    }
  }
}

impl TtyDriver for MockDriver {
  type RawHandle = u64;
  type RawGuard = MockRawGuard;

  fn tty_info(&self, handle: Self::RawHandle) -> IoResult<TtyInfo> {
    Ok(self.inner().borrow().tty.info(handle))
  }

  fn tty_set_raw(&self, handle: Self::RawHandle) -> IoResult<Self::RawGuard> {
    self.inner().borrow_mut().tty.enter_raw(handle)?;
    Ok(MockRawGuard {
      handle,
      active: true,
      inner: Rc::downgrade(self.inner()),
    })
  }
}

impl MockDriver {
  /// Configures simulated TTY capabilities and window size for `handle`.
  pub fn set_tty_info(&self, handle: u64, info: TtyInfo) {
    self.inner().borrow_mut().tty.set_info(handle, info);
  }

  /// Returns current active [`MockRawGuard`] depth for `handle`.
  pub fn tty_raw_depth(&self, handle: u64) -> usize {
    self.inner().borrow().tty.raw_depth(handle)
  }
}
