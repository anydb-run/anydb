//! Terminal geometry and raw-mode guard contracts.

use crate::{IoDriver, IoResult};

/// Terminal capability and window size snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct TtyInfo {
  /// Whether the handle refers to an interactive TTY / console.
  pub is_tty: bool,
  /// Terminal column count.
  pub col: u16,
  /// Terminal row count.
  pub row: u16,
}

/// TTY state inspection and RAII raw mode.
pub trait TtyDriver: IoDriver + Sized {
  /// Native handle identifying a terminal stream.
  type RawHandle: Copy;

  /// RAII guard restoring original terminal mode on drop.
  type RawGuard: 'static;

  /// Inspects whether `handle` is a TTY and reads its current columns/rows.
  fn tty_info(&self, handle: Self::RawHandle) -> IoResult<TtyInfo>;

  /// Switches terminal `handle` into raw unbuffered mode until returned guard drops.
  fn tty_set_raw(&self, handle: Self::RawHandle) -> IoResult<Self::RawGuard>;
}
