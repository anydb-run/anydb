//! Asynchronous directory, child-process and raw-descriptor watch contracts.
//!
//! A loop-integrated watcher avoids spawning dedicated polling threads by
//! routing OS kernel notifications through [`IoDriver`].

use alloc::vec::Vec;
use core::{
  future::Future,
  ops::{BitOr, BitOrAssign},
};

use crate::{IoDriver, IoResult, PathOwned, PathView};

/// Event classes requested on a watched directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct WatchFilter(u32);

impl WatchFilter {
  /// Entry created within the watched directory.
  pub const CREATE: Self = Self(1 << 0);
  /// File data written or extended.
  pub const WRITE: Self = Self(1 << 1);
  /// Entry unlinked or removed.
  pub const REMOVE: Self = Self(1 << 2);
  /// Entry renamed or moved.
  ///
  /// Backends whose directory notification carries no child name report an
  /// entry rename as a directory write, so a `RENAME`-only watch can also
  /// surface a rescan hint for an ordinary write.
  pub const RENAME: Self = Self(1 << 3);
  /// Entry metadata attributes updated.
  pub const ATTRIB: Self = Self(1 << 4);
  /// Every supported directory event class.
  pub const ALL: Self =
    Self(Self::CREATE.0 | Self::WRITE.0 | Self::REMOVE.0 | Self::RENAME.0 | Self::ATTRIB.0);
  /// Valid mask bits.
  const KNOWN: u32 = Self::ALL.0;

  /// Raw bit representation.
  #[inline]
  pub const fn raw(self) -> u32 {
    self.0
  }

  /// Builds a filter from a raw bit word, dropping unknown bits.
  #[inline]
  pub const fn from_raw(raw: u32) -> Self {
    Self(raw & Self::KNOWN)
  }

  /// Union of two event filter masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether create events are requested.
  #[inline]
  pub const fn contains_create(self) -> bool {
    (self.0 & Self::CREATE.0) != 0
  }

  /// Whether write events are requested.
  #[inline]
  pub const fn contains_write(self) -> bool {
    (self.0 & Self::WRITE.0) != 0
  }

  /// Whether remove events are requested.
  #[inline]
  pub const fn contains_remove(self) -> bool {
    (self.0 & Self::REMOVE.0) != 0
  }

  /// Whether rename events are requested.
  #[inline]
  pub const fn contains_rename(self) -> bool {
    (self.0 & Self::RENAME.0) != 0
  }

  /// Whether attribute events are requested.
  #[inline]
  pub const fn contains_attrib(self) -> bool {
    (self.0 & Self::ATTRIB.0) != 0
  }

  /// Whether no event class is enabled.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }
}

impl BitOr for WatchFilter {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

impl BitOrAssign for WatchFilter {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    *self = self.union(rhs);
  }
}

/// Kind of directory change delivered by [`WatchDriver::dir_watch_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DirEventKind {
  /// Entry created.
  Create,
  /// Entry modified.
  Write,
  /// Entry removed.
  Remove,
  /// Source name of a rename operation.
  RenameFrom,
  /// Destination name of a rename operation.
  RenameTo,
  /// Metadata attributes modified.
  Attrib,
  /// Kernel notification queue overflowed; callers must re-scan the directory.
  Overflow,
}

/// One notification delivered by a directory watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEvent {
  /// Change classification.
  pub kind: DirEventKind,
  /// Entry name relative to the watched directory, or empty when the backend
  /// only signals directory-level dirtiness.
  pub name: PathOwned,
}

/// Termination reason reported for a watched child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProcExitStatus {
  /// Process exited cleanly with code.
  Exited(i32),
  /// Process terminated because of signal or fault code.
  Signaled(i32),
}

/// Readiness direction requested for an external raw descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RawPollKind {
  /// Wake when readable or EOF.
  Read,
  /// Wake when writable or EOF.
  Write,
  /// Wake on either readable or writable condition.
  ReadWrite,
}

/// Observed readiness flags for an external raw descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct RawPollReady {
  /// Descriptor is readable without blocking.
  pub readable: bool,
  /// Descriptor is writable without blocking.
  pub writable: bool,
  /// Peer closed or hang-up occurred.
  pub hup: bool,
  /// Kernel reported an error condition on the descriptor.
  pub err: bool,
}

/// Directory change, process termination and raw descriptor watch contract.
pub trait WatchDriver: IoDriver + Sized {
  /// Open directory watch state managed by this driver.
  type DirWatch: 'static;

  /// Non-socket OS descriptor or handle suitable for readiness polling.
  type WatchRawHandle: Copy;

  /// Starts watching `path` according to `filter`.
  fn dir_watch_open(&self, path: PathView<'_>, filter: WatchFilter) -> IoResult<Self::DirWatch>;

  /// Waits for and appends pending directory events into `out_li`.
  fn dir_watch_next<'a>(
    &'a self,
    watch: &'a Self::DirWatch,
    out_li: &'a mut Vec<DirEvent>,
  ) -> impl Future<Output = IoResult<usize>> + use<'a, Self>;

  /// Closes a directory watch handle idempotently.
  fn dir_watch_close(&self, watch: Self::DirWatch) -> IoResult<()>;

  /// Waits until child process `pid` terminates without spawning background threads.
  fn proc_wait_exit<'a>(
    &'a self,
    pid: u32,
  ) -> impl Future<Output = IoResult<ProcExitStatus>> + use<'a, Self>;

  /// Waits for `kind` readiness on a raw non-socket `handle` (pipe, FIFO, TTY, fd).
  fn raw_fd_wait<'a>(
    &'a self,
    handle: Self::WatchRawHandle,
    kind: RawPollKind,
  ) -> impl Future<Output = IoResult<RawPollReady>> + use<'a, Self>;
}
