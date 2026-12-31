//! Static capability description of one backend.
//!
//! A [`Cap`] is plain `Copy` data, so upper layers can query it without a
//! virtual call and a backend can expose both its compile-time promise through
//! [`crate::IoDriver::CAP`] and its probed effective value through
//! [`crate::IoDriver::cap`].

use crate::SignalSet;

/// Event loop family driven by a backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactorKind {
  /// Linux `io_uring`.
  IoUring,
  /// Linux `epoll`.
  Epoll,
  /// BSD `kqueue`.
  Kqueue,
  /// Windows I/O completion ports.
  Iocp,
  /// Deterministic in-memory mock loop.
  Mock,
  /// No reactor; only direct call paths are available.
  Bare,
}

/// Capabilities one backend advertises to the layers above it.
///
/// Every flag defaults to `false` in [`Self::new`], so a backend opts into each
/// feature explicitly and an unknown flag cannot be mistaken for support.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cap {
  /// Event loop family.
  pub reactor: ReactorKind,
  /// Unbuffered file opens and transfers.
  pub direct_io: bool,
  /// Directly registered file descriptor slots.
  pub fixed_fd: bool,
  /// Registered fixed transfer buffers.
  pub fixed_buf: bool,
  /// Kernel TLS offload.
  pub ktls: bool,
  /// In-kernel file-to-socket transfer.
  pub send_file: bool,
  /// Unix domain socket handle passing.
  pub uds_pass: bool,
  /// Shared memory regions.
  pub shm: bool,
  /// Directory and file watches.
  pub watch: bool,
  /// Mount table watches.
  pub mount_watch: bool,
  /// Child process spawning.
  pub proc_spawn: bool,
  /// Terminal control.
  pub tty: bool,
  /// In-kernel submission polling (`IORING_SETUP_SQPOLL`).
  pub sqpoll: bool,
  /// File I/O completion polling (`IORING_SETUP_IOPOLL`).
  pub iopoll: bool,
  /// Kernel NAPI busy polling of the network completion path.
  pub napi: bool,
  /// Signals the backend can deliver.
  pub signal: SignalSet,
}

impl Cap {
  /// A backend of `reactor` with every optional capability disabled.
  #[inline]
  pub const fn new(reactor: ReactorKind) -> Self {
    Self {
      reactor,
      direct_io: false,
      fixed_fd: false,
      fixed_buf: false,
      ktls: false,
      send_file: false,
      uds_pass: false,
      shm: false,
      watch: false,
      mount_watch: false,
      proc_spawn: false,
      tty: false,
      sqpoll: false,
      iopoll: false,
      napi: false,
      signal: SignalSet::EMPTY,
    }
  }

  /// Selects unbuffered file I/O.
  #[inline]
  pub const fn with_direct_io(mut self, enabled: bool) -> Self {
    self.direct_io = enabled;
    self
  }

  /// Selects directly registered descriptor slots.
  #[inline]
  pub const fn with_fixed_fd(mut self, enabled: bool) -> Self {
    self.fixed_fd = enabled;
    self
  }

  /// Selects registered fixed transfer buffers.
  #[inline]
  pub const fn with_fixed_buf(mut self, enabled: bool) -> Self {
    self.fixed_buf = enabled;
    self
  }

  /// Selects kernel TLS offload.
  #[inline]
  pub const fn with_ktls(mut self, enabled: bool) -> Self {
    self.ktls = enabled;
    self
  }

  /// Selects in-kernel file-to-socket transfer.
  #[inline]
  pub const fn with_send_file(mut self, enabled: bool) -> Self {
    self.send_file = enabled;
    self
  }

  /// Selects Unix domain socket handle passing.
  #[inline]
  pub const fn with_uds_pass(mut self, enabled: bool) -> Self {
    self.uds_pass = enabled;
    self
  }

  /// Selects shared memory regions.
  #[inline]
  pub const fn with_shm(mut self, enabled: bool) -> Self {
    self.shm = enabled;
    self
  }

  /// Selects directory and file watches.
  #[inline]
  pub const fn with_watch(mut self, enabled: bool) -> Self {
    self.watch = enabled;
    self
  }

  /// Selects mount table watches.
  #[inline]
  pub const fn with_mount_watch(mut self, enabled: bool) -> Self {
    self.mount_watch = enabled;
    self
  }

  /// Selects child process spawning.
  #[inline]
  pub const fn with_proc_spawn(mut self, enabled: bool) -> Self {
    self.proc_spawn = enabled;
    self
  }

  /// Selects terminal control.
  #[inline]
  pub const fn with_tty(mut self, enabled: bool) -> Self {
    self.tty = enabled;
    self
  }

  /// Selects in-kernel submission polling.
  #[inline]
  pub const fn with_sqpoll(mut self, enabled: bool) -> Self {
    self.sqpoll = enabled;
    self
  }

  /// Selects file I/O completion polling.
  #[inline]
  pub const fn with_iopoll(mut self, enabled: bool) -> Self {
    self.iopoll = enabled;
    self
  }

  /// Selects kernel NAPI busy polling of the network completion path.
  #[inline]
  pub const fn with_napi(mut self, enabled: bool) -> Self {
    self.napi = enabled;
    self
  }

  /// Selects the deliverable signal kinds.
  #[inline]
  pub const fn with_signal(mut self, signal: SignalSet) -> Self {
    self.signal = signal;
    self
  }
}
