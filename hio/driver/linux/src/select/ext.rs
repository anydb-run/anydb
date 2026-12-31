//! Auxiliary driver traits: signals, processes, shared memory, terminals and
//! filesystem watch.

#[cfg(any(feature = "signal", feature = "watch"))]
use std::future::Future;
#[cfg(any(feature = "proc", feature = "shm", feature = "tty", feature = "watch"))]
use std::os::fd::RawFd;

#[cfg(feature = "proc")]
use hio_linux_sys::proc::proc_spawn;
#[cfg(feature = "shm")]
use hio_linux_sys::shm::{LinuxShm, shm_create, shm_from_raw};
#[cfg(feature = "signal")]
use hio_linux_sys::signal::LinuxSignal;
#[cfg(feature = "watch")]
use hio_linux_sys::watch::LinuxDirWatch;
#[cfg(feature = "proc")]
use hio_posix::proc::proc_kill;
#[cfg(feature = "tty")]
use hio_posix::tty::{PosixRawGuard, tty_info, tty_set_raw};
use hio_trait::IoResult;
#[cfg(any(feature = "proc", feature = "watch"))]
use hio_trait::PathView;
#[cfg(feature = "shm")]
use hio_trait::ShmDriver;
#[cfg(feature = "watch")]
use hio_trait::{
  DirEvent, MountEvent, MountWatchDriver, ProcExitStatus, RawPollKind, RawPollReady, WatchDriver,
  WatchFilter,
};
#[cfg(feature = "proc")]
use hio_trait::{ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc};
#[cfg(feature = "signal")]
use hio_trait::{SignalDriver, SignalKind, SignalSet};
#[cfg(all(feature = "uring", feature = "poll", feature = "watch"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};
#[cfg(feature = "tty")]
use hio_trait::{TtyDriver, TtyInfo};

use super::LinuxDriver;
#[cfg(feature = "watch")]
use super::LinuxMountWatchHandle;

#[cfg(feature = "signal")]
impl SignalDriver for LinuxDriver {
  type Signal = LinuxSignal;

  #[inline]
  fn signal_open(&self, set: SignalSet) -> IoResult<Self::Signal> {
    forward!(self, |driver| driver.signal_open(set))
  }

  fn signal_next<'a>(
    &'a self,
    sig: &'a Self::Signal,
  ) -> impl Future<Output = IoResult<SignalKind>> + use<'a> {
    forward_async!(self, |driver| driver.signal_next(sig))
  }

  #[inline]
  fn signal_close(&self, sig: Self::Signal) -> IoResult<()> {
    forward!(self, |driver| driver.signal_close(sig))
  }
}

#[cfg(feature = "proc")]
impl ProcSpawnDriver for LinuxDriver {
  type RawHandle = RawFd;

  #[inline]
  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    proc_spawn(program, opt, inherit_li)
  }

  #[inline]
  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    proc_kill(pid, sig)
  }
}

#[cfg(feature = "shm")]
impl ShmDriver for LinuxDriver {
  type Shm = LinuxShm;
  type RawHandle = RawFd;

  #[inline]
  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    shm_create(len)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    // SAFETY: forwarded from this method's contract.
    unsafe { shm_from_raw(raw, len) }
  }

  #[inline]
  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.raw_fd()
  }
}

#[cfg(feature = "tty")]
impl TtyDriver for LinuxDriver {
  type RawHandle = RawFd;
  type RawGuard = PosixRawGuard;

  #[inline]
  fn tty_info(&self, handle: Self::RawHandle) -> IoResult<TtyInfo> {
    tty_info(handle)
  }

  #[inline]
  fn tty_set_raw(&self, handle: Self::RawHandle) -> IoResult<Self::RawGuard> {
    tty_set_raw(handle)
  }
}

#[cfg(feature = "watch")]
impl WatchDriver for LinuxDriver {
  type DirWatch = LinuxDirWatch;
  type WatchRawHandle = RawFd;

  fn dir_watch_open(&self, path: PathView<'_>, filter: WatchFilter) -> IoResult<Self::DirWatch> {
    forward!(self, |driver| driver.dir_watch_open(path, filter))
  }

  fn dir_watch_next<'a>(
    &'a self,
    watch: &'a Self::DirWatch,
    out_li: &'a mut Vec<DirEvent>,
  ) -> impl Future<Output = IoResult<usize>> + use<'a> {
    forward_async!(self, |driver| driver.dir_watch_next(watch, out_li))
  }

  fn dir_watch_close(&self, watch: Self::DirWatch) -> IoResult<()> {
    forward!(self, |driver| driver.dir_watch_close(watch))
  }

  fn proc_wait_exit<'a>(
    &'a self,
    pid: u32,
  ) -> impl Future<Output = IoResult<ProcExitStatus>> + use<'a> {
    forward_async!(self, |driver| driver.proc_wait_exit(pid))
  }

  fn raw_fd_wait<'a>(
    &'a self,
    handle: Self::WatchRawHandle,
    kind: RawPollKind,
  ) -> impl Future<Output = IoResult<RawPollReady>> + use<'a> {
    forward_async!(self, |driver| driver.raw_fd_wait(handle, kind))
  }
}

#[cfg(feature = "watch")]
impl MountWatchDriver for LinuxDriver {
  type MountWatch = LinuxMountWatchHandle;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    forward_map!(self, LinuxMountWatchHandle, |driver| driver
      .mount_watch_open())
  }

  fn mount_watch_next<'a>(
    &'a self,
    watch: &'a Self::MountWatch,
    out_li: &'a mut Vec<MountEvent>,
  ) -> impl Future<Output = IoResult<usize>> + use<'a> {
    forward_async_pair!(
      self,
      watch,
      LinuxMountWatchHandle,
      |driver, watch| driver.mount_watch_next(watch, out_li),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    forward_pair!(self, watch, LinuxMountWatchHandle, |driver, watch| driver
      .mount_watch_close(watch))
  }

  fn mount_list<'a>(&'a self) -> impl Future<Output = IoResult<Vec<MountEvent>>> + use<'a> {
    forward_async!(self, |driver| driver.mount_list())
  }
}
