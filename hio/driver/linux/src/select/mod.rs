#![cfg(target_os = "linux")]

//! Backend selection for the Linux runtime.
//!
//! A driver runs either the `io_uring` completion loop or the `epoll` readiness
//! loop. [`LinuxDriver`] and its handle types are enums over the backends
//! compiled into this build, so protocol layers never name a concrete loop; a
//! handle created by one backend is rejected by the other with
//! [`io::ErrorKind::InvalidInput`] instead of reaching a stale descriptor.
//!
//! An automatic choice is probed once: [`LinuxBackend::Auto`] consults
//! `HIO_LINUX_BACKEND`, then the kernel's `io_uring_disabled` sysctl, then a
//! real `io_uring_setup`, and caches the answer in a process-wide word so later
//! shards never pay for a probe ring. The answer stays updatable: a cached
//! `io_uring` success that is refused later, which a run-time disable causes,
//! flips the cache to `epoll` instead of making every later shard retry the
//! failing setup. An explicit [`LinuxDriver::with_backend`] request bypasses
//! that cache, so one process may run loops of both backends side by side.

#[cfg(all(feature = "uring", feature = "poll"))]
mod cache;

#[cfg(all(feature = "uring", feature = "poll"))]
use std::fs::read_to_string;
#[cfg(any(not(feature = "uring"), not(feature = "poll"), feature = "fs"))]
use std::io;
use std::{env, ffi::OsStr, rc::Rc, time::Duration};

#[cfg(all(feature = "uring", feature = "poll"))]
use cache::{URING_CACHE, UringCache, UringState};
#[cfg(feature = "poll")]
use hio_epoll::{EpollDriver, EpollPlatform, EpollWake};
use hio_linux_sys::topo::LinuxTopo;
use hio_posix::err::invalid_input;
#[cfg(any(feature = "uring", feature = "poll"))]
use hio_trait::ErrorKind;
#[cfg(not(any(feature = "uring", feature = "poll")))]
use hio_trait::ReactorKind;
use hio_trait::{
  Cap, CoreId, DriverCfg, DriverPair, IoDriver, IoError, IoResult, Platform, RemoteWake, Topology,
};
// The forwarding macros below spell `foreign_handle(TXT_FOREIGN_HANDLE)`; paths
// in a macro body resolve at the expansion site, so each forwarding module
// imports both names itself.
#[cfg(feature = "uring")]
use hio_uring::{UringDriver, UringWake};
#[cfg(all(feature = "uring", feature = "poll"))]
use libc::{EACCES, EINVAL, EMFILE, ENFILE, ENOMEM, ENOSYS, EPERM};

#[macro_use]
mod fwd;

#[cfg(any(
  feature = "proc",
  feature = "signal",
  feature = "shm",
  feature = "tty",
  feature = "watch"
))]
mod ext;
#[cfg(feature = "fs")]
mod fs;
#[cfg(any(
  feature = "fs",
  feature = "tcp",
  feature = "uds",
  feature = "udp",
  all(
    feature = "uring",
    feature = "poll",
    any(feature = "net", feature = "fs", feature = "watch", feature = "signal")
  )
))]
mod fut;
#[cfg(feature = "watch")]
mod mount;
#[cfg(feature = "net")]
mod net;
#[cfg(feature = "tcp")]
mod tcp;
#[cfg(feature = "udp")]
mod udp;
#[cfg(feature = "uds")]
mod uds;

#[cfg(feature = "fs")]
pub use fs::LinuxFile;
#[cfg(feature = "watch")]
pub use mount::LinuxMountWatchHandle;
#[cfg(feature = "net")]
pub use net::{
  LinuxBufPool, LinuxManagedBuf, LinuxManagedBufRaw, LinuxParked, LinuxSock, UnboundSock,
};

// The TXT_* messages are source-level documentation only: [`IoError`] carries
// an error kind and an optional OS code, so the text is dropped by the
// `From<io::Error>` conversion on the way into the eight-byte carrier.
// Keeping the constants names the failure at the construction site instead of
// hiding it behind a bare kind.

/// Message reported for an unrecognized `HIO_LINUX_BACKEND` value.
const TXT_ENV_BACKEND: &str =
  "HIO_LINUX_BACKEND must be one of `auto`, `uring`, `io_uring`, `epoll` or `poll`";

/// Message reported when neither `io_uring` nor `epoll` is compiled into this build.
#[cfg(not(any(feature = "uring", feature = "poll")))]
const TXT_NO_BACKEND: &str = "neither io_uring nor epoll backend is compiled into this build";

/// Message reported when the `io_uring` backend is absent from this build.
#[cfg(not(feature = "uring"))]
const TXT_NO_URING: &str = "the io_uring backend is not compiled into this build";

/// Message reported when the `epoll` backend is absent from this build.
#[cfg(not(feature = "poll"))]
const TXT_NO_POLL: &str = "the epoll backend is not compiled into this build";

/// Event loop a Linux runtime should use.
///
/// [`LinuxBackend::Auto`] probes once per process; the two explicit values
/// force a loop and fail with [`std::io::ErrorKind::Unsupported`] when that loop was
/// not compiled in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LinuxBackend {
  /// Probe `io_uring` and fall back to `epoll`.
  #[default]
  Auto,
  /// Force the `io_uring` completion loop.
  IoUring,
  /// Force the `epoll` readiness loop.
  Epoll,
}

/// Event loop driver behind the portable handle types.
///
/// Each variant owns its backend loop directly. The runtime already wraps the
/// selector in one `Rc`, so an extra `Rc` around the concrete loop would only
/// add a second pointer hop to every forwarded call.
pub enum LinuxDriver {
  /// `io_uring` completion backend.
  #[cfg(feature = "uring")]
  Uring(UringDriver),
  /// `epoll` readiness backend.
  #[cfg(feature = "poll")]
  Poll(EpollDriver),
}

/// Wake handle of one Linux event loop.
#[derive(Clone)]
pub enum LinuxWake {
  /// `io_uring` wake path.
  #[cfg(feature = "uring")]
  Uring(UringWake),
  /// `epoll` wake path.
  #[cfg(feature = "poll")]
  Poll(EpollWake),
}

/// Linux backend selected by the runtime assembly.
pub struct LinuxPlatform;

impl Platform for LinuxPlatform {
  type Topo = LinuxTopo;
  type Wake = LinuxWake;
  type Driver = LinuxDriver;

  fn probe_topo() -> IoResult<Self::Topo> {
    LinuxTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<DriverPair<Self::Driver>> {
    LinuxDriver::new(cfg)
  }
}

impl LinuxDriver {
  /// Creates a driver with the auto-selected backend.
  #[inline]
  pub fn new(cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    Self::with_backend(cfg, LinuxBackend::Auto)
  }

  /// Creates a driver with an explicit backend request.
  pub fn with_backend(cfg: &DriverCfg, backend: LinuxBackend) -> IoResult<(Rc<Self>, LinuxWake)> {
    cfg
      .validate()
      .map_err(|_| invalid_input("invalid driver configuration"))?;
    match requested_backend(backend)? {
      LinuxBackend::Auto => Self::auto(cfg),
      LinuxBackend::IoUring => Self::make_uring(cfg),
      LinuxBackend::Epoll => Self::make_poll(cfg),
    }
  }

  /// Backend this driver was built with.
  #[inline]
  pub fn backend(&self) -> LinuxBackend {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(_) => LinuxBackend::IoUring,
      #[cfg(feature = "poll")]
      Self::Poll(_) => LinuxBackend::Epoll,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// `io_uring` loop when this driver selected that backend.
  #[cfg(feature = "uring")]
  #[inline]
  pub fn as_uring(&self) -> Option<&UringDriver> {
    match self {
      Self::Uring(driver) => Some(driver),
      #[cfg(feature = "poll")]
      Self::Poll(_) => None,
    }
  }

  /// `epoll` loop when this driver selected that backend.
  #[cfg(feature = "poll")]
  #[inline]
  pub fn as_epoll(&self) -> Option<&EpollDriver> {
    match self {
      Self::Poll(driver) => Some(driver),
      #[cfg(feature = "uring")]
      Self::Uring(_) => None,
    }
  }

  /// Geometry this driver was built with.
  #[inline]
  pub fn cfg(&self) -> DriverCfg {
    forward!(self, |driver| driver.cfg())
  }

  /// Number of slots currently owned by an operation.
  ///
  /// The completion loop accounts for every in-flight slot. The readiness loop
  /// only has a slot table for registered sockets, so it reports that count
  /// when `net` is compiled in and zero when no table exists.
  #[cfg(any(feature = "uring", feature = "net"))]
  #[inline]
  pub fn live_slot_cnt(&self) -> usize {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(driver) => driver.live_slot_cnt(),
      #[cfg(all(feature = "poll", feature = "net"))]
      Self::Poll(driver) => driver.live_slot_cnt(),
      #[cfg(all(feature = "poll", not(feature = "net")))]
      Self::Poll(_) => 0,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }
}

impl LinuxDriver {
  /// Builds the `io_uring` backend, or reports that it was not compiled in.
  #[cfg(feature = "uring")]
  fn make_uring(cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    let (driver, wake) = UringDriver::new(cfg)?;
    // `new` hands back the only strong reference, so the loop can move into the
    // selector without a second `Rc` hop on every forwarded call.
    let Some(driver) = Rc::into_inner(driver) else {
      return Err(IoError::new(ErrorKind::Other));
    };
    Ok((Rc::new(Self::Uring(driver)), LinuxWake::Uring(wake)))
  }

  /// Reports that the `io_uring` backend is absent.
  #[cfg(not(feature = "uring"))]
  fn make_uring(_cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    Err(unsupported(TXT_NO_URING))
  }

  /// Builds the `epoll` backend, or reports that it was not compiled in.
  #[cfg(feature = "poll")]
  fn make_poll(cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    let (driver, wake) = EpollPlatform::new_driver(cfg)?;
    // `new_driver` hands back the only strong reference, so the loop can move
    // into the selector without a second `Rc` hop on every forwarded call.
    let Some(driver) = Rc::into_inner(driver) else {
      return Err(IoError::new(ErrorKind::Other));
    };
    Ok((Rc::new(Self::Poll(driver)), LinuxWake::Poll(wake)))
  }

  /// Reports that the `epoll` backend is absent.
  #[cfg(not(feature = "poll"))]
  fn make_poll(_cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    Err(unsupported(TXT_NO_POLL))
  }

  /// Picks the only compiled backend, or probes when both are present.
  #[inline]
  fn auto(cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    #[cfg(all(feature = "uring", feature = "poll"))]
    {
      Self::auto_dual(cfg)
    }
    #[cfg(all(feature = "uring", not(feature = "poll")))]
    {
      Self::make_uring(cfg)
    }
    #[cfg(all(feature = "poll", not(feature = "uring")))]
    {
      Self::make_poll(cfg)
    }
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    {
      let _ = cfg;
      Err(unsupported(TXT_NO_BACKEND))
    }
  }

  /// Picks the automatic backend from the cached capability answer.
  ///
  /// The answer is reused by later drivers, but never trusted blindly: a ring
  /// the kernel built before may be refused now (the feature can be disabled at
  /// run time), so a cached `true` that fails with a capability answer records
  /// the new answer and falls back instead of failing the driver. A resource
  /// shortage says nothing about kernel support, so that failure falls back
  /// without touching the cache.
  #[cfg(all(feature = "uring", feature = "poll"))]
  fn auto_dual(cfg: &DriverCfg) -> IoResult<(Rc<Self>, LinuxWake)> {
    pick_dual(
      &URING_CACHE,
      || Self::make_uring(cfg),
      || Self::make_poll(cfg),
    )
  }
}

/// Applies the cached `io_uring` answer to one automatic backend choice.
///
/// Split from [`LinuxDriver::auto_dual`] so a test can drive the cache with a
/// fake ring factory and observe that a refused capability answer flips the
/// cache and sends the next probe straight to the readiness loop.
#[cfg(all(feature = "uring", feature = "poll"))]
fn pick_dual<T>(
  cache: &UringCache,
  make_uring: impl FnOnce() -> IoResult<T>,
  make_poll: impl FnOnce() -> IoResult<T>,
) -> IoResult<T> {
  match cache.get() {
    // A capability refusal was already recorded, so no setup is attempted.
    UringState::Unavailable => make_poll(),
    UringState::Available => match make_uring() {
      Ok(backend) => Ok(backend),
      Err(err) if uring_missing(&err) => {
        cache.set(UringState::Unavailable);
        make_poll()
      }
      Err(err) if uring_transient(&err) => make_poll(),
      Err(err) => Err(err),
    },
    UringState::Unknown => {
      if io_uring_disabled() {
        cache.set(UringState::Unavailable);
        return make_poll();
      }
      // The probe doubles as the real ring: a successful setup is kept instead
      // of being thrown away after a separate availability check.
      match make_uring() {
        Ok(backend) => {
          cache.set(UringState::Available);
          Ok(backend)
        }
        Err(err) if uring_missing(&err) => {
          cache.set(UringState::Unavailable);
          make_poll()
        }
        // A resource shortage says nothing about kernel support, so this call
        // falls back without caching an answer the next attempt may contradict.
        Err(err) if uring_transient(&err) => make_poll(),
        // An unexpected failure is not a capability answer, so it is neither
        // hidden nor cached.
        Err(err) => Err(err),
      }
    }
  }
}

/// Resolves an explicit request and the `HIO_LINUX_BACKEND` override.
fn requested_backend(backend: LinuxBackend) -> IoResult<LinuxBackend> {
  if backend != LinuxBackend::Auto {
    return Ok(backend);
  }
  backend_from_env(env::var_os("HIO_LINUX_BACKEND").as_deref())
}

/// Resolves one `HIO_LINUX_BACKEND` override value.
///
/// `None` is the unset variable, so the automatic probe decides. A value that
/// is not valid UTF-8 is a configuration error, not an unset variable.
fn backend_from_env(value: Option<&OsStr>) -> IoResult<LinuxBackend> {
  let Some(value) = value else {
    return Ok(LinuxBackend::Auto);
  };
  match value.to_str() {
    Some("epoll" | "poll") => Ok(LinuxBackend::Epoll),
    Some("uring" | "io_uring") => Ok(LinuxBackend::IoUring),
    Some("auto" | "") => Ok(LinuxBackend::Auto),
    _ => Err(invalid_input(TXT_ENV_BACKEND)),
  }
}

/// Reports whether the kernel explicitly disabled `io_uring` for everyone.
#[cfg(all(feature = "uring", feature = "poll"))]
fn io_uring_disabled() -> bool {
  read_to_string("/proc/sys/kernel/io_uring_disabled").is_ok_and(|text| text.trim() == "2")
}

/// Reports whether `err` means the kernel refuses `io_uring` for good.
///
/// `ENOSYS` is a kernel without the syscall, `EPERM`/`EACCES` a policy that
/// disables it, and `EINVAL` a kernel that rejected every setup tier the ring
/// tried, so it cannot build the ring this build needs.
#[cfg(all(feature = "uring", feature = "poll"))]
fn uring_missing(err: &IoError) -> bool {
  matches!(err.raw_os_error(), Some(ENOSYS | EPERM | EACCES | EINVAL))
}

/// Reports whether `err` is a temporary shortage of descriptors or memory.
#[cfg(all(feature = "uring", feature = "poll"))]
fn uring_transient(err: &IoError) -> bool {
  matches!(err.raw_os_error(), Some(ENOMEM | ENFILE | EMFILE))
}

/// Builds a capability error of the selector.
#[cfg(any(not(feature = "uring"), not(feature = "poll"), feature = "fs"))]
fn unsupported(text: &'static str) -> IoError {
  IoError::from(io::Error::new(io::ErrorKind::Unsupported, text))
}

impl RemoteWake for LinuxWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    forward_enum!(self, LinuxWake, |wake| wake.wake())
  }

  #[inline]
  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = src_core;
    forward_enum!(self, LinuxWake, |wake| wake.wake_from_core(src_core))
  }
}

impl IoDriver for LinuxDriver {
  type Wake = LinuxWake;

  /// Capabilities the compiled default backend promises.
  ///
  /// `io_uring` is the primary loop whenever it is compiled in, so the
  /// compile-time value names that backend even though [`LinuxDriver::with_backend`]
  /// may build the readiness loop instead. [`IoDriver::cap`] always reports the
  /// loop this driver actually runs.
  ///
  /// The kernel TLS flag follows the portable socket handle, which is the
  /// layer that installs the keys, not the completion loop itself.
  #[cfg(feature = "uring")]
  const CAP: Cap = UringDriver::CAP.with_ktls(cfg!(all(feature = "tcp", feature = "ktls")));

  /// Capabilities the compiled default backend promises.
  ///
  /// With only the readiness loop compiled in, the default backend is `epoll`.
  ///
  /// The readiness loop registers no kernel TLS state itself, but the portable
  /// socket handle implements `AsKtlsFd` for both backends, so the promise
  /// follows the same gate as that implementation.
  #[cfg(all(not(feature = "uring"), feature = "poll"))]
  const CAP: Cap = EpollDriver::CAP.with_ktls(cfg!(all(feature = "tcp", feature = "ktls")));

  /// Capabilities when neither runtime backend is compiled into a library build.
  #[cfg(not(any(feature = "uring", feature = "poll")))]
  const CAP: Cap =
    Cap::new(ReactorKind::Bare).with_ktls(cfg!(all(feature = "tcp", feature = "ktls")));

  /// Effective capabilities of the loop this driver actually runs.
  ///
  /// The readiness loop carries no kernel TLS layer of its own, so the portable
  /// handle provides it; the flag follows `AsKtlsFd` exactly.
  #[inline]
  fn cap(&self) -> Cap {
    forward!(self, |driver| driver
      .cap()
      .with_ktls(cfg!(all(feature = "tcp", feature = "ktls"))))
  }

  #[inline]
  fn flush_submit(&self) -> IoResult<usize> {
    forward!(self, |driver| driver.flush_submit())
  }

  #[inline]
  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = timeout;
    forward!(self, |driver| driver.submit_wait(timeout))
  }

  #[inline]
  fn reclaim_idle(&self) {
    forward!(self, |driver| driver.reclaim_idle())
  }

  #[inline]
  fn has_dirty_reclaim(&self) -> bool {
    forward!(self, |driver| driver.has_dirty_reclaim())
  }

  #[inline]
  fn raw_poll_handle(&self) -> Option<usize> {
    forward!(self, |driver| driver.raw_poll_handle())
  }

  #[inline]
  fn local_wake(&self) -> LinuxWake {
    forward_variant!(self, LinuxWake, |driver| driver.local_wake())
  }
}
