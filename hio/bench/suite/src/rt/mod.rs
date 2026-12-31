//! Runtime adapters and their scenario registration.

#[cfg(target_os = "linux")]
use std::sync::OnceLock;

#[cfg(not(target_os = "linux"))]
use crate::lib_meta;
#[cfg(feature = "bench-compio")]
use crate::lib_meta::META_COMPIO;
#[cfg(all(target_os = "linux", feature = "bench-monoio"))]
use crate::lib_meta::META_MONOIO;
#[cfg(feature = "bench-smol")]
use crate::lib_meta::META_SMOL;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::{META_TOKIO_CT, META_TOKIO_MT};
use crate::{Registry, RowMeta, case, lib_meta::META_HIO_EXEC};

pub(crate) mod hio_rt;

#[cfg(feature = "bench-compio")]
pub(crate) mod compio_rt;

#[cfg(feature = "bench-smol")]
pub(crate) mod smol_rt;

#[cfg(feature = "bench-tokio")]
pub(crate) mod tokio_rt;

#[cfg(any(feature = "bench-tls", feature = "bench-dns"))]
pub(crate) mod tokio_solo;

#[cfg(all(target_os = "linux", feature = "bench-monoio"))]
pub(crate) mod linux_rt;

/// Words of `struct io_uring_params` the kernel writes.
///
/// The struct is 120 bytes on every kernel that has the syscall; libc does not
/// export the type on Linux, so the size is pinned here.
#[cfg(target_os = "linux")]
const URING_PARAMS_WORD_CNT: usize = 30;

/// `true` when the kernel provides `io_uring`, which the `compio` and `monoio`
/// adapters require.
///
/// Those adapters build their runtime while the registry is assembled, so a
/// kernel without `io_uring_setup` (Linux before 5.1) must register them as
/// unavailable instead of aborting the whole run. The probe calls the syscall
/// itself and closes the ring, so no runtime constructor can trap on such a
/// kernel; other platforms answer `true`.
pub(crate) fn io_uring_ok() -> bool {
  #[cfg(target_os = "linux")]
  {
    static OK: OnceLock<bool> = OnceLock::new();
    *OK.get_or_init(|| {
      // A kernel without `io_uring_setup` (Linux before 5.1) returns `ENOSYS`
      // before writing; a container or Android sandbox that blocks it returns
      // `EPERM`/`EACCES`. Both mean the uring adapters must be skipped, and none
      // of these write the params buffer.
      let mut param_word_li = [0u32; URING_PARAMS_WORD_CNT];
      // SAFETY: `params` is a writable, correctly sized buffer and the syscall
      // only reads the entry count besides filling it.
      let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, 8u32, param_word_li.as_mut_ptr()) };
      if fd < 0 {
        return false;
      }
      // SAFETY: a non-negative return is a fresh fd owned by this probe.
      unsafe { libc::close(fd as libc::c_int) };
      true
    })
  }
  #[cfg(not(target_os = "linux"))]
  {
    true
  }
}

/// Reactor the real `hio::Runtime` picks below its userspace scheduler.
#[cfg(target_os = "linux")]
#[inline]
pub(crate) fn hio_reactor() -> &'static str {
  if io_uring_ok() { "io_uring" } else { "epoll" }
}

/// Reactor the real `hio::Runtime` picks below its userspace scheduler.
#[cfg(not(target_os = "linux"))]
#[inline]
pub(crate) fn hio_reactor() -> &'static str {
  lib_meta::os_reactor()
}

/// Registers every runtime-generic scenario on every available adapter.
pub fn reg(reg: &mut Registry) {
  // `hio` selects `io_uring` or `epoll` inside its own runtime, so every
  // `HioCore` seat is available on any Linux kernel.
  reg.set_available(true);
  reg.set_meta(META_HIO_EXEC);
  case::spawn_timer::reg::<hio_rt::HioCore>(reg);
  #[cfg(feature = "bench-tokio")]
  {
    reg.set_meta(META_TOKIO_CT);
    case::spawn_timer::reg::<tokio_rt::TokioCt>(reg);
    reg.set_meta(META_TOKIO_MT);
    case::spawn_timer::reg::<tokio_rt::TokioMt>(reg);
  }
  #[cfg(feature = "bench-smol")]
  {
    reg.set_meta(META_SMOL);
    case::spawn_timer::reg::<smol_rt::SmolRt>(reg);
  }
  reg.uring_group(|reg| {
    #[cfg(feature = "bench-compio")]
    {
      reg.set_meta(META_COMPIO);
      case::spawn_timer::reg::<compio_rt::CompioRt>(reg);
    }
    #[cfg(all(target_os = "linux", feature = "bench-monoio"))]
    {
      reg.set_meta(META_MONOIO);
      case::spawn_timer::reg::<linux_rt::MonoioRt>(reg);
    }
  });
  reg.set_meta(RowMeta::default());
}
