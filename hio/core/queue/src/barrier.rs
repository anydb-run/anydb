//! Cross-platform memory barriers for lock-free wake edge checks.
//!
//! The asymmetric pair [`heavy_barrier`] / [`light_barrier`] lets a cold waiter
//! flush every process thread with one `SYS_membarrier` (Linux) or
//! `FlushProcessWriteBuffers` (Windows) call, keeping the hot wake check free of
//! hardware StoreLoad fences. [`park_fence`] closes a wait-state publication
//! before the following queue recheck when no asymmetric pair is involved.
//!
//! The queues and channels publish with `Release` stores/RMWs and probe with
//! `Acquire` loads, then close the wake edge with this asymmetric pair: a hot
//! producer runs [`light_barrier`] before its wait-state probe, while the cold
//! waiter publishes its registration, runs [`heavy_barrier`] and only then
//! rechecks the queue (see `hio_queue::park::Doorbell` and `hio_chan::ChanShared`).
//! On Linux/Windows with the expedited membarrier registered that costs no
//! per-message hardware fence; elsewhere [`light_barrier`] degrades to
//! `fence(SeqCst)`.
//!
//! Both protocols need one property from the target: a release store must be
//! ordered before a later acquire load (`rcsc_ordered`). ARMv8 gives that for
//! free, so every edge there collapses to a compiler fence; x86-64 does not, so
//! its symmetric protocol keeps `mfence`.

#[cfg(feature = "std")]
use core::sync::atomic::AtomicU32;
use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering, compiler_fence, fence};

/// True when the target orders a release store before a later acquire load.
///
/// ARMv8 (`aarch64`, `arm64ec`) provides RCsc ordering for `STLR`/`LDAR`, which
/// is exactly the Dekker property every wake edge here needs: a `Release` store
/// followed by an `Acquire` load cannot be observed out of order. The compiler
/// may still reorder the pair, so the edge costs a `compiler_fence(SeqCst)` and
/// no hardware fence at all. x86-64 is TSO and allows that reordering, and
/// Miri models the abstract C++ ordering without the RCsc rule, and `+rcpc`
/// (`aarch64` v8.3+ / Apple Silicon) lowers `Ordering::Acquire` to `LDAPR`
/// (RCpc), which can reorder behind `STLR`, so both keep a real `fence(SeqCst)`.
#[inline]
const fn rcsc_ordered() -> bool {
  cfg!(all(
    any(target_arch = "aarch64", target_arch = "arm64ec"),
    not(target_feature = "rcpc"),
    not(miri)
  ))
}

#[cfg(all(feature = "std", target_os = "linux", not(miri)))]
mod sys_impl {
  use core::sync::atomic::{Ordering, compiler_fence, fence};
  use std::sync::OnceLock;

  use libc::{SYS_membarrier, c_int, syscall};

  use super::rcsc_ordered;

  const MEMBARRIER_CMD_PRIVATE_EXPEDITED: c_int = 8;
  const MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED: c_int = 16;

  static EXPEDITED_OK: OnceLock<bool> = OnceLock::new();

  #[inline]
  fn is_registered() -> bool {
    *EXPEDITED_OK.get_or_init(|| {
      // SAFETY: `SYS_membarrier` with `MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED` takes no pointers.
      let rc = unsafe { syscall(SYS_membarrier, MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED, 0) };
      rc == 0
    })
  }

  #[inline]
  pub(super) fn heavy_barrier() {
    if is_registered() {
      // SAFETY: registered above for private expedited process-wide membarrier.
      let rc = unsafe { syscall(SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0) };
      if rc == 0 {
        compiler_fence(Ordering::SeqCst);
        return;
      }
    }
    fence(Ordering::SeqCst);
  }

  #[inline]
  pub(super) fn light_barrier() {
    if is_registered() || rcsc_ordered() {
      compiler_fence(Ordering::SeqCst);
    } else {
      fence(Ordering::SeqCst);
    }
  }

  #[inline]
  pub(super) fn light_free() -> bool {
    is_registered() || rcsc_ordered()
  }
}

#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
mod sys_impl {
  use core::sync::atomic::{Ordering, compiler_fence};

  #[link(name = "kernel32")]
  unsafe extern "system" {
    fn FlushProcessWriteBuffers();
  }

  #[inline]
  pub(super) fn heavy_barrier() {
    // SAFETY: documented kernel32 API flushing write buffers across all local threads.
    unsafe { FlushProcessWriteBuffers() };
    compiler_fence(Ordering::SeqCst);
  }

  #[inline]
  pub(super) fn light_barrier() {
    compiler_fence(Ordering::SeqCst);
  }

  #[inline]
  pub(super) fn light_free() -> bool {
    true
  }
}

#[cfg(any(
  miri,
  not(feature = "std"),
  all(feature = "std", not(target_os = "linux"), not(target_os = "windows"))
))]
mod sys_impl {
  use core::sync::atomic::{Ordering, compiler_fence, fence};

  use super::rcsc_ordered;

  #[inline]
  pub(super) fn heavy_barrier() {
    fence(Ordering::SeqCst);
  }

  #[inline]
  pub(super) fn light_barrier() {
    if rcsc_ordered() {
      compiler_fence(Ordering::SeqCst);
    } else {
      fence(Ordering::SeqCst);
    }
  }

  #[inline]
  pub(super) fn light_free() -> bool {
    rcsc_ordered()
  }
}

/// Reports whether the asymmetric [`light_barrier`] half costs no hardware fence here.
///
/// `true` once the platform can publish a wait-state check without a `StoreLoad`
/// fence (Linux with the expedited `membarrier` registered, Windows via the
/// kernel call kept on the cold side only), `false` where [`light_barrier`]
/// degrades to `fence(SeqCst)`. A caller that has to choose between the
/// asymmetric pair and the symmetric SC protocol uses this to decide: the
/// asymmetric pair wins per message exactly when the light half is free, and
/// otherwise both protocols cost one fence per message while the asymmetric one
/// adds a second fence to the cold path.
#[inline]
pub fn light_barrier_free() -> bool {
  sys_impl::light_free()
}

/// Heavy asymmetric barrier executed by the parking / slow edge before rechecking the queue.
///
/// Forces a process-wide hardware ordering across all threads in the process on Linux
/// (`SYS_membarrier`) and Windows (`FlushProcessWriteBuffers`), or emits `fence(SeqCst)`
/// elsewhere.
#[inline]
pub fn heavy_barrier() {
  sys_impl::heavy_barrier();
}

/// Light asymmetric barrier executed by the hot check path (`send` / `recv` wakeup test).
///
/// Emits `compiler_fence(SeqCst)` (zero hardware fence instructions) when paired with an
/// active asymmetric [`heavy_barrier`], or `fence(SeqCst)` on symmetric targets and Miri.
#[inline]
pub fn light_barrier() {
  sys_impl::light_barrier();
}

/// Orders a wait-state publication before the following queue recheck.
///
/// Cold parking edge: one hardware `SeqCst` fence between the registration store
/// and the acquire load of the recheck, so a producer that missed the registration
/// is guaranteed to be seen by that recheck. Never executed per message on the
/// asymmetric (`heavy_barrier` / `light_barrier`) protocol.
#[inline]
pub fn park_fence() {
  sc_fence();
}

/// Hardware `SeqCst` fence closing the Dekker store-load edge of the SC wake protocol.
///
/// SC-mode wait registries (`WaitReg::sc`) pair this fence on both sides instead
/// of the asymmetric [`heavy_barrier`] / [`light_barrier`] pair: the hot producer
/// runs it between publishing the item and probing the wait state, and the cold
/// async waiter runs it between publishing its registration and rechecking the
/// queue. On x86_64 this is `mfence` and on aarch64 `dmb ish`, tens of cycles
/// instead of a process-wide `membarrier` / `FlushProcessWriteBuffers` IPI.
#[inline]
pub fn sc_fence() {
  fence(Ordering::SeqCst);
}

/// Wake-edge fence of the symmetric SC protocol.
///
/// Sound wherever every publish on the edge is a `Release` store or RMW and
/// every probe an `Acquire` load, which is what the queues and wait registries
/// do. `rcsc_ordered` targets then only need to stop the compiler from moving
/// the probe before the publish, so this is a `compiler_fence(SeqCst)` with no
/// hardware fence; TSO and abstract-machine targets keep [`sc_fence`].
#[inline]
pub fn sc_edge() {
  if rcsc_ordered() {
    compiler_fence(Ordering::SeqCst);
  } else {
    sc_fence();
  }
}

/// Closes the Dekker edge right after a `SeqCst` read-modify-write on the waiter side.
///
/// On `x86` / `x86_64` the preceding `LOCK`-prefixed `SeqCst` RMW already drains
/// the store buffer as a full hardware barrier, so a compiler fence suffices;
/// `rcsc_ordered` targets order the RMW before the following load for free, so
/// they need one too. Miri and targets without either property emit a full
/// `SeqCst` fence.
#[inline]
pub fn sc_fence_after_rmw() {
  if rcsc_ordered() {
    compiler_fence(Ordering::SeqCst);
  } else {
    #[cfg(all(any(target_arch = "x86", target_arch = "x86_64"), not(miri)))]
    compiler_fence(Ordering::SeqCst);
    #[cfg(not(all(any(target_arch = "x86", target_arch = "x86_64"), not(miri))))]
    fence(Ordering::SeqCst);
  }
}

/// Loads `atom` under the symmetric SC edge after a push that already executed
/// its synchronizing RMW (`SeqCst` RMW on x86/Miri, or `Release` RMW paired with
/// an RCsc `LDAR` load on AArch64/ARM64EC).
#[inline]
pub fn sc_probe_after_rmw_u8(atom: &AtomicU8) -> u8 {
  #[cfg(all(any(target_arch = "x86", target_arch = "x86_64"), not(miri)))]
  {
    compiler_fence(Ordering::SeqCst);
    atom.load(Ordering::Acquire)
  }
  #[cfg(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri)))]
  {
    compiler_fence(Ordering::SeqCst);
    atom.load(Ordering::SeqCst)
  }
  #[cfg(not(all(
    any(
      target_arch = "x86",
      target_arch = "x86_64",
      target_arch = "aarch64",
      target_arch = "arm64ec"
    ),
    not(miri)
  )))]
  {
    fence(Ordering::SeqCst);
    atom.load(Ordering::Acquire)
  }
}

/// Loads `atom` under the asymmetric light edge after a queue push RMW.
///
/// Elides hardware barriers whenever `sys_impl::light_free` holds, and
/// otherwise falls back to [`sc_probe_after_rmw_u8`] (`LDAR` on `+rcpc` ARM64,
/// compiler-only on x86 after a `LOCK`-prefixed RMW).
#[inline]
pub fn light_probe_after_rmw_u8(atom: &AtomicU8) -> u8 {
  if sys_impl::light_free() {
    #[cfg(not(miri))]
    compiler_fence(Ordering::SeqCst);
    return atom.load(Ordering::Acquire);
  }
  sc_probe_after_rmw_u8(atom)
}

/// Generates an asymmetric-light Dekker probe load that pairs with a prior `Release`
/// store or RMW. On AArch64/ARM64EC (`not(miri)`), when no free asymmetric barrier is
/// active, an `Ordering::SeqCst` load (`LDAR`) stays RCsc-ordered behind `STLR` even
/// under `+rcpc`, avoiding a standalone `dmb ish` hardware fence.
macro_rules! def_light_probe_fn {
  ($vis:vis, $name:ident, $atom_ty:ty, $val_ty:ty) => {
    /// Closes the asymmetric light edge after a `Release` publish and loads `atom`.
    #[inline]
    $vis fn $name(atom: &$atom_ty) -> $val_ty {
      if sys_impl::light_free() {
        #[cfg(not(miri))]
        compiler_fence(Ordering::SeqCst);
        return atom.load(Ordering::Acquire);
      }
      #[cfg(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri)))]
      {
        compiler_fence(Ordering::SeqCst);
        atom.load(Ordering::SeqCst)
      }
      #[cfg(not(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri))))]
      {
        fence(Ordering::SeqCst);
        atom.load(Ordering::Acquire)
      }
    }
  };
}

/// Generates a symmetric-SC Dekker probe load that pairs with a prior `Release` store
/// or RMW.
macro_rules! def_sc_probe_fn {
  ($vis:vis, $name:ident, $atom_ty:ty, $val_ty:ty) => {
    /// Closes the symmetric SC edge after a `Release` publish and loads `atom`.
    #[inline]
    $vis fn $name(atom: &$atom_ty) -> $val_ty {
      #[cfg(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri)))]
      {
        compiler_fence(Ordering::SeqCst);
        atom.load(Ordering::SeqCst)
      }
      #[cfg(not(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri))))]
      {
        sc_edge();
        atom.load(Ordering::Acquire)
      }
    }
  };
}

def_light_probe_fn!(pub, light_probe_u8, AtomicU8, u8);
def_sc_probe_fn!(pub, sc_probe_u8, AtomicU8, u8);
def_sc_probe_fn!(pub(crate), sc_probe_usize, AtomicUsize, usize);
// The only caller is `Doorbell`, which lives behind the `std` gate.
#[cfg(feature = "std")]
def_light_probe_fn!(pub(crate), light_probe_u32, AtomicU32, u32);
