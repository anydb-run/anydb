//! Cross-process lock-free shared-memory rings, seqlock slabs and wait-on-address synchronization.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(feature = "shm")]
use core::mem::{align_of, size_of};

#[cfg(all(feature = "std", unix, miri))]
use libc as _;

// Only the modules an external crate names as a path (`hio_queue::backoff::`,
// `hio_queue::barrier::`, `hio_queue::park::`, `hio_queue::spin_stat::`) stay
// public. Every other implementation module is reachable through the flat
// re-exports below, which are the primary API.
mod awake;
pub mod backoff;
pub mod barrier;
mod cross;
#[cfg(feature = "shm")]
mod error;
mod heap;
mod lap;
mod mpmc_ring;
mod mpsc_ring;
mod one;
#[cfg(feature = "std")]
mod oneshot;
mod pad;
#[cfg(feature = "std")]
pub mod park;
mod park_shared;
mod permit_quota;
mod raw;
mod retire_slot;
mod seg_mpmc;
#[cfg(feature = "std")]
mod seg_mpmc_shard;
mod seg_mpsc;
#[cfg(feature = "std")]
mod seg_mpsc_shard;
#[cfg(feature = "std")]
mod seg_shard;
mod seg_spare;
mod seg_spsc;
#[cfg(feature = "shm")]
mod shm_ring;
#[cfg(feature = "shm")]
mod shm_slab;
#[cfg(feature = "shm")]
mod shm_util;
mod sleep_gate;
mod spin_mutex;
#[cfg(feature = "spin-stats")]
pub mod spin_stat;
mod spsc_ring;
mod turn_ring;
#[cfg(feature = "std")]
mod worker_channel;

/// Stable FNV-1a fingerprint of a list of `u32` layout words.
///
/// The shared-memory headers bind the element layout and geometry with this
/// word. The single-source seedless implementation in `ihash` keeps the
/// fingerprint identical in every process that maps the region.
#[cfg(feature = "shm")]
#[inline]
pub(crate) fn layout_hash(part_li: &[u32]) -> u64 {
  let mut hash = ihash::FNV1A64_OFFSET;
  for part in part_li {
    hash = ihash::fnv1a64_update(hash, &part.to_le_bytes());
  }
  hash
}

/// Casts an aligned mutable byte pointer to `*mut T` after checking alignment.
#[cfg(feature = "shm")]
#[inline]
pub fn cast_aligned_mut<T>(ptr: *mut u8) -> *mut T {
  debug_assert!(ptr.addr().is_multiple_of(align_of::<T>()));
  ptr.cast::<T>()
}

/// Casts an aligned constant byte pointer to `*const T` after checking alignment.
#[cfg(feature = "shm")]
#[inline]
pub fn cast_aligned_const<T>(ptr: *const u8) -> *const T {
  debug_assert!(ptr.addr().is_multiple_of(align_of::<T>()));
  ptr.cast::<T>()
}

/// Rounds `val` up to the next multiple of `align`, or `None` on overflow.
#[cfg(feature = "shm")]
#[inline]
pub(crate) const fn align_up(val: usize, align: usize) -> Option<usize> {
  let rem = val % align;
  if rem == 0 {
    Some(val)
  } else {
    val.checked_add(align - rem)
  }
}

/// Byte size and alignment of `T`, both narrowed to the shared header format.
#[cfg(feature = "shm")]
#[inline]
pub(crate) fn elem_size_align<T>() -> Result<(u32, u32), error::ShmError> {
  let elem_size = u32::try_from(size_of::<T>()).map_err(|_| error::ShmError::InvalidCap)?;
  let elem_align = u32::try_from(align_of::<T>()).map_err(|_| error::ShmError::InvalidCap)?;
  Ok((elem_size, elem_align))
}

// The flat root names re-exported below are the primary API of this crate.
pub use awake::{AwakeFlag, CoalescedWake, WakeGate};
pub use backoff::{Backoff, BackoffCfg};
pub use cross::{AtomicRefWord, IdSeq, SharedMpscSeg};
#[cfg(feature = "shm")]
pub use error::ShmError;
pub use heap::trim_process_heap;
pub use mpmc_ring::MpmcRing;
pub use mpsc_ring::MpscRing;
pub use one::{OneMpmc, OneMpsc, OneSpsc};
#[cfg(feature = "std")]
pub use oneshot::{
  OneshotExt, OneshotKernel, OneshotRx, OneshotTx, OneshotWaker, RawOneshotPair, RawOneshotTx,
  RecvErr, RecvTimeoutErr as OneshotRecvTimeoutErr, RxCore, TryRecvErr, oneshot,
  oneshot_from_kernel,
};
pub use pad::CachePad;
#[cfg(feature = "std")]
pub use park_shared::OsSharedPark;
pub use park_shared::{ShmParkCtx, ShmParkTable};
pub use permit_quota::{PermitQuota, PermitWaiter};
pub use raw::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue};
pub use retire_slot::RetireSlot;
pub use seg_mpmc::MpmcSeg;
#[cfg(feature = "std")]
pub use seg_mpmc_shard::MpmcShardSeg;
pub use seg_mpsc::MpscSeg;
#[cfg(feature = "std")]
pub use seg_mpsc_shard::MpscShardSeg;
pub use seg_spsc::SpscSeg;
#[cfg(feature = "shm")]
pub use shm_ring::{ShmMpscRing, ShmSpscRing};
#[cfg(feature = "shm")]
pub use shm_slab::{
  SHM_GEN_MAX, ShmHandle, ShmPagedSlab, ShmPlain, ShmSlabHdr, TAG_LIVE, TAG_RETIRED,
};
pub use sleep_gate::{STATE_ARMED, STATE_IDLE, STATE_PENDING, STATE_SIGNALED, SleepGate};
pub use spin_mutex::{SpinMutex, SpinMutexGuard};
pub use spsc_ring::{LazySpscRing, SpscRing};
#[cfg(feature = "std")]
pub use worker_channel::SpscWorkerChannel;

#[cfg(all(feature = "test-support", feature = "std", feature = "shm"))]
#[doc(hidden)]
pub mod __test_shm {
  pub use crate::{
    cast_aligned_const, cast_aligned_mut,
    shm_ring::{CONS_LINE_OFF, PROD_LINE_OFF, RING_MAGIC, RING_VERSION, ShmRingHdr},
  };
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_heap {
  use crate::heap::trim_call_count as heap_trim_call_count;

  pub fn trim_call_count() -> usize {
    heap_trim_call_count()
  }
}

#[cfg(all(
  feature = "test-support",
  feature = "std",
  any(
    miri,
    target_os = "macos",
    not(any(target_os = "linux", target_os = "windows"))
  )
))]
#[doc(hidden)]
pub mod __test_fallback {
  use core::{ptr, sync::atomic::AtomicU32, time::Duration};

  use hio_trait::{IoResult, WaitOutcome};

  use crate::park_shared::fallback_impl;

  pub fn bucket_id(atom: &AtomicU32) -> usize {
    ptr::from_ref(fallback_impl::bucket_of(atom)).addr()
  }

  pub fn waiter_cnt(atom: &AtomicU32) -> usize {
    fallback_impl::bucket_of(atom).waiter_cnt()
  }

  pub fn wait_u32(
    atom: &AtomicU32,
    expected: u32,
    timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome> {
    fallback_impl::wait_u32(atom, expected, timeout)
  }

  pub fn wake_one(atom: &AtomicU32) -> IoResult<()> {
    fallback_impl::wake_bucket(atom);
    Ok(())
  }

  pub fn wake_all(atom: &AtomicU32) -> IoResult<()> {
    fallback_impl::wake_bucket(atom);
    Ok(())
  }
}

#[cfg(feature = "std")]
mod deadline {
  use core::time::Duration;
  use std::time::Instant;

  /// Deadline `dur` after `now`, clamped to the representable far future.
  ///
  /// `Instant` has no saturating arithmetic on stable, and a `Duration::MAX`
  /// timeout must still expire instead of silently blocking forever.
  #[inline]
  #[must_use]
  pub fn deadline_after(now: Instant, dur: Duration) -> Instant {
    if let Some(dl) = now.checked_add(dur) {
      return dl;
    }
    let mut secs = 1_u64 << 33;
    while secs > 0 {
      if let Some(dl) = now.checked_add(Duration::from_secs(secs)) {
        return dl;
      }
      secs >>= 1;
    }
    now
  }
}

#[cfg(feature = "std")]
pub use deadline::deadline_after;
