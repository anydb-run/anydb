//! Cross-process `SharedPark` address wait/wake across macOS, Linux, Windows,
//! bare metal and Miri.
//!
//! Each platform uses public OS futex / wait-on-address primitives directly:
//! - macOS 14.4+: `<os/os_sync_wait_on_address.h>` resolved via `dlsym` (`__ulock_wait2` is forbidden)
//! - Linux: `SYS_futex` with `FUTEX_WAIT_BITSET` + monotonic deadline to avoid `EINTR` drift
//! - Windows: `WaitOnAddress` for `ProcessLocal`; the `ShmParkTable` bucket
//!   counter plus a session-local named semaphore for `CrossProcessShared`,
//!   because `WaitOnAddress` cannot cross process address spaces
//! - Miri: deterministic in-process table verified under Tree Borrows & Strict Provenance

#[cfg(feature = "std")]
use core::time::Duration;
use core::{
  ptr,
  sync::atomic::{AtomicU32, Ordering},
};

#[cfg(all(
  feature = "std",
  not(miri),
  not(target_os = "macos"),
  not(target_os = "linux")
))]
use hio_trait::{ErrorKind, IoError};
#[cfg(feature = "std")]
use hio_trait::{IoResult, SharedPark, SyncScope, WaitOutcome};
use hio_trait::{assert_align, assert_size};

#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
/// Low half of a `wait_cnt_li` word: waiters registered in the current epoch.
const WAITER_CNT_MASK: u32 = 0xFFFF;
#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
/// Shift from a `wait_cnt_li` word to its waiter epoch.
const WAITER_EPOCH_SHIFT: u32 = 16;
#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
/// High half of a `wait_cnt_li` word: the rotating wait epoch.
const WAITER_EPOCH_MASK: u32 = 0xFFFF;

#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
/// Packs `(epoch, cnt)` into one `wait_cnt_li` word, wrapping both halves.
#[inline]
const fn waiter_word(epoch: u32, cnt: u32) -> u32 {
  ((epoch & WAITER_EPOCH_MASK) << WAITER_EPOCH_SHIFT) | (cnt & WAITER_CNT_MASK)
}

#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
/// Splits a `wait_cnt_li` word into `(epoch, cnt)`.
#[inline]
const fn unpack_waiter(word: u32) -> (u32, u32) {
  (word >> WAITER_EPOCH_SHIFT, word & WAITER_CNT_MASK)
}

/// Stable hash of a region identifier and relative offset.
///
/// Both processes run the same fixed function over the same little-endian
/// bytes, so the bucket assignment never depends on a heap table or a random
/// seed.
#[inline]
fn region_bucket_hash(region_hash: u64, rel_offset: u64) -> u64 {
  let hash = ihash::fnv1a64(&region_hash.to_le_bytes());
  ihash::fnv1a64_update(hash, &rel_offset.to_le_bytes())
}

/// Fixed shared-memory synchronization table header (`ShmParkTable`).
#[repr(C, align(128))]
pub struct ShmParkTable<const BUCKET: usize = 64> {
  /// Structure magic word (`"HIOPARKT"` little-endian).
  pub magic: u64,
  /// Stable 64-bit `ihash` region identifier bound by the creator.
  pub region_hash: u64,
  /// Per-bucket waiter state partitioned into `BUCKET` slots for Windows fallback.
  ///
  /// Each word packs the rotating epoch in bits `16..32` and the current-epoch
  /// waiter count in bits `0..16`.
  pub wait_cnt_li: [AtomicU32; BUCKET],
}

assert_align!(ShmParkTable, 128);
assert_size!(ShmParkTable<4>, 128);

impl<const BUCKET: usize> ShmParkTable<BUCKET> {
  /// Table header magic (`"HIOPARKT"` little-endian).
  pub const MAGIC: u64 = 0x544B_5241_504F_4951;

  /// Initializes a fresh table header tagged with `region_hash`.
  pub fn init_in_place(&mut self, region_hash: u64) {
    self.magic = Self::MAGIC;
    self.region_hash = region_hash;
    for slot in &self.wait_cnt_li {
      slot.store(0, Ordering::Release);
    }
  }

  /// True once [`Self::init_in_place`] ran on this header.
  #[inline]
  pub fn is_initialized(&self) -> bool {
    self.magic == Self::MAGIC
  }

  /// Bucket of a region-relative atom offset.
  ///
  /// The `(region_hash, rel_offset)` pair is hashed so two processes mapping
  /// the same physical page to different virtual addresses still agree on the
  /// notification bucket, while unrelated regions stay apart. The seedless
  /// FNV-1a helper in `ihash` keeps the always-compiled fallback identical
  /// across processes.
  #[inline]
  pub fn bucket_of(&self, rel_offset: usize) -> usize {
    (region_bucket_hash(self.region_hash, rel_offset as u64) as usize) % BUCKET
  }
}

/// Borrowed shared-memory synchronization context binding `(table, base_addr)`.
///
/// On Windows the context also owns the named-semaphore handles it opens for
/// cross-process waits, so dropping it releases every handle instead of leaking
/// them into process-global state.
pub struct ShmParkCtx<'a, const BUCKET: usize = 64> {
  /// Pre-mapped table inside the shared region header.
  pub table: &'a ShmParkTable<BUCKET>,
  /// Base virtual address of the mapped shared region in the current process.
  pub base_addr: usize,
  /// Named-semaphore handles owned by this context.
  #[cfg(all(feature = "std", target_os = "windows", not(miri)))]
  sem: win_impl::SemCache,
}

impl<'a, const BUCKET: usize> ShmParkCtx<'a, BUCKET> {
  /// Binds a context to a region table and this process's mapping base.
  #[inline]
  pub fn new(table: &'a ShmParkTable<BUCKET>, base_addr: usize) -> Self {
    Self {
      table,
      base_addr,
      #[cfg(all(feature = "std", target_os = "windows", not(miri)))]
      sem: win_impl::SemCache::new(),
    }
  }

  /// Relative byte offset of `atom` within this shared mapping.
  #[inline]
  pub fn rel_offset(&self, atom: &AtomicU32) -> Option<usize> {
    ptr::from_ref(atom).addr().checked_sub(self.base_addr)
  }
}

/// Context-bound driver: `ProcessLocal` waits on the mapped address, while on
/// Windows `CrossProcessShared` routes through the region's [`ShmParkTable`]
/// and a session-level named semaphore so unrelated virtual addresses in two
/// processes still notify the same bucket.
///
/// On POSIX and Miri every scope forwards to [`OsSharedPark`] unchanged.
#[cfg(feature = "std")]
impl<const BUCKET: usize> SharedPark for ShmParkCtx<'_, BUCKET> {
  fn wait_u32(
    &self,
    scope: SyncScope,
    atom: &AtomicU32,
    expected: u32,
    timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome> {
    #[cfg(all(target_os = "windows", not(miri)))]
    let outcome = match scope {
      SyncScope::ProcessLocal => win_impl::wait_local_u32(atom, expected, timeout),
      SyncScope::CrossProcessShared => win_impl::wait_shared_u32(self, atom, expected, timeout),
    };
    #[cfg(not(all(target_os = "windows", not(miri))))]
    let outcome = OsSharedPark.wait_u32(scope, atom, expected, timeout);
    outcome
  }

  fn wake_one(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    #[cfg(all(target_os = "windows", not(miri)))]
    let res = match scope {
      SyncScope::ProcessLocal => {
        win_impl::wake_local(atom, false);
        Ok(())
      }
      SyncScope::CrossProcessShared => win_impl::wake_shared(self, atom, false),
    };
    #[cfg(not(all(target_os = "windows", not(miri))))]
    let res = OsSharedPark.wake_one(scope, atom);
    res
  }

  fn wake_all(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    #[cfg(all(target_os = "windows", not(miri)))]
    let res = match scope {
      SyncScope::ProcessLocal => {
        win_impl::wake_local(atom, true);
        Ok(())
      }
      SyncScope::CrossProcessShared => win_impl::wake_shared(self, atom, true),
    };
    #[cfg(not(all(target_os = "windows", not(miri))))]
    let res = OsSharedPark.wake_all(scope, atom);
    res
  }
}

/// Cross-platform stateless wait-on-address driver implementing [`SharedPark`].
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, Default)]
pub struct OsSharedPark;

#[cfg(feature = "std")]
impl SharedPark for OsSharedPark {
  fn wait_u32(
    &self,
    scope: SyncScope,
    atom: &AtomicU32,
    expected: u32,
    timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome> {
    #[cfg(miri)]
    {
      let _ = scope;
      miri_impl::wait_u32(atom, expected, timeout)
    }
    #[cfg(all(target_os = "macos", not(miri)))]
    {
      mac_impl::wait_u32(scope, atom, expected, timeout)
    }
    #[cfg(all(target_os = "linux", not(miri)))]
    {
      linux_impl::wait_u32(scope, atom, expected, timeout)
    }
    #[cfg(all(target_os = "windows", not(miri)))]
    {
      match scope {
        // `WaitOnAddress` sees every thread of this process, whatever address the
        // shared page is mapped at here, so a process-local scope needs no table.
        SyncScope::ProcessLocal => win_impl::wait_local_u32(atom, expected, timeout),
        // A cross-process scope needs the region-bound [`ShmParkCtx`], which a
        // stateless driver cannot provide.
        SyncScope::CrossProcessShared => Err(IoError::new(ErrorKind::Unsupported)),
      }
    }
    #[cfg(all(
      not(miri),
      not(target_os = "macos"),
      not(target_os = "linux"),
      not(target_os = "windows")
    ))]
    {
      let _ = scope;
      Err(IoError::new(ErrorKind::Unsupported))
    }
  }

  fn wake_one(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    #[cfg(miri)]
    {
      let _ = scope;
      miri_impl::wake_one(atom)
    }
    #[cfg(all(target_os = "macos", not(miri)))]
    {
      mac_impl::wake_one(scope, atom)
    }
    #[cfg(all(target_os = "linux", not(miri)))]
    {
      linux_impl::wake_one(scope, atom)
    }
    #[cfg(all(target_os = "windows", not(miri)))]
    {
      match scope {
        SyncScope::ProcessLocal => {
          win_impl::wake_local(atom, false);
          Ok(())
        }
        SyncScope::CrossProcessShared => Err(IoError::new(ErrorKind::Unsupported)),
      }
    }
    #[cfg(all(
      not(miri),
      not(target_os = "macos"),
      not(target_os = "linux"),
      not(target_os = "windows")
    ))]
    {
      let _ = (scope, atom);
      Err(IoError::new(ErrorKind::Unsupported))
    }
  }

  fn wake_all(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()> {
    #[cfg(miri)]
    {
      let _ = scope;
      miri_impl::wake_all(atom)
    }
    #[cfg(all(target_os = "macos", not(miri)))]
    {
      mac_impl::wake_all(scope, atom)
    }
    #[cfg(all(target_os = "linux", not(miri)))]
    {
      linux_impl::wake_all(scope, atom)
    }
    #[cfg(all(target_os = "windows", not(miri)))]
    {
      match scope {
        SyncScope::ProcessLocal => {
          win_impl::wake_local(atom, true);
          Ok(())
        }
        SyncScope::CrossProcessShared => Err(IoError::new(ErrorKind::Unsupported)),
      }
    }
    #[cfg(all(
      not(miri),
      not(target_os = "macos"),
      not(target_os = "linux"),
      not(target_os = "windows")
    ))]
    {
      let _ = (scope, atom);
      Err(IoError::new(ErrorKind::Unsupported))
    }
  }
}

#[cfg(all(
  feature = "std",
  target_os = "windows",
  any(not(miri), feature = "test-support")
))]
pub(crate) mod wait_time;

#[cfg(all(feature = "std", target_os = "windows", not(miri)))]
pub(crate) mod win_impl;

#[cfg(all(feature = "std", target_os = "macos", not(miri)))]
pub(crate) mod mac_impl;

#[cfg(all(feature = "std", target_os = "linux", not(miri)))]
pub(crate) mod linux_impl;

#[cfg(all(
  feature = "std",
  any(
    miri,
    target_os = "macos",
    not(any(target_os = "linux", target_os = "windows"))
  )
))]
pub(crate) mod fallback_impl;

#[cfg(all(feature = "std", miri))]
pub(crate) use fallback_impl as miri_impl;
