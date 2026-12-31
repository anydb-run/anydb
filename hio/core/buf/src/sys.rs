//! Private operating-system calls used by the buffer types.
//!
//! This module gathers the `#[cfg]` gates of the OS system calls, so the rest
//! of the source stays platform neutral.

use alloc::alloc::{Layout, handle_alloc_error};
#[cfg(any(miri, not(any(unix, windows))))]
use alloc::alloc::{alloc_zeroed, dealloc};
#[cfg(all(any(unix, windows), not(miri)))]
use core::ptr;
#[cfg(any(miri, not(any(unix, windows))))]
use core::ptr::NonNull;
#[cfg(all(feature = "std", unix, not(miri)))]
use std::sync::OnceLock;

use crate::ALIGN_4K;

/// Base page size the kernel maps, protects and reclaims whole spans with.
///
/// [`ALIGN_4K`] is the direct-I/O alignment and can be smaller than the base
/// page (16 KiB on Apple silicon, 64 KiB on some arm64 Linux), so a reclaim span
/// must be rounded with this size instead.
pub(crate) fn page_byte() -> usize {
  #[cfg(all(feature = "std", unix, not(miri)))]
  {
    // Every caller asks for the same process-wide constant, so the `sysconf`
    // answer is resolved once instead of on every buffer reclaim.
    static PAGE_BYTE: OnceLock<usize> = OnceLock::new();
    *PAGE_BYTE.get_or_init(page_byte_uncached)
  }
  #[cfg(not(all(feature = "std", unix, not(miri))))]
  {
    page_byte_uncached()
  }
}

/// Queries the base page size without any caching.
#[cfg(all(unix, not(miri)))]
fn page_byte_uncached() -> usize {
  // POSIX guarantees `_SC_PAGESIZE` is a supported name returning a positive
  // page size, so the value needs no range check.
  // SAFETY: `sysconf` reads a process-wide constant and has no preconditions.
  unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize }
}

/// Base page size of a target that has no `sysconf`.
#[cfg(not(all(unix, not(miri))))]
fn page_byte_uncached() -> usize {
  // Windows maps 4 KiB pages, Miri models the same, and the bare-metal
  // fallback allocates 4 KB-aligned chunks, so the 4 KB alignment is already
  // the base page there.
  ALIGN_4K
}

/// Direct-I/O alignment implied by a base page of `page` bytes.
///
/// The base page is never smaller than [`ALIGN_4K`] on a supported target, but
/// taking the larger value keeps the contract explicit: direct I/O needs at
/// least the 4 KB alignment and at least one whole base page.
#[inline]
pub(crate) fn io_align_with(page: usize) -> usize {
  ALIGN_4K.max(page)
}

/// Rounds `len` up to the next multiple of `page`.
///
/// A `len` whose rounded value is not representable saturates at `usize::MAX`
/// instead of wrapping, so a caller that maps memory still rejects it through
/// its own layout check.
#[inline]
pub(crate) fn round_up_with(len: usize, page: usize) -> usize {
  len.checked_next_multiple_of(page).unwrap_or(usize::MAX)
}

/// Rounds `len` down to the previous multiple of `page`.
#[inline]
pub(crate) fn round_down_with(len: usize, page: usize) -> usize {
  len - len % page
}

/// Maps one page-aligned chunk described by `layout`.
///
/// Returns a non-null pointer owned by the caller. The whole chunk reads as
/// zero until it is written, because the kernel only maps zero-filled anonymous
/// pages on first touch and the fallback allocator zeroes as well. An
/// out-of-memory condition aborts through [`handle_alloc_error`], so the result
/// never needs a null check.
///
/// # Safety
///
/// `layout.size()` must be non-zero.
pub(crate) unsafe fn alloc_chunk(layout: Layout) -> *mut u8 {
  let byte_len = layout.size();
  debug_assert!(byte_len > 0, "a chunk needs at least one byte");
  #[cfg(all(unix, not(miri)))]
  {
    use libc::{MAP_ANON, MAP_FAILED, MAP_PRIVATE, PROT_READ, PROT_WRITE, mmap};

    // SAFETY: a private anonymous mapping backed by no descriptor, with the
    // length and access flags the kernel expects; a failure is reported through
    // `MAP_FAILED` instead of a dangling pointer.
    let raw = unsafe {
      mmap(
        ptr::null_mut(),
        byte_len,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANON,
        -1,
        0,
      )
    };
    if raw == MAP_FAILED || raw.is_null() {
      handle_alloc_error(layout);
    }
    raw.cast::<u8>()
  }
  #[cfg(all(windows, not(miri)))]
  {
    use windows_sys::Win32::System::Memory::{
      MEM_COMMIT, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc,
    };

    // SAFETY: the kernel picks the address because the hint is null, and the
    // commit and reserve flags match the page-rounded length below.
    let raw = unsafe {
      VirtualAlloc(
        ptr::null(),
        byte_len,
        MEM_COMMIT | MEM_RESERVE,
        PAGE_READWRITE,
      )
    };
    if raw.is_null() {
      handle_alloc_error(layout);
    }
    raw.cast::<u8>()
  }
  #[cfg(any(miri, not(any(unix, windows))))]
  {
    // Miri and a bare-metal global allocator both serve this path: `alloc_zeroed`
    // zeroes the bytes exactly like the anonymous pages a kernel maps.
    // SAFETY: `layout` has a non-zero size, which is the only precondition of
    // `alloc_zeroed`.
    let raw = unsafe { alloc_zeroed(layout) };
    let Some(ptr) = NonNull::new(raw) else {
      handle_alloc_error(layout);
    };
    ptr.as_ptr()
  }
}

/// Releases a chunk returned by [`alloc_chunk`].
///
/// # Safety
///
/// `ptr` must come from one [`alloc_chunk`] call with the same `byte_len`, and
/// no other owner may reach the mapping afterwards.
pub(crate) unsafe fn free_chunk(ptr: *mut u8, byte_len: usize) {
  #[cfg(all(unix, not(miri)))]
  {
    // SAFETY: the caller owns one mapping of exactly `byte_len` bytes.
    let _ = unsafe { libc::munmap(ptr.cast(), byte_len) };
  }
  #[cfg(all(windows, not(miri)))]
  {
    use windows_sys::Win32::System::Memory::{MEM_RELEASE, VirtualFree};

    // `MEM_RELEASE` ignores the size and frees the whole reserved region.
    let _ = byte_len;
    // SAFETY: the caller owns one committed mapping, and `MEM_RELEASE` takes the
    // whole region with a zero size.
    let _ = unsafe { VirtualFree(ptr.cast(), 0, MEM_RELEASE) };
  }
  #[cfg(any(miri, not(any(unix, windows))))]
  {
    // SAFETY: the chunk was allocated with exactly this page-aligned layout and
    // is released here once.
    unsafe { dealloc(ptr, Layout::from_size_align_unchecked(byte_len, ALIGN_4K)) };
  }
}

/// Asks the kernel to back a live chunk with huge pages.
///
/// Returns `true` when the kernel accepted the hint. The request is advisory:
/// Linux honours it only with transparent huge pages enabled, and every other
/// platform reports `false`. Contents and address range stay unchanged.
///
/// # Safety
///
/// `ptr` must address a live chunk of `byte_len` bytes owned by the caller.
pub(crate) unsafe fn hint_hugepage(ptr: *mut u8, byte_len: usize) -> bool {
  if byte_len == 0 {
    return false;
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    // SAFETY: the caller owns the live mapping and `MADV_HUGEPAGE` changes only
    // its backing policy, never its contents or address range.
    unsafe { libc::madvise(ptr.cast(), byte_len, libc::MADV_HUGEPAGE) == 0 }
  }
  #[cfg(all(not(target_os = "linux"), not(miri)))]
  {
    let _ = (ptr, byte_len);
    false
  }
  #[cfg(miri)]
  {
    let _ = (ptr, byte_len);
    false
  }
}

/// Drops the physical pages of an idle chunk while keeping the mapping.
///
/// Returns `true` when the kernel accepted the hint. The dropped pages read
/// back as unspecified content, so only a region with no live data may be
/// offered.
///
/// # Safety
///
/// `ptr` must address a live chunk of `byte_len` bytes owned by the caller, and
/// no live data may depend on the current content of that range. A span that
/// starts off [`page_byte`] or does not cover whole base pages is rejected
/// before the kernel sees it, because the kernel would round it outward and
/// reclaim bytes the caller still owns.
pub(crate) unsafe fn discard_chunk(ptr: *mut u8, byte_len: usize) -> bool {
  let page = page_byte();
  if byte_len == 0 || !ptr.addr().is_multiple_of(page) || !byte_len.is_multiple_of(page) {
    return false;
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    // SAFETY: the caller owns the live mapping and `MADV_DONTNEED` only drops
    // its resident pages, which the caller declared disposable.
    unsafe { libc::madvise(ptr.cast(), byte_len, libc::MADV_DONTNEED) == 0 }
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    // SAFETY: the caller owns the live mapping and `MADV_FREE_REUSABLE` drops
    // its resident accounting from `ri_phys_footprint` while keeping the range
    // reusable without unmapping.
    unsafe { libc::madvise(ptr.cast(), byte_len, libc::MADV_FREE_REUSABLE) == 0 }
  }
  #[cfg(all(unix, not(any(target_os = "linux", target_os = "macos")), not(miri)))]
  {
    let _ = (ptr, byte_len);
    false
  }
  #[cfg(all(windows, not(miri)))]
  {
    use windows_sys::Win32::System::Memory::{MEM_RESET, PAGE_READWRITE, VirtualAlloc};

    // SAFETY: the caller owns the live mapping; `MEM_RESET` marks its pages
    // disposable without releasing the address range.
    !unsafe { VirtualAlloc(ptr.cast(), byte_len, MEM_RESET, PAGE_READWRITE) }.is_null()
  }
  #[cfg(any(miri, not(any(unix, windows))))]
  {
    // Miri has no backing policy, and a bare-metal allocator cannot drop the
    // resident pages of a live chunk without releasing it.
    let _ = (ptr, byte_len);
    false
  }
}

/// Restores in-use accounting for pages previously offered to [`discard_chunk`].
///
/// Returns `true` when the kernel accepted the hint. Darwin clears the
/// `MADV_FREE_REUSABLE` mark and restores `ri_phys_footprint` accounting on
/// `MADV_FREE_REUSE`; every other target reuses pages directly on write and
/// reports `false`.
///
/// # Safety
///
/// `ptr` must address a live chunk of `byte_len` bytes owned by the caller,
/// aligned to [`page_byte`] and spanning whole base pages.
pub(crate) unsafe fn reuse_chunk(ptr: *mut u8, byte_len: usize) -> bool {
  let page = page_byte();
  if byte_len == 0 || !ptr.addr().is_multiple_of(page) || !byte_len.is_multiple_of(page) {
    return false;
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    // SAFETY: the caller owns the live mapping and `MADV_FREE_REUSE` clears
    // its reusable state before new writes land on the range.
    unsafe { libc::madvise(ptr.cast(), byte_len, libc::MADV_FREE_REUSE) == 0 }
  }
  #[cfg(any(not(target_os = "macos"), miri))]
  {
    let _ = (ptr, byte_len);
    false
  }
}
