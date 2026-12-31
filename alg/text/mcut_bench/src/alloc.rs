#[cfg(unix)]
use std::mem::MaybeUninit;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  io,
  sync::atomic::{AtomicUsize, Ordering},
};

#[cfg(unix)]
use libc::{RUSAGE_SELF, c_int, c_long, getrusage, rusage};

/// Counting global allocator tracking live heap, peak heap, allocation count and total bytes.
pub struct CountAlloc;

static LIVE_BYTE: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTE: AtomicUsize = AtomicUsize::new(0);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn record_grow(delta: usize) {
  let next = LIVE_BYTE.fetch_add(delta, Ordering::Relaxed) + delta;
  PEAK_BYTE.fetch_max(next, Ordering::Relaxed);
}

// SAFETY: All three allocator methods forward directly to `System` while tracking
// Relaxed atomic counters; memory layout, pointer provenance and safety invariants
// remain wholly upheld by `System`.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTE.fetch_add(layout.size(), Ordering::Relaxed);
    record_grow(layout.size());
    // SAFETY: Caller upholds non-zero `layout`; forwarded directly to `System::alloc`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    LIVE_BYTE.fetch_sub(layout.size(), Ordering::Relaxed);
    // SAFETY: Caller passes matching `(ptr, layout)` from prior `System` allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    let old_size = layout.size();
    ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTE.fetch_add(new_size, Ordering::Relaxed);
    if new_size >= old_size {
      record_grow(new_size - old_size);
    } else {
      LIVE_BYTE.fetch_sub(old_size - new_size, Ordering::Relaxed);
    }
    // SAFETY: Caller passes valid `(ptr, layout, new_size)`; forwarded directly to `System::realloc`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

/// Snapshot of allocator counters.
#[derive(Clone, Copy, Debug)]
pub struct MemSnap {
  pub live_byte: usize,
  pub peak_byte: usize,
  pub alloc_count: usize,
  pub alloc_byte: usize,
}

/// Returns current heap allocator counters without altering peak state.
pub fn snapshot() -> MemSnap {
  MemSnap {
    live_byte: LIVE_BYTE.load(Ordering::Relaxed),
    peak_byte: PEAK_BYTE.load(Ordering::Relaxed),
    alloc_count: ALLOC_COUNT.load(Ordering::Relaxed),
    alloc_byte: ALLOC_BYTE.load(Ordering::Relaxed),
  }
}

/// Sets peak heap high-water mark back to current live heap bytes.
pub fn reset_peak() {
  let live = LIVE_BYTE.load(Ordering::Relaxed);
  PEAK_BYTE.store(live, Ordering::Relaxed);
}

/// Returns OS resident set high-water mark (Max RSS) in kibibytes.
#[cfg(unix)]
pub fn max_rss_kb() -> io::Result<usize> {
  rss_kb(read_rss(RUSAGE_SELF)?)
}

#[cfg(unix)]
fn read_rss(who: c_int) -> io::Result<c_long> {
  let mut ru = MaybeUninit::<rusage>::zeroed();
  // SAFETY: The output buffer is writable. The OS validates the selector.
  let rc = unsafe { getrusage(who, ru.as_mut_ptr()) };
  if rc != 0 {
    return Err(io::Error::last_os_error());
  }
  // SAFETY: `getrusage` succeeded and initialized `ru`.
  Ok(unsafe { ru.assume_init() }.ru_maxrss)
}

#[cfg(unix)]
fn rss_kb(raw: c_long) -> io::Result<usize> {
  let value = usize::try_from(raw).map_err(|_| {
    io::Error::new(
      io::ErrorKind::InvalidData,
      format!("invalid ru_maxrss: {raw}"),
    )
  })?;
  Ok(if cfg!(target_vendor = "apple") {
    value / 1024
  } else {
    value
  })
}

#[cfg(not(unix))]
pub fn max_rss_kb() -> io::Result<usize> {
  Err(io::ErrorKind::Unsupported.into())
}
