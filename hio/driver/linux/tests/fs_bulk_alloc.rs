#![cfg(all(target_os = "linux", feature = "fs"))]

//! Proves the Linux bulk scan allocates and zeroes its batch buffer only once.
//!
//! The counter lives in a thread-local, so the libtest harness thread that runs
//! this case observes only its own allocations and needs no atomic, which the
//! workspace bans.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  env, fs,
  path::{Path, PathBuf},
  process,
};

use hio_linux_sys::fs_bulk::read_dir_bulk;

/// Same source as the private `hio_linux_sys::fs_bulk::BULK_BUF_BYTE`: the
/// first scan pays for this steady-state buffer, later scans do not.
const BULK_BUF_BYTE: usize = 32 * 1024;

thread_local! {
  /// Armed flag, allocation count, allocated bytes and the largest request of
  /// the current thread.
  static ALLOC_STAT: Cell<(bool, usize, usize, usize)> = const { Cell::new((false, 0, 0, 0)) };
}

/// Global allocator that records heap traffic while a [`Track`] is armed.
struct CountAlloc;

/// Records one allocation of `byte` bytes when the counter is armed.
#[inline]
fn note_alloc(byte: usize) {
  // The cell is const-initialised and holds no destructor, so reading it here
  // neither allocates nor re-enters the allocator.
  ALLOC_STAT.with(|cell| {
    let (armed, cnt, total, max_byte) = cell.get();
    if armed {
      cell.set((true, cnt + 1, total + byte, max_byte.max(byte)));
    }
  });
}

// SAFETY: every method forwards to `System` with the caller's pointer and
// layout unchanged, so the `GlobalAlloc` contract is preserved.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is forwarded unchanged from the caller.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` is forwarded unchanged from the caller.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: the caller upholds the `GlobalAlloc::realloc` contract and all
    // arguments are forwarded unchanged.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      // `new_size` is the bytes now owned by the caller; the scratch never
      // grows past its steady-state size after the first scan.
      note_alloc(new_size);
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds the `GlobalAlloc::dealloc` contract and all
    // arguments are forwarded unchanged.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

/// Heap traffic observed by one armed scan.
#[derive(Debug, PartialEq)]
struct Traffic {
  /// Number of allocations.
  cnt: usize,
  /// Total allocated bytes.
  byte: usize,
  /// Largest single allocation, in bytes.
  max_byte: usize,
}

/// RAII scope that arms [`ALLOC_STAT`] until dropped.
struct Track;

impl Track {
  /// Arms the calling thread's counter and resets it to zero.
  fn arm() -> Self {
    ALLOC_STAT.with(|cell| {
      assert!(!cell.get().0, "allocation tracking is already armed");
      cell.set((true, 0, 0, 0));
    });
    Self
  }

  /// Traffic observed since [`Track::arm`].
  fn traffic(&self) -> Traffic {
    let (_, cnt, byte, max_byte) = ALLOC_STAT.with(Cell::get);
    Traffic {
      cnt,
      byte,
      max_byte,
    }
  }
}

impl Drop for Track {
  fn drop(&mut self) {
    ALLOC_STAT.with(|cell| cell.set((false, 0, 0, 0)));
  }
}

/// Runs one scan of `dir` with the counter armed.
fn scan_traffic(dir: &Path) -> Traffic {
  let track = Track::arm();
  let entry_li = read_dir_bulk(dir).expect("bulk scan of the empty directory failed");
  assert!(entry_li.is_empty(), "the temporary directory must be empty");
  track.traffic()
}

/// Creates an empty temporary directory removed when the test ends.
struct TempDir {
  /// Root the guard owns.
  path: PathBuf,
}

impl TempDir {
  /// Creates a unique empty directory under the system temporary root.
  fn new() -> Self {
    let path = env::temp_dir().join(format!("hio-fs-bulk-alloc-{}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
    Self { path }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

#[test]
fn the_scratch_buffer_is_allocated_once() {
  let dir = TempDir::new();
  let first = scan_traffic(&dir.path);
  let second = scan_traffic(&dir.path);
  let third = scan_traffic(&dir.path);

  assert_eq!(
    second, third,
    "steady-state scans must allocate the same way"
  );
  assert!(
    second.max_byte < BULK_BUF_BYTE,
    "a steady-state scan allocated {} bytes at once",
    second.max_byte
  );
  assert!(
    first.byte >= second.byte + BULK_BUF_BYTE,
    "the first scan must pay for the {BULK_BUF_BYTE}-byte scratch: {first:?} vs {second:?}"
  );
}
