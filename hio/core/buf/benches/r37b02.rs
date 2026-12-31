//! Baseline and post-fix microbenchmarks for `0_base_r37b02` (`hio_buf`).

use core::hint::black_box;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  io::{self, Write},
  time::Instant,
};

use hio_buf::LocalBufMut;

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  static ALLOC_BYTE: Cell<usize> = const { Cell::new(0) };
}

struct CountAlloc;

#[inline]
fn note_alloc(byte: usize) {
  ARMED.with(|armed| {
    if armed.get() {
      ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
      ALLOC_BYTE.with(|total| total.set(total.get() + byte));
    }
  });
}

// SAFETY: forwards every call verbatim to `System` without altering alignment or layout.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract forwarded from `GlobalAlloc::alloc`.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract forwarded from `GlobalAlloc::alloc_zeroed`.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: caller upholds `GlobalAlloc::realloc` preconditions.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      note_alloc(new_size);
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: caller upholds `GlobalAlloc::dealloc` preconditions.
    unsafe { System.dealloc(ptr, layout) };
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

fn measure_shared_reserve_and_split(iters: usize, out: &mut impl Write) -> io::Result<()> {
  let payload = [0x5au8; 512];
  // Warmup.
  for _ in 0..1024 {
    let mut buf = LocalBufMut::with_shared_cap(128);
    buf.put_slice(&payload);
    let a = buf.split_to_frozen(256);
    let b = buf.split_to_frozen(256);
    black_box((a, b, buf));
  }

  ALLOC_CNT.with(|c| c.set(0));
  ALLOC_BYTE.with(|b| b.set(0));
  ARMED.with(|a| a.set(true));
  let start = Instant::now();
  for _ in 0..iters {
    let mut buf = LocalBufMut::with_shared_cap(128);
    buf.put_slice(black_box(&payload));
    let a = buf.split_to_frozen(256);
    let b = buf.split_to_frozen(256);
    black_box((a, b, buf));
  }
  let elapsed = start.elapsed();
  ARMED.with(|a| a.set(false));

  let allocs = ALLOC_CNT.with(Cell::get);
  let bytes = ALLOC_BYTE.with(Cell::get);
  let ns_per_op = elapsed.as_nanos() as f64 / iters as f64;
  let allocs_per_op = allocs as f64 / iters as f64;
  let bytes_per_op = bytes as f64 / iters as f64;
  writeln!(
    out,
    "shared_reserve_split_2x256: iters={iters} total_ms={:.3} ns/op={ns_per_op:.2} allocs/op={allocs_per_op:.2} alloc_bytes/op={bytes_per_op:.1}",
    elapsed.as_secs_f64() * 1000.0
  )
}

fn measure_post_grow_split_only(iters: usize, out: &mut impl Write) -> io::Result<()> {
  let payload = [0x3cu8; 512];
  let mut split_allocs = 0usize;
  let mut split_bytes = 0usize;
  let start = Instant::now();
  for _ in 0..iters {
    let mut buf = LocalBufMut::with_shared_cap(128);
    buf.put_slice(black_box(&payload));
    ALLOC_CNT.with(|c| c.set(0));
    ALLOC_BYTE.with(|b| b.set(0));
    ARMED.with(|a| a.set(true));
    let a = buf.split_to_frozen(256);
    let b = buf.split_to_frozen(256);
    ARMED.with(|a| a.set(false));
    split_allocs += ALLOC_CNT.with(Cell::get);
    split_bytes += ALLOC_BYTE.with(Cell::get);
    black_box((a, b, buf));
  }
  let elapsed = start.elapsed();
  let allocs_per_op = split_allocs as f64 / iters as f64;
  let bytes_per_op = split_bytes as f64 / iters as f64;
  writeln!(
    out,
    "post_grow_split_only: iters={iters} total_ms={:.3} split_allocs/op={allocs_per_op:.2} split_bytes/op={bytes_per_op:.1}",
    elapsed.as_secs_f64() * 1000.0
  )
}

fn main() -> io::Result<()> {
  let stdout = io::stdout();
  let mut out = stdout.lock();
  writeln!(out, "=== hio_buf r37b02 benchmark ===")?;
  measure_shared_reserve_and_split(100_000, &mut out)?;
  measure_post_grow_split_only(100_000, &mut out)?;
  Ok(())
}
