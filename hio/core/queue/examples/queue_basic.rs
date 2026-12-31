//! Minimal usage of the bounded ring, single-slot handoff, and segmented queue.
//!
//! All three implement `RawQueue`, so the same generic `drain` function can
//! drive any of them; only `RawSelectQueue` implementations need two-phase
//! selector consumption.

use hio_queue::{OneSpsc, RawQueue, SpscRing, SpscSeg};

/// Pops every element from the head of `q` and returns the drained count.
fn drain<Q: RawQueue<Item = u32>>(q: &Q) -> usize {
  let mut cnt = 0;
  // SAFETY: the example is the only consumer of this queue.
  while unsafe { q.try_pop() }.is_some() {
    cnt += 1;
  }
  cnt
}

fn main() {
  // Bounded ring: capacity is fixed by `new`; pushes return the value when full.
  let ring = SpscRing::new(4);
  // SAFETY: the example is the only producer of this ring.
  unsafe { ring.try_push(1) }.unwrap();
  // SAFETY: the example is the only producer of this ring.
  unsafe { ring.try_push(2) }.unwrap();
  assert_eq!(drain(&ring), 2);

  // Single-slot handoff: logical capacity is fixed at 1 with inline state and slot.
  let one = OneSpsc::new();
  // SAFETY: the example is the only producer of this slot.
  unsafe { one.try_push(3) }.unwrap();
  // SAFETY: the example is the only consumer of this slot.
  assert_eq!(unsafe { one.try_pop() }, Some(3));

  // Segmented queue: unbounded capacity; `push` never fails.
  let seg = SpscSeg::new();
  for val in [4, 5, 6] {
    // SAFETY: the example is the sole producer of this segment queue.
    unsafe { seg.push(val) };
  }
  assert_eq!(drain(&seg), 3);
}
