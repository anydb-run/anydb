//! Global FIFO ordering tests for the `SegFifo` unbounded MPSC variants.
//!
//! The sharded default only orders each producer thread; these tests pin the
//! historical single-ticket guarantee: every message is received in the order it
//! was sent, across handles and across a handle moved between threads.

#![expect(
  clippy::disallowed_methods,
  reason = "the test moves a sender handle across a real worker thread"
)]
use std::thread;

use hio_chan::mpsc;

/// Two producer handles used serially on one thread: the receiver must observe
/// exactly the alternating send order, not a per-handle regrouping.
#[test]
fn fifo_unbounded_orders_two_handles_by_send_sequence() {
  let (tx, rx) = mpsc::unbounded_block_fifo::<u64>();
  let tx2 = tx.clone();
  let total = if cfg!(miri) { 200u64 } else { 20_000u64 };
  for i in 1..=total {
    // Alternate the two clones so each handle's own order and the cross-handle
    // interleaving are both fixed by the global ticket order.
    if i % 2 == 0 {
      tx.send(i).expect("send even");
    } else {
      tx2.send(i).expect("send odd");
    }
  }
  for i in 1..=total {
    assert_eq!(rx.recv().expect("recv"), i, "global order broke at {i}");
  }
  assert!(tx.try_send(total + 1).is_ok());
  assert_eq!(rx.recv().expect("recv"), total + 1);
}

/// One handle moved from a worker thread back to the main thread: the FIFO
/// variant must still deliver the earlier segment before the later one.
#[test]
fn fifo_unbounded_orders_handle_moved_across_threads() {
  let (tx, rx) = mpsc::unbounded_block_fifo::<u64>();
  let total = if cfg!(miri) { 200u64 } else { 20_000u64 };
  let half = total / 2;
  // Move the handle into the worker, send the first segment, then hand it back.
  let tx = thread::spawn(move || {
    for i in 1..=half {
      tx.send(i).expect("send first segment");
    }
    tx
  })
  .join()
  .expect("worker");
  for i in half + 1..=total {
    tx.send(i).expect("send second segment");
  }
  for i in 1..=total {
    assert_eq!(
      rx.recv().expect("recv"),
      i,
      "moved-handle order broke at {i}"
    );
  }
}
