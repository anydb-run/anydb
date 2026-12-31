//! Blocking SPSC / MPSC / MPMC tests covering bounded (1, 100), unbounded, batch, iter, timeout, and Weak.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer, consumer and parker threads across cores"
)]
use core::{
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  sync::{Arc, Barrier, mpsc as std_mpsc},
  thread,
};

use hio_chan::{RecvTimeoutErr, SendTimeoutErr, TryRecvErr, TrySendErr, mpmc, mpsc, spsc};

#[test]
fn spsc_bounded_one_unbounded_timeout_and_batch() {
  // Capacity 1 (`OneSpsc`) handoff + payload timeout recovery.
  let (tx, rx) = spsc::one_block::<String>();
  assert_eq!(tx.cap(), Some(1));
  tx.try_send("first".to_owned()).expect("try_send 1");
  let err = tx
    .send_timeout("second".to_owned(), Duration::from_millis(2))
    .expect_err("full one-slot should timeout");
  assert!(err.is_timeout());
  assert_eq!(err.into_inner(), "second");
  assert_eq!(rx.recv().expect("recv 1"), "first");

  let err_rx = rx
    .recv_timeout(Duration::from_millis(2))
    .expect_err("empty one-slot should timeout");
  assert_eq!(err_rx, RecvTimeoutErr::Timeout);
  drop(tx);
  assert!(rx.is_closed());
  assert!(rx.recv().is_err());

  // Bounded `Ring` batch send/recv and `into_iter`.
  let (btx, brx) = spsc::bounded_block::<usize>(100);
  let sent = btx.send_batch(0..120);
  assert_eq!(sent, 100);
  let mut out = Vec::new();
  assert_eq!(brx.recv_batch(&mut out, 40), 40);
  assert_eq!(out, (0..40).collect::<Vec<_>>());
  let rest_try: Vec<_> = brx.try_iter().collect();
  assert_eq!(rest_try, (40..100).collect::<Vec<_>>());
  assert_eq!(brx.try_recv(), Err(TryRecvErr::Empty));

  btx.send(999).expect("send after drain");
  drop(btx);
  let owned: Vec<_> = brx.into_iter().collect();
  assert_eq!(owned, vec![999]);
}

#[test]
fn send_batch_vec_keeps_the_unsent_suffix_in_order() {
  let (tx, rx) = spsc::bounded_block::<usize>(3);
  let mut item_li = vec![0, 1, 2, 3, 4];
  assert_eq!(tx.send_batch_vec(&mut item_li), 3);
  assert_eq!(item_li, vec![3, 4]);
  for want in 0..3 {
    assert_eq!(rx.recv().expect("queued item"), want);
  }

  // A closed channel keeps every item that did not fit.
  drop(rx);
  let mut item_li = vec![5, 6];
  assert_eq!(tx.send_batch_vec(&mut item_li), 0);
  assert_eq!(item_li, vec![5, 6]);
}

#[test]
fn mpsc_and_mpmc_concurrent_sum_timeout_and_weak_upgrade() {
  let prod_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let cons_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let per_prod = if cfg!(miri) { 30usize } else { 400usize };

  // MPSC bounded(16) + WeakTx upgrade check.
  let (tx, rx) = mpsc::bounded_block::<usize>(16);
  let weak = tx.downgrade();
  assert!(weak.upgrade().is_some());

  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let t = tx.clone();
      thread::spawn(move || {
        let mut s = 0usize;
        for i in 0..per_prod {
          let v = p * 10_000 + i + 1;
          t.send(v).expect("mpsc send");
          s += v;
        }
        s
      })
    })
    .collect();
  drop(tx);

  let mut sum = 0usize;
  for v in rx {
    sum += v;
  }
  assert!(
    weak.upgrade().is_none(),
    "WeakTx must fail after all MTx drop"
  );
  let expect: usize = p_li.into_iter().map(|h| h.join().expect("p")).sum();
  assert_eq!(sum, expect);

  // MPMC unbounded + closed `TrySendErr::Closed` check.
  let (mtx, mrx) = mpmc::unbounded_block::<usize>();
  let wrx = mrx.downgrade();
  assert!(wrx.upgrade().is_some());

  let total = prod_cnt * per_prod;
  let rx_sum = Arc::new(AtomicUsize::new(0));

  let mp_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let t = mtx.clone();
      thread::spawn(move || {
        let mut s = 0usize;
        for i in 0..per_prod {
          let v = p * 5_000 + i + 1;
          t.send(v).expect("mpmc seg send");
          s += v;
        }
        s
      })
    })
    .collect();
  drop(mtx);

  let mc_li: Vec<_> = (0..cons_cnt)
    .map(|_| {
      let r = mrx.clone();
      let acc = Arc::clone(&rx_sum);
      thread::spawn(move || {
        let mut local = 0usize;
        for v in r {
          local += v;
        }
        acc.fetch_add(local, Ordering::AcqRel);
      })
    })
    .collect();
  drop(mrx);

  let exp_mpmc: usize = mp_li.into_iter().map(|h| h.join().expect("mp")).sum();
  for ch in mc_li {
    ch.join().expect("mc");
  }
  assert_eq!(rx_sum.load(Ordering::Acquire), exp_mpmc);
  assert!(
    wrx.upgrade().is_none(),
    "WeakRx must fail after all MRx drop"
  );

  // Receiver closed returns payload from `send` / `try_send` / `send_timeout`.
  let (ctx, crx) = mpmc::bounded_block::<usize>(2);
  let _ = total;
  drop(crx);
  assert_eq!(ctx.try_send(7), Err(TrySendErr::Closed(7)));
  assert_eq!(
    ctx.send_timeout(8, Duration::from_millis(1)),
    Err(SendTimeoutErr::Closed(8))
  );
}

/// A single batch drain frees several slots, so it must wake several blocked
/// senders rather than only the first.
#[test]
fn batch_recv_wakes_multiple_blocked_senders() {
  let (tx, rx) = mpsc::bounded_block::<usize>(4);
  for i in 0..4 {
    tx.try_send(i).expect("prime the ring");
  }
  let (done_tx, done_rx) = std_mpsc::channel();
  let handle_li: Vec<_> = (0..4)
    .map(|i| {
      let tx = tx.clone();
      let done_tx = done_tx.clone();
      thread::spawn(move || {
        tx.send(100 + i).expect("blocked send completes");
        done_tx.send(()).expect("report send");
      })
    })
    .collect();
  // Give the senders time to spin out and park on the full ring.
  thread::sleep(Duration::from_millis(50));
  let mut out = Vec::new();
  assert_eq!(rx.recv_batch(&mut out, 4), 4, "drain the full ring");
  for _ in 0..4 {
    done_rx
      .recv_timeout(Duration::from_secs(5))
      .expect("every blocked sender wakes");
  }
  for h in handle_li {
    h.join().expect("sender joins");
  }
}

/// A single batch enqueue wakes at most `WAKE_FANOUT_MAX` receivers, so each
/// woken `MRx` that pops one item must relay the baton while items remain.
///
/// Ten parked receivers exceed the fan-out cap; without the relay the two
/// receivers beyond the cap never wake and their items stay stranded.
#[test]
fn batch_send_relays_baton_across_blocked_receivers() {
  const RX_CNT: usize = 10;
  let (tx, rx) = mpmc::unbounded_block::<usize>();
  let gate = Arc::new(Barrier::new(RX_CNT + 1));
  let handle_li: Vec<_> = (0..RX_CNT)
    .map(|_| {
      let rx = rx.clone();
      let gate = Arc::clone(&gate);
      thread::spawn(move || {
        gate.wait();
        rx.recv_timeout(Duration::from_secs(10))
          .expect("every blocked receiver gets an item")
      })
    })
    .collect();
  gate.wait();
  // Let every receiver leave the spin ladder and register before the single
  // batch notify, so the fan-out cap is the only wake source.
  thread::sleep(Duration::from_millis(50));
  assert_eq!(tx.send_batch(0..RX_CNT), RX_CNT);
  let mut got_li: Vec<usize> = handle_li
    .into_iter()
    .map(|h| h.join().expect("receiver joins"))
    .collect();
  got_li.sort_unstable();
  assert_eq!(got_li, (0..RX_CNT).collect::<Vec<_>>());
}

/// The Vec batch contract drains only what fit and leaves the rest in place.
#[test]
fn send_batch_vec_preserves_unsent_items() {
  let (tx, rx) = spsc::bounded_block::<usize>(4);
  let mut item_li: Vec<usize> = (0..10).collect();
  assert_eq!(tx.send_batch_vec(&mut item_li), 4);
  assert_eq!(item_li, (4..10).collect::<Vec<_>>(), "unsent items stay");
  let mut out = Vec::new();
  assert_eq!(rx.recv_batch(&mut out, 8), 4);
  assert_eq!(out, (0..4).collect::<Vec<_>>());
}

/// The global-ticket MPMC variant keeps one ticket chain and one send order.
#[test]
fn mpmc_unbounded_fifo_preserves_send_order() {
  let (tx, rx) = mpmc::unbounded_block_fifo::<usize>();
  for i in 0..1_000 {
    tx.send(i).expect("fifo send");
  }
  drop(tx);
  let got: Vec<usize> = rx.iter().collect();
  assert_eq!(got, (0..1_000).collect::<Vec<_>>());

  // The async FIFO constructor wires the same queue without a runtime.
  let (_atx, _arx) = mpmc::unbounded_async_fifo::<u8>();
}

/// Cross-flavor unbounded constructors bridge blocking and async ends.
#[test]
fn unbounded_cross_flavor_constructors_transfer_items() {
  let (tx, rx) = mpsc::unbounded_block_async::<u32>();
  tx.send(11).expect("mpsc block->async send");
  assert_eq!(rx.try_recv().expect("mpsc async try_recv"), 11);

  let (tx, rx) = mpsc::unbounded_async_block::<u32>();
  tx.try_send(22).expect("mpsc async->block send");
  assert_eq!(rx.recv().expect("mpsc block recv"), 22);

  let (tx, rx) = mpmc::unbounded_block_async::<u32>();
  tx.send(33).expect("mpmc block->async send");
  assert_eq!(rx.try_recv().expect("mpmc async try_recv"), 33);

  let (tx, rx) = mpmc::unbounded_async_block::<u32>();
  tx.try_send(44).expect("mpmc async->block send");
  assert_eq!(rx.recv().expect("mpmc block recv"), 44);
}

#[test]
fn eight_thread_try_send_never_spurious_full() {
  let prod_cnt = if cfg!(miri) { 4usize } else { 8usize };
  let per_prod = if cfg!(miri) { 16usize } else { 2_000usize };
  let total = prod_cnt * per_prod;
  let cap = total + 64;

  // MPSC ring: no consumer draining, total < cap => zero `TrySendErr::Full`.
  let (mpsc_tx, mpsc_rx) = mpsc::bounded_block::<usize>(cap);
  let barrier = Arc::new(Barrier::new(prod_cnt));
  let handle_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let tx = mpsc_tx.clone();
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        for i in 0..per_prod {
          let v = p * per_prod + i;
          assert_eq!(
            tx.try_send(v),
            Ok(()),
            "non-full mpsc channel must not return Full"
          );
        }
      })
    })
    .collect();
  for h in handle_li {
    h.join().expect("join mpsc try_send");
  }
  assert_eq!(mpsc_rx.len(), total);
  for i in total..cap {
    assert_eq!(mpsc_tx.try_send(i), Ok(()));
  }
  assert_eq!(mpsc_tx.try_send(cap), Err(TrySendErr::Full(cap)));
  drop((mpsc_tx, mpsc_rx));

  // MPMC ring: no consumer draining, total < cap => zero `TrySendErr::Full`.
  let (mpmc_tx, mpmc_rx) = mpmc::bounded_block::<usize>(cap);
  let barrier = Arc::new(Barrier::new(prod_cnt));
  let handle_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let tx = mpmc_tx.clone();
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        for i in 0..per_prod {
          let v = p * per_prod + i;
          assert_eq!(
            tx.try_send(v),
            Ok(()),
            "non-full mpmc channel must not return Full"
          );
        }
      })
    })
    .collect();
  for h in handle_li {
    h.join().expect("join mpmc try_send");
  }
  assert_eq!(mpmc_rx.len(), total);
  for i in total..cap {
    assert_eq!(mpmc_tx.try_send(i), Ok(()));
  }
  assert_eq!(mpmc_tx.try_send(cap), Err(TrySendErr::Full(cap)));
}
