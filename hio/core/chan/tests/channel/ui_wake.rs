//! Tests for coalesced `UiWakeAdapter` edge waking (N-to-1 per frame) across all channels.

#![cfg(feature = "rt")]
#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer and consumer threads across cores"
)]
use core::{
  cell::Cell,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  rc::Rc,
  sync::{Arc, Barrier},
  thread,
};

use hio_chan::{Select, SelectMode, WaitGroup, error::TryRecvErr, mpsc, oneshot, spsc};
use hio_exec::{Executor, UiWakeBridge};
use hio_mock::MockPlatform;
use hio_trait::{DriverCfg, Platform, UiWakeAdapter};

#[derive(Clone, Default)]
struct CountingUi {
  cnt: Arc<AtomicUsize>,
}

impl CountingUi {
  fn new() -> Self {
    Self::default()
  }

  fn get(&self) -> usize {
    self.cnt.load(Ordering::Acquire)
  }
}

impl UiWakeAdapter for CountingUi {
  fn wake_ui(&self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn ui_wake_coalesces_burst_to_one_per_frame_and_wakes_on_close_oneshot_select() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);
  let ui = CountingUi::new();
  exec.set_ui_wake(UiWakeBridge::new(ui.clone()));

  let (tx, mut rx) = mpsc::unbounded_async::<usize>();
  let gate = rx.bind_ui_wake(ui.clone());

  let total = if cfg!(miri) { 60usize } else { 10_000usize };
  let thread_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let per_t = total / thread_cnt;

  let received = Rc::new(Cell::new(0usize));
  let recv_sum = Rc::new(Cell::new(0usize));
  let rec_c = Rc::clone(&received);
  let sum_c = Rc::clone(&recv_sum);

  exec.spawn(async move {
    while let Ok(v) = rx.recv().await {
      rec_c.set(rec_c.get() + 1);
      sum_c.set(sum_c.get() + v);
    }
  });

  // First poll parks consumer and arms `UI_ARMED`.
  let _ = exec.poll_step(8).expect("park consumer");
  assert_eq!(ui.get(), 0);

  let mut handles_li = Vec::with_capacity(thread_cnt);
  for t in 0..thread_cnt {
    let tx_c = tx.clone();
    handles_li.push(thread::spawn(move || {
      for i in 0..per_t {
        let _ = tx_c.try_send(t * per_t + i + 1);
      }
    }));
  }
  for h in handles_li {
    h.join().expect("burst producer");
  }
  drop(tx);

  // Entire cross-thread burst wakes `UiWakeAdapter` at most twice (1 channel gate + 1 executor bridge),
  // strictly N->1 regardless of 10,000 sends!
  let wakes_after_burst = ui.get();
  assert!(
    (1..=2).contains(&wakes_after_burst),
    "expected coalesced <=2 wake_ui calls, got {wakes_after_burst}"
  );

  for _ in 0..512 {
    let outcome = exec.poll_step(1024).expect("drain burst");
    if received.get() == total && !outcome.has_more_work {
      break;
    }
  }
  assert_eq!(received.get(), total);
  assert_eq!(recv_sum.get(), (1..=total).sum());
  let _ = gate;

  // Verify oneshot, WaitGroup, and Select UI hooks fire once on arrival/close.
  let ui2 = CountingUi::new();
  let (otx, orx) = oneshot::channel::<usize>();
  let _og = orx.bind_ui_wake(ui2.clone());
  let t_done = Rc::new(Cell::new(false));
  let td = Rc::clone(&t_done);
  exec.spawn(async move {
    assert_eq!(orx.await.expect("oneshot ui"), 77);
    td.set(true);
  });
  let _ = exec.poll_step(4).expect("park oneshot");
  thread::spawn(move || otx.send(77).expect("send oneshot"))
    .join()
    .expect("join o");
  assert!(ui2.get() >= 1);
  let _ = exec.poll_step(8).expect("finish oneshot");
  assert!(t_done.get());

  // WaitGroup UI hook.
  let ui3 = CountingUi::new();
  let wg = WaitGroup::new();
  let _wg_g = wg.bind_ui_wake(ui3.clone());
  let g = wg.guard();
  let wg_c = wg.clone();
  let wg_done = Rc::new(Cell::new(false));
  let wgd = Rc::clone(&wg_done);
  exec.spawn(async move {
    wg_c.wait_async().await;
    wgd.set(true);
  });
  let _ = exec.poll_step(4).expect("park wg");
  thread::spawn(move || drop(g)).join().expect("join wg");
  assert!(ui3.get() >= 1);
  let _ = exec.poll_step(8).expect("finish wg");
  assert!(wg_done.get());

  // Select UI hook.
  let ui4 = CountingUi::new();
  let ui4_spawn = ui4.clone();
  let (stx, srx) = mpsc::bounded_async::<u8>(2);
  let s_done = Rc::new(Cell::new(false));
  let sd = Rc::clone(&s_done);
  exec.spawn(async move {
    let mut sel = Select::new(SelectMode::Bias);
    let _idx = sel.add(&srx).expect("add");
    let _sg = sel.bind_ui_wake(ui4_spawn);
    let tok = sel.select_async().await.expect("sel");
    assert_eq!(tok.recv(&srx), 9);
    sd.set(true);
  });
  let _ = exec.poll_step(4).expect("park select");
  thread::spawn(move || stx.try_send(9).expect("send sel"))
    .join()
    .expect("join s");
  assert!(ui4.get() >= 1);
  let _ = exec.poll_step(8).expect("finish select");
  assert!(s_done.get());
}

#[test]
fn oneshot_bind_ui_wake_after_send_releases_cold() {
  let ui = CountingUi::new();
  let (tx, mut rx) = oneshot::channel::<usize>();
  tx.send(42).expect("send before bind");
  let _gate = rx.bind_ui_wake(ui.clone());
  assert_eq!(ui.get(), 1);
  assert_eq!(rx.try_recv(), Ok(42));

  let (tx_drop, rx_drop) = oneshot::channel::<usize>();
  tx_drop.send(99).expect("send before bind drop");
  let _gate_drop = rx_drop.bind_ui_wake(ui.clone());
  assert_eq!(ui.get(), 2);
  drop(rx_drop);
}

#[test]
fn oneshot_bind_ui_wake_races_send_and_drop() {
  let rounds = if cfg!(miri) { 60usize } else { 10_000usize };
  let (req_tx, req_rx) = spsc::bounded_block::<(usize, oneshot::OneshotTx<usize>)>(1);
  let barrier = Arc::new(Barrier::new(2));
  let b_worker = Arc::clone(&barrier);
  let worker = thread::spawn(move || {
    while let Ok((round, tx)) = req_rx.recv() {
      b_worker.wait();
      if round % 2 == 0 {
        let _ = tx.send(round);
      } else {
        drop(tx);
      }
    }
  });

  for round in 0..rounds {
    let ui = CountingUi::new();
    let (tx, mut rx) = oneshot::channel::<usize>();
    assert!(
      req_tx.try_send((round, tx)).is_ok(),
      "round {round}: failed to hand tx to worker"
    );
    barrier.wait();
    let _gate = rx.bind_ui_wake(ui.clone());
    // Spin briefly only when `bind_ui_wake` armed before `tx` exited.
    while ui.get() == 0 {
      thread::yield_now();
    }
    assert_eq!(
      ui.get(),
      1,
      "round {round}: UiWakeAdapter must fire exactly once"
    );
    if round % 2 == 0 {
      assert_eq!(rx.try_recv(), Ok(round));
    } else {
      assert_eq!(rx.try_recv(), Err(TryRecvErr::Closed));
    }
  }
  drop(req_tx);
  assert!(worker.join().is_ok(), "worker panicked");
}
