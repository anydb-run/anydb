//! End-to-end tests through `hio::chan` across OS threads, `Executor`, `Select`, `Multiplex`, and `UiWakeAdapter`.

#![cfg(feature = "chan")]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use core::time::Duration;
use std::thread;

use hio::chan::{MAsyncTx, Multiplex, Select, SelectMode, SendTimeoutErr, mpmc, mpsc, spsc};
use hio_exec::{Executor, UiWakeBridge};
use hio_mock::MockPlatform;
use hio_trait::{DriverCfg, Platform, UiWakeAdapter};

#[derive(Clone)]
struct UiSpy(MAsyncTx<mpsc::Seg<()>>);

impl UiWakeAdapter for UiSpy {
  fn wake_ui(&self) {
    let _ = self.0.try_send(());
  }
}

#[test]
fn chan_facade_e2e_pipeline_select_mux_and_ui_wake() {
  // Hybrid blocking OS thread <-> async `Executor` + `Select` + `Multiplex`.
  let (tx1, rx1) = mpsc::bounded_block_async::<usize>(4);
  let (tx2, rx2) = spsc::bounded_async::<usize>(4);
  tx2.try_send(50).expect("tx2 init");
  drop(tx2);

  let (drv, _w) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock drv");
  let exec = Executor::new(drv);
  let (ui_tx, _ui_rx) = mpsc::unbounded_async::<()>();
  let spy = UiSpy(ui_tx);
  exec.set_ui_wake(UiWakeBridge::new(spy.clone()));
  let _gate = rx1.bind_ui_wake(spy.clone());

  let h = thread::spawn(move || {
    for i in 1..=10usize {
      tx1.send(i).expect("blocking thread send");
    }
  });

  let total = exec.block_on(async move {
    let mut sel = Select::new(SelectMode::Rr);
    let i1 = sel.add(&rx1).expect("add");
    let i2 = sel.add(&rx2).expect("add");
    let mut sum = 0usize;
    while let Ok(tok) = sel.select_async().await {
      if tok.slot_idx() == i1 {
        sum += tok.recv(&rx1);
      } else if tok.slot_idx() == i2 {
        sum += tok.recv(&rx2);
      }
    }
    sum
  });
  h.join().expect("prod join");
  assert_eq!(total, 50 + (1..=10).sum::<usize>());

  // Multiplex weighted stream drain + async `send_timeout` wheel recovery.
  let mut mux: Multiplex<mpmc::Ring<usize>> = Multiplex::new();
  let mtx = mux.bounded_tx(4);
  let mth = thread::spawn(move || {
    for i in 1..=4usize {
      mtx.send(i * 10).expect("mux send");
    }
  });
  let mux_sum = exec.block_on(async move {
    let mut s = 0usize;
    while let Ok(v) = mux.recv_async().await {
      s += v;
    }
    s
  });
  mth.join().expect("mux join");
  assert_eq!(mux_sum, 100);

  let (mut btx, brx) = spsc::bounded_async::<&'static str>(1);
  btx.try_send("busy").expect("fill");
  let err = exec.block_on(async move {
    let res = btx.send_timeout("late", Duration::from_millis(2)).await;
    drop(brx);
    res
  });
  assert_eq!(err, Err(SendTimeoutErr::Timeout("late")));
}

#[test]
fn chan_facade_exposes_oneshot_through_module_and_root() {
  use core::num::NonZeroUsize;

  use hio::chan::{
    OneshotRx, OneshotTx,
    oneshot::{self, OneshotPool},
  };

  let (tx, rx) = oneshot::channel::<usize>();
  let tx: OneshotTx<usize> = tx;
  let mut rx: OneshotRx<usize> = rx;
  tx.send(7).expect("root path send");
  assert_eq!(
    rx.recv_timeout(Duration::from_secs(1))
      .expect("root path recv"),
    7
  );

  let pool = OneshotPool::<usize>::new(NonZeroUsize::new(2).expect("nonzero cap"));
  let (tx, rx) = pool.channel();
  tx.send(9).expect("pool send");
  assert_eq!(rx.recv().expect("pool recv"), 9);
}
