//! Integration tests bridging `hio_signal` watches onto `hio_chan` receivers.
#![cfg(feature = "chan")]

use std::{io, rc::Rc};

use hio_chan::{RecvErr, mpsc};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_signal::{
  ControlEvent, SignalError, watch_chan, watch_control_chan, watch_shutdown_all_close,
  watch_shutdown_close, watch_to_chan,
};
use hio_trait::{DriverCfg, SignalKind, SignalSet};

/// Mock driver paired with its single-core executor.
type Setup = (Rc<MockDriver>, Executor<MockDriver, Rc<MockDriver>>);

/// Builds a mock driver and paired single-core executor.
fn setup() -> Setup {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  (driver, exec)
}

#[test]
fn watch_chan_delivers_and_disarms_when_rx_drops() {
  let (driver, exec) = setup();
  let (watch, mut rx) =
    exec.block_on(async { watch_chan(Rc::clone(&driver), SignalSet::INTERRUPT).expect("watch") });
  driver.inject_signal(SignalKind::Interrupt);
  let first = exec.block_on(async { rx.recv().await }).expect("first");
  driver.inject_signal(SignalKind::Interrupt);
  let second = exec.block_on(async { rx.recv().await }).expect("second");
  assert_eq!(first, SignalKind::Interrupt);
  assert_eq!(second, SignalKind::Interrupt);

  drop(rx);
  driver.inject_signal(SignalKind::Interrupt);
  exec.ctx().drive_until_idle();
  assert!(
    watch.is_finished(),
    "dropping AsyncRx should stop the forwarding watch task"
  );
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn watch_to_chan_rejects_outside_runtime_cleanly() {
  let (driver, _exec) = setup();
  let (tx, _rx) = mpsc::unbounded_async();
  let err = watch_to_chan(Rc::clone(&driver), SignalSet::INTERRUPT, tx)
    .err()
    .expect("missing executor should error");
  assert!(matches!(err, SignalError::NoRuntime));
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn shutdown_close_broadcasts_across_clones() {
  let (driver, exec) = setup();
  let (res_a, res_b, res_all) = exec.block_on(async {
    let (_watch, rx_a) = watch_shutdown_close(Rc::clone(&driver)).expect("shutdown close");
    let rx_b = rx_a.clone();
    let (_watch_all, rx_all) =
      watch_shutdown_all_close(Rc::clone(&driver)).expect("shutdown_all close");

    driver.inject_signal(SignalKind::Terminate);
    let a = rx_a.recv().await;
    let b = rx_b.recv().await;
    let all = rx_all.recv().await;
    (a, b, all)
  });
  assert_eq!(res_a, Err(RecvErr::Closed));
  assert_eq!(res_b, Err(RecvErr::Closed));
  assert_eq!(res_all, Err(RecvErr::Closed));
}

#[test]
fn shutdown_close_broadcasts_on_backend_error() {
  let (driver, exec) = setup();
  let (watch, rx) =
    exec.block_on(async { watch_shutdown_close(Rc::clone(&driver)).expect("shutdown close") });
  driver.inject_signal_err(SignalKind::Terminate, io::ErrorKind::Other);
  assert_eq!(
    exec.block_on(async { rx.recv().await }),
    Err(RecvErr::Closed)
  );
  exec.ctx().drive_until_idle();
  assert!(
    watch.is_finished(),
    "a backend error must end the watch task"
  );
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn watch_control_chan_forwards_reload_and_shutdown_in_order() {
  let (driver, exec) = setup();
  let (watch, mut rx) =
    exec.block_on(async { watch_control_chan(Rc::clone(&driver)).expect("control chan") });
  driver.inject_signal(SignalKind::Hangup);
  let ev1 = exec.block_on(async { rx.recv().await }).expect("reload");
  driver.inject_signal(SignalKind::Terminate);
  let ev2 = exec.block_on(async { rx.recv().await }).expect("shutdown");
  assert_eq!(ev1, ControlEvent::Reload);
  assert_eq!(ev2, ControlEvent::Shutdown(SignalKind::Terminate));

  drop(rx);
  driver.inject_signal(SignalKind::Hangup);
  exec.ctx().drive_until_idle();
  assert!(watch.is_finished());
}

#[test]
fn forward_applies_backpressure_on_bounded_chan() {
  let (driver, exec) = setup();
  let (tx, mut rx) = mpsc::bounded_async(1);
  let watch = exec.block_on(async {
    watch_to_chan(Rc::clone(&driver), SignalSet::INTERRUPT, tx).expect("watch")
  });
  driver.inject_signal(SignalKind::Interrupt);
  exec.ctx().drive_until_idle();
  assert!(
    !watch.is_finished(),
    "a full bounded queue must suspend the bridge instead of ending it"
  );

  driver.inject_signal(SignalKind::Interrupt);
  exec.ctx().drive_until_idle();
  assert!(!watch.is_finished());
  assert_eq!(
    exec.block_on(async { rx.recv().await }).expect("first"),
    SignalKind::Interrupt
  );
  assert_eq!(
    exec.block_on(async { rx.recv().await }).expect("second"),
    SignalKind::Interrupt
  );
  assert!(!watch.is_finished());
}
