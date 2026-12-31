//! ShutdownFlag and cross-thread wait tests.

use super::*;

#[test]
fn shutdown_flag_records_kind_across_threads() {
  let (driver, exec) = setup();
  let flag = ShutdownFlag::new();
  let probe = flag.clone();
  let poller = thread::spawn(move || {
    let start = Instant::now();
    while !probe.hit() {
      if start.elapsed() > Duration::from_secs(10) {
        return None;
      }
      thread::sleep(Duration::from_millis(1));
    }
    probe.kind()
  });

  let watch = exec.block_on(async {
    flag
      .watch_shutdown(Rc::clone(&driver))
      .expect("the mock backend delivers shutdown signals")
  });
  driver.inject_signal(SignalKind::Terminate);
  // The watch task is already armed, so driving it consumes the delivery.
  exec.ctx().drive_until_idle();
  assert_eq!(
    flag.kind(),
    Some(SignalKind::Terminate),
    "the latch records the delivered kind"
  );

  let seen = poller.join().expect("the poller finishes");
  assert_eq!(seen, Some(SignalKind::Terminate));
  drop(watch);
}

#[test]
fn manual_set_and_reset_control_the_latch() {
  let flag = ShutdownFlag::new();
  assert!(!flag.hit());
  assert_eq!(flag.kind(), None);
  flag.set();
  assert!(flag.hit());
  assert_eq!(flag.kind(), None, "a manual set records no kind");
  flag.set_kind(SignalKind::Hangup);
  assert_eq!(
    flag.kind(),
    None,
    "the first cause wins, so a later kind cannot replace a manual set"
  );
  flag.reset();
  assert!(!flag.hit());
  assert_eq!(flag.kind(), None);
  flag.set_kind(SignalKind::Hangup);
  assert_eq!(flag.kind(), Some(SignalKind::Hangup));
  // A second delivery, and a manual request after it, leave the recorded kind.
  flag.set_kind(SignalKind::Terminate);
  flag.set();
  assert_eq!(
    flag.kind(),
    Some(SignalKind::Hangup),
    "the kind that started the shutdown survives every later cause"
  );
  flag.reset();
  assert!(!flag.hit());
}

#[test]
fn concurrent_set_kind_keeps_one_cause() {
  const WRITER_N: usize = 4;
  const KIND_LI: [SignalKind; WRITER_N] = [
    SignalKind::Interrupt,
    SignalKind::Terminate,
    SignalKind::Hangup,
    SignalKind::Quit,
  ];

  let flag = ShutdownFlag::new();
  let go = Barrier::new(WRITER_N);
  thread::scope(|scope| {
    for &kind in &KIND_LI {
      let flag = flag.clone();
      let go = &go;
      scope.spawn(move || {
        // The writers race on one latch, so exactly the kind that wins the first
        // compare-exchange is recorded.
        let _ = go.wait();
        flag.set_kind(kind);
      });
    }
  });

  assert!(flag.hit());
  let recorded = flag.kind().expect("a signal always records its kind");
  assert!(
    KIND_LI.contains(&recorded),
    "the latch records one of the delivered kinds"
  );
  // Every later cause is ignored, so the recorded kind never changes again.
  flag.set_kind(SignalKind::User1);
  flag.set();
  assert_eq!(flag.kind(), Some(recorded));
}

#[test]
fn watch_without_runtime_returns_no_runtime_and_disarms() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let flag = ShutdownFlag::new();

  match flag.watch_shutdown(Rc::clone(&driver)) {
    Ok(_) => panic!("a missing runtime must be rejected"),
    Err(err) => assert!(matches!(err, SignalError::NoRuntime)),
  }
  assert_eq!(
    driver.signal_armed_set(),
    SignalSet::EMPTY,
    "the failed arming leaves no watch behind"
  );
  assert!(!flag.hit());

  match watch_with(Rc::clone(&driver), SignalSet::INTERRUPT, |_| {}) {
    Ok(_) => panic!("a missing runtime must be rejected"),
    Err(err) => assert!(matches!(err, SignalError::NoRuntime)),
  }
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn cancel_releases_the_armed_kind() {
  let (driver, exec) = setup();
  let flag = ShutdownFlag::new();
  let watch = exec.block_on(async { flag.watch_shutdown(Rc::clone(&driver)).expect("armed") });
  assert_eq!(driver.signal_armed_set(), SignalSet::TERM);

  watch.cancel();
  assert!(!watch.is_finished());
  exec.ctx().drive_until_idle();
  assert!(watch.is_finished());
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn abort_releases_the_armed_kind() {
  let (driver, exec) = setup();
  let flag = ShutdownFlag::new();
  let watch = exec.block_on(async { flag.watch_shutdown(Rc::clone(&driver)).expect("armed") });
  assert_eq!(driver.signal_armed_set(), SignalSet::TERM);

  watch.abort();
  exec.ctx().drive_until_idle();
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn shutdown_watches_only_the_supported_subset() {
  let (driver, exec) = setup();
  driver.set_signal_cap(SignalSet::INTERRUPT);
  let flag = ShutdownFlag::new();
  let watch = exec.block_on(async { flag.watch_shutdown(Rc::clone(&driver)).expect("subset") });
  assert_eq!(driver.signal_armed_set(), SignalSet::INTERRUPT);

  // A kind outside the supported subset never reaches the watch.
  driver.inject_signal(SignalKind::Terminate);
  exec.ctx().drive_until_idle();
  assert!(!flag.hit());

  driver.inject_signal(SignalKind::Interrupt);
  exec.ctx().drive_until_idle();
  assert_eq!(flag.kind(), Some(SignalKind::Interrupt));
  drop(watch);
}

#[test]
fn empty_backend_rejects_every_shutdown_watch() {
  let (driver, _exec) = setup();
  driver.set_signal_cap(SignalSet::EMPTY);
  let flag = ShutdownFlag::new();
  match flag.watch_shutdown(Rc::clone(&driver)) {
    Ok(_) => panic!("no supported shutdown kind"),
    Err(err) => assert!(matches!(err, SignalError::Unsupported)),
  }
  match Signal::shutdown(Rc::clone(&driver)) {
    Ok(_) => panic!("no supported shutdown kind"),
    Err(err) => assert!(matches!(err, SignalError::Unsupported)),
  }
  assert_eq!(driver.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn error_maps_onto_io_error() {
  let err = IoError::from(io::Error::from(SignalError::EmptySet));
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = IoError::from(io::Error::from(SignalError::Unsupported));
  assert_eq!(err.kind(), io::ErrorKind::Unsupported);
  let err = IoError::from(io::Error::from(SignalError::NoRuntime));
  assert_eq!(err.kind(), io::ErrorKind::Other);
  // A backend error keeps its payload and kind.
  let err = IoError::from(io::Error::from(SignalError::Io(io::Error::from(
    io::ErrorKind::BrokenPipe,
  ))));
  assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
}

#[test]
fn shutdown_wait_resolves_immediately_when_already_set() {
  let (_driver, exec) = setup();
  let flag = ShutdownFlag::new();
  flag.set();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut wait_fut = flag.wait();
  assert_eq!(Pin::new(&mut wait_fut).poll(&mut cx), Poll::Ready(()));
  drop(wait_fut);
  exec.block_on(async {
    flag.wait().await;
  });
}

#[test]
fn shutdown_wait_wakes_across_threads_without_polling() {
  let (_driver, exec) = setup();
  let flag = ShutdownFlag::new();
  let remote = flag.clone();
  let ready = Rc::new(Cell::new(false));
  let start = Instant::now();

  let waiter_ready = Rc::clone(&ready);
  let flag_wait = flag.clone();
  let fut = async move {
    waiter_ready.set(true);
    flag_wait.wait().await;
  };

  let barrier = Barrier::new(2);
  thread::scope(|scope| {
    scope.spawn(|| {
      barrier.wait();
      thread::sleep(Duration::from_millis(15));
      remote.set_kind(SignalKind::Terminate);
    });
    barrier.wait();
    exec.block_on(fut);
  });

  assert!(ready.get());
  assert!(flag.hit());
  assert_eq!(flag.kind(), Some(SignalKind::Terminate));
  assert!(start.elapsed() < Duration::from_secs(2));
}

#[test]
fn shutdown_wait_wakes_multiple_concurrent_waiters() {
  let (_driver, exec) = setup();
  let flag = ShutdownFlag::new();
  let done = Rc::new(Cell::new(0usize));

  let mut tasks = Vec::new();
  for _ in 0..4 {
    let f = flag.clone();
    let d = Rc::clone(&done);
    tasks.push(exec.spawn(async move {
      f.wait().await;
      d.set(d.get() + 1);
    }));
  }

  let trigger = flag.clone();
  let done_check = Rc::clone(&done);
  let t = exec.spawn(async move {
    yield_now().await;
    yield_now().await;
    assert_eq!(
      done_check.get(),
      0,
      "waiters must stay parked until ShutdownFlag::set"
    );
    trigger.set();
  });

  exec.block_on(async {
    t.await.expect("trigger task");
    for task in tasks {
      task.await.expect("waiter task");
    }
  });
  assert_eq!(done.get(), 4);
}

#[test]
fn shutdown_wait_cancel_and_reset_keep_semantics() {
  let (_driver, exec) = setup();
  let flag = ShutdownFlag::new();

  let mut cancelled = flag.wait();
  let mut survivor = flag.wait();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  assert!(Pin::new(&mut cancelled).poll(&mut cx).is_pending());
  assert!(Pin::new(&mut survivor).poll(&mut cx).is_pending());
  drop(cancelled);

  flag.set();
  // Even after reset(), an already-woken waiter finishes instead of hanging.
  flag.reset();
  assert_eq!(Pin::new(&mut survivor).poll(&mut cx), Poll::Ready(()));

  // New wait after reset blocks until next set(), without spurious ready state.
  let mut wait_again = flag.wait();
  assert!(Pin::new(&mut wait_again).poll(&mut cx).is_pending());
  drop(wait_again);

  let fired = Rc::new(Cell::new(false));
  let fired_in = Rc::clone(&fired);
  let flag_set = flag.clone();
  let trigger = exec.spawn(async move {
    yield_now().await;
    assert!(!flag_set.hit());
    fired_in.set(true);
    flag_set.set();
  });
  exec.block_on(async {
    flag.wait().await;
    assert!(
      fired.get(),
      "wait must not resolve before post-reset set() fires"
    );
    trigger.await.expect("post-reset trigger task");
  });
  assert!(flag.hit());
}
