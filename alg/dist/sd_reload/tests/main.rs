use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::{
  env, fs,
  io::{Error, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Duration,
};

use aok::{OK, Void};
use sd_reload::{
  DrainGate, Error as SdError, GracefulReload, Signal, WarnReload, adopt_tcp_listener,
  adopt_udp_socket, clear, install, notify_ready, notify_reloading, notify_status, notify_stopping,
  parse_listen_env, platform, poll, reexec, resolve_reexec_bin_from, take,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn counting_waker() -> (Waker, Rc<Cell<usize>>) {
  fn clone_fn(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` came from `Rc::into_raw`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    let cloned = Rc::clone(&rc);
    let _ = Rc::into_raw(rc);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }
  fn wake_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get() + 1);
  }
  fn wake_by_ref_fn(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `Cell<usize>`.
    let cell = unsafe { &*ptr.cast::<Cell<usize>>() };
    cell.set(cell.get() + 1);
  }
  fn drop_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    unsafe {
      drop(Rc::from_raw(ptr.cast::<Cell<usize>>()));
    }
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let cnt = Rc::new(Cell::new(0_usize));
  let raw = RawWaker::new(Rc::into_raw(Rc::clone(&cnt)).cast(), &VTABLE);
  // SAFETY: `VTABLE` upholds all `RawWaker` ownership rules.
  (unsafe { Waker::from_raw(raw) }, cnt)
}

fn poll_with<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(waker))
}

#[test]
fn drain_gate_async_wakes_without_locks() -> Void {
  let gate = DrainGate::new();
  let g1 = gate.enter().expect("open gate must accept work");
  let g2 = gate.enter().expect("open gate must accept second task");
  assert_eq!(gate.in_flight(), 2);

  let (waker, wake_cnt) = counting_waker();
  let mut fut = pin!(gate.drained());
  assert!(gate.is_draining());
  assert!(gate.enter().is_none());
  assert!(matches!(
    gate.try_drained(),
    Err(SdError::DrainTimeout { remaining: 2 })
  ));
  assert!(poll_with(fut.as_mut(), &waker).is_pending());
  assert_eq!(wake_cnt.get(), 0);

  drop(g1);
  assert_eq!(gate.in_flight(), 1);
  assert_eq!(wake_cnt.get(), 0);
  assert!(poll_with(fut.as_mut(), &waker).is_pending());

  drop(g2);
  assert_eq!(gate.in_flight(), 0);
  assert_eq!(wake_cnt.get(), 1);
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Ready(())));
  assert!(gate.try_drained().is_ok());

  // Reopen and reuse across 100 rounds.
  for _ in 0..100 {
    gate.cancel_drain();
    let g = gate.enter().expect("reopened gate must accept work");
    let mut f = pin!(gate.drained());
    assert!(poll_with(f.as_mut(), &waker).is_pending());
    drop(g);
    assert!(matches!(poll_with(f.as_mut(), &waker), Poll::Ready(())));
  }
  OK
}

#[test]
fn parse_listen_env_matches_pid_and_names() -> Void {
  let li = parse_listen_env(Some("42"), Some("2"), Some("http:metrics"), 42);
  assert_eq!(li.len(), 2);
  assert_eq!(li[0].fd, 3);
  assert_eq!(li[0].name.as_deref(), Some("http"));
  assert_eq!(li[1].fd, 4);
  assert_eq!(li[1].name.as_deref(), Some("metrics"));

  assert!(parse_listen_env(Some("99"), Some("2"), Some("a:b"), 42).is_empty());
  assert!(parse_listen_env(Some("42"), Some("0"), Some("a"), 42).is_empty());
  OK
}

#[test]
fn drain_gate_wait_idle_wakes_on_progress_and_guard_drop() -> Void {
  let gate = DrainGate::new();
  let guard = gate
    .enter()
    .ok_or_else(|| Error::other("open gate must accept work"))?;
  let active = Rc::new(Cell::new(1_usize));
  let active_poll = Rc::clone(&active);
  let (waker, wake_cnt) = counting_waker();
  let mut fut = pin!(gate.wait_idle(move || active_poll.get()));
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Pending));
  assert_eq!(wake_cnt.get(), 0);

  // An external progress notification wakes the waiter so it rechecks the counter.
  gate.notify_idle_progress();
  assert_eq!(wake_cnt.get(), 1);
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Pending));

  active.set(0);
  gate.notify_idle_progress();
  assert_eq!(wake_cnt.get(), 2);
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Pending));

  // Releasing the last in-flight guard wakes the same waiter without polling.
  drop(guard);
  assert_eq!(wake_cnt.get(), 3);
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Ready(())));

  let ready = gate.wait_idle(|| 0);
  let mut ready = pin!(ready);
  assert!(matches!(poll_with(ready.as_mut(), &waker), Poll::Ready(())));
  OK
}

#[test]
fn parse_listen_env_rejects_oom_and_fd_overflow() -> Void {
  assert!(parse_listen_env(Some("123"), Some("2147483647"), None, 123).is_empty());
  let boundary_overflow = (i32::MAX - 2).to_string();
  assert!(parse_listen_env(Some("123"), Some(&boundary_overflow), None, 123).is_empty());
  assert!(parse_listen_env(Some("123"), Some("-1"), None, 123).is_empty());
  assert!(parse_listen_env(Some("123"), Some("999999999999"), None, 123).is_empty());
  assert!(parse_listen_env(Some("123"), Some("1025"), None, 123).is_empty());

  let li16 = parse_listen_env(Some("123"), Some("16"), None, 123);
  assert_eq!(li16.len(), 16);
  assert_eq!(li16[0].fd, 3);
  assert_eq!(li16[15].fd, 18);

  let li_max = parse_listen_env(Some("123"), Some("1024"), None, 123);
  assert_eq!(li_max.len(), 1024);
  assert_eq!(li_max[0].fd, 3);
  assert_eq!(li_max[1023].fd, 1026);
  OK
}

#[cfg(unix)]
#[test]
fn adopt_rejects_unexpected_socket_type_and_sets_nonblocking() -> Void {
  use std::net::{TcpListener, UdpSocket};

  let tcp = TcpListener::bind(("127.0.0.1", 0))?;
  let udp = UdpSocket::bind(("127.0.0.1", 0))?;

  assert!(matches!(
    adopt_tcp_listener(udp.as_raw_fd()),
    Err(SdError::UnexpectedSocketType {
      expected: "SOCK_STREAM",
      ..
    })
  ));
  assert!(matches!(
    adopt_udp_socket(tcp.as_raw_fd()),
    Err(SdError::UnexpectedSocketType {
      expected: "SOCK_DGRAM",
      ..
    })
  ));

  tcp.set_nonblocking(false)?;
  let adopted_tcp = adopt_tcp_listener(tcp.as_raw_fd())?;
  assert_eq!(
    adopted_tcp.accept().unwrap_err().kind(),
    ErrorKind::WouldBlock
  );
  let adopted_udp = adopt_udp_socket(udp.as_raw_fd())?;
  let mut byte = [0_u8; 1];
  assert_eq!(
    adopted_udp.recv_from(&mut byte).unwrap_err().kind(),
    ErrorKind::WouldBlock
  );
  OK
}

#[test]
fn reexec_rejects_missing_binary() -> Void {
  let err = reexec(Path::new("/nonexistent/sd_reload_test_bin"), &[]).unwrap_err();
  assert!(matches!(err, SdError::InvalidBinPath));
  OK
}

#[cfg(unix)]
#[test]
fn notify_delivers_datagrams_and_signal_handler_captures_sighup() -> Void {
  use std::os::unix::net::UnixDatagram;

  let dir = env::temp_dir().join(format!("sd-reload-test-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  let sock_path = dir.join("notify.sock");
  let sock = UnixDatagram::bind(&sock_path)?;
  sock.set_read_timeout(Some(Duration::from_secs(2)))?;

  // SAFETY: single test process sets NOTIFY_SOCKET before calling notify helpers.
  unsafe { env::remove_var("NOTIFY_SOCKET") };
  assert!(!notify_ready()?);

  // SAFETY: this test exclusively sets NOTIFY_SOCKET before calling notify helpers.
  unsafe { env::set_var("NOTIFY_SOCKET", &sock_path) };
  assert!(notify_ready()?);
  assert!(notify_reloading()?);
  assert!(notify_stopping()?);
  assert!(notify_status("serving")?);
  // SAFETY: clears the NOTIFY_SOCKET env var set above once notify calls finish.
  unsafe { env::remove_var("NOTIFY_SOCKET") };

  let mut buf = [0_u8; 256];
  let n = sock.recv(&mut buf)?;
  assert_eq!(&buf[..n], b"READY=1");
  let n = sock.recv(&mut buf)?;
  let reloading = String::from_utf8_lossy(&buf[..n]);
  assert!(reloading.starts_with("RELOADING=1\nMONOTONIC_USEC="));
  let n = sock.recv(&mut buf)?;
  assert_eq!(&buf[..n], b"STOPPING=1");
  let n = sock.recv(&mut buf)?;
  assert_eq!(&buf[..n], b"STATUS=serving");

  let _ = fs::remove_dir_all(&dir);

  clear();
  install()?;
  // SAFETY: installs and raises SIGHUP against this process's own signal handler.
  unsafe {
    libc::raise(libc::SIGHUP);
  }
  assert_eq!(poll(), Some(Signal::Reload));
  assert_eq!(take(), Some(Signal::Reload));
  assert_eq!(poll(), None);
  OK
}

#[test]
fn warn_reload_cancels_drain_and_shuts_down() -> Void {
  let reload = WarnReload;
  reload.install_signals()?;
  assert!(!reload.notify_ready()?);
  assert!(!reload.notify_reloading()?);
  assert!(!reload.notify_stopping()?);
  assert!(!reload.notify_status("ok")?);
  assert!(!reload.notify_watchdog()?);
  assert!(reload.poll_signal().is_none());
  assert!(reload.take_signal().is_none());
  reload.clear_signal();
  assert!(reload.listen_fd_li().is_empty());

  let gate = DrainGate::new();
  let err = reload
    .reload_with_drain(&gate, Path::new("/nonexistent/bin"), &[], || Ok(()))
    .unwrap_err();
  assert!(matches!(err, SdError::UnsupportedPlatform));
  assert!(!gate.is_draining());

  reload.shutdown_with_drain(&gate)?;
  assert!(gate.is_draining());

  let _default = platform();
  OK
}

#[test]
fn drain_gate_wait_draining_wakes_on_begin_drain_without_polling() -> Void {
  let gate = DrainGate::new();
  let guard = gate.enter().expect("open gate must accept work");

  let (waker, wake_cnt) = counting_waker();
  let mut fut = pin!(gate.wait_draining());
  assert!(poll_with(fut.as_mut(), &waker).is_pending());
  // Polling again with the same waker must not duplicate waker notifications.
  assert!(poll_with(fut.as_mut(), &waker).is_pending());
  assert_eq!(wake_cnt.get(), 0);

  // Entering draining wakes `wait_draining` immediately even while work is in flight.
  gate.begin_drain();
  assert_eq!(wake_cnt.get(), 1);
  assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Ready(())));
  assert_eq!(gate.in_flight(), 1);

  // Already-draining gate resolves immediately without registering a waker.
  let (waker2, wake_cnt2) = counting_waker();
  let mut already = pin!(gate.wait_draining());
  assert!(matches!(
    poll_with(already.as_mut(), &waker2),
    Poll::Ready(())
  ));
  assert_eq!(wake_cnt2.get(), 0);

  // Canceling drain returns `wait_draining` to pending until the next `begin_drain`.
  drop(guard);
  gate.cancel_drain();
  let mut reopened = pin!(gate.wait_draining());
  assert!(poll_with(reopened.as_mut(), &waker2).is_pending());
  gate.begin_drain();
  assert_eq!(wake_cnt2.get(), 1);
  assert!(matches!(
    poll_with(reopened.as_mut(), &waker2),
    Poll::Ready(())
  ));
  OK
}

struct ReentrantWakeState {
  gate: DrainGate,
  wake_cnt: Cell<usize>,
  reentrant_pending: Cell<bool>,
  next_fut: RefCell<Option<Pin<Box<dyn Future<Output = ()>>>>>,
  next_waker: Waker,
}

fn make_reentrant_waker(state: Rc<ReentrantWakeState>) -> Waker {
  fn clone_fn(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` came from `Rc::into_raw`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<ReentrantWakeState>()) };
    let cloned = Rc::clone(&rc);
    let _ = Rc::into_raw(rc);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }
  fn trigger(state: &ReentrantWakeState) {
    state.wake_cnt.set(state.wake_cnt.get() + 1);
    state.gate.cancel_drain();
    let mut fut2 = Box::pin(state.gate.wait_draining());
    let pending = fut2
      .as_mut()
      .poll(&mut Context::from_waker(&state.next_waker))
      .is_pending();
    state.reentrant_pending.set(pending);
    *state.next_fut.borrow_mut() = Some(fut2);
  }
  fn wake_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    let rc = unsafe { Rc::from_raw(ptr.cast::<ReentrantWakeState>()) };
    trigger(&rc);
  }
  fn wake_by_ref_fn(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `ReentrantWakeState`.
    let state = unsafe { &*ptr.cast::<ReentrantWakeState>() };
    trigger(state);
  }
  fn drop_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    unsafe {
      drop(Rc::from_raw(ptr.cast::<ReentrantWakeState>()));
    }
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let raw = RawWaker::new(Rc::into_raw(state).cast(), &VTABLE);
  // SAFETY: `VTABLE` upholds all `RawWaker` ownership rules.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn drain_gate_reentrant_wake_does_not_borrow_panic() -> Void {
  let gate = DrainGate::new();
  let (next_waker, next_wake_cnt) = counting_waker();
  let state = Rc::new(ReentrantWakeState {
    gate: gate.clone(),
    wake_cnt: Cell::new(0),
    reentrant_pending: Cell::new(false),
    next_fut: RefCell::new(None),
    next_waker,
  });
  let waker = make_reentrant_waker(Rc::clone(&state));
  let mut fut1 = pin!(gate.wait_draining());
  assert!(poll_with(fut1.as_mut(), &waker).is_pending());

  // Inside `wake()`, `cancel_drain()` + polling a new `wait_draining()` must not panic.
  gate.begin_drain();
  assert_eq!(state.wake_cnt.get(), 1);
  assert!(state.reentrant_pending.get());
  assert!(!gate.is_draining());
  assert_eq!(next_wake_cnt.get(), 0);

  // Next `begin_drain()` wakes the reentrantly registered waiter.
  gate.begin_drain();
  assert_eq!(next_wake_cnt.get(), 1);
  let mut fut2 = state
    .next_fut
    .borrow_mut()
    .take()
    .expect("reentrant future must be stored");
  let (poll_waker, _) = counting_waker();
  assert!(matches!(
    fut2.as_mut().poll(&mut Context::from_waker(&poll_waker)),
    Poll::Ready(())
  ));
  OK
}

#[test]
fn drain_gate_drop_releases_canceled_wakers_without_unbounded_growth() -> Void {
  let gate = DrainGate::new();
  let guard = gate.enter().expect("open gate");
  let mut wait_cnts = Vec::with_capacity(1000);
  let mut drain_cnts = Vec::with_capacity(1000);

  for _ in 0..1000 {
    let (w1, c1) = counting_waker();
    {
      let mut fut_draining = pin!(gate.wait_draining());
      assert!(poll_with(fut_draining.as_mut(), &w1).is_pending());
      assert_eq!(Rc::strong_count(&c1), 3);
    }
    drop(w1);
    // Dropping the future must immediately release `gate`'s cloned waker.
    assert_eq!(Rc::strong_count(&c1), 1);
    wait_cnts.push(c1);

    let (w2, c2) = counting_waker();
    {
      let mut fut_drained = pin!(gate.drained());
      assert!(poll_with(fut_drained.as_mut(), &w2).is_pending());
      assert_eq!(Rc::strong_count(&c2), 3);
    }
    drop(w2);
    assert_eq!(Rc::strong_count(&c2), 1);
    drain_cnts.push(c2);
    gate.cancel_drain();
  }

  // Triggering both wake paths wakes zero canceled futures.
  gate.begin_drain();
  drop(guard);
  for c in wait_cnts {
    assert_eq!(c.get(), 0);
  }
  for c in drain_cnts {
    assert_eq!(c.get(), 0);
  }
  OK
}

struct TempDirGuard {
  root: PathBuf,
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.root);
  }
}

#[test]
fn resolve_reexec_bin_from_ignores_relative_argv0_and_uses_current_exe() -> Void {
  let tmp_root = env::temp_dir().join(format!("sd-reload-ur2-05-{}", process::id()));
  let _ = fs::remove_dir_all(&tmp_root);
  let decoy_dir = tmp_root.join("decoy");
  let real_dir = tmp_root.join("real/path");
  fs::create_dir_all(&decoy_dir)?;
  fs::create_dir_all(&real_dir)?;
  let _guard = TempDirGuard {
    root: tmp_root.clone(),
  };

  let decoy = decoy_dir.join("anydb");
  fs::write(&decoy, b"decoy-bin")?;
  let real_bin = real_dir.join("anydb");
  fs::write(&real_bin, b"real-bin")?;
  let deleted_exe = real_dir.join("anydb (deleted)");
  let fallback = Path::new("/fallback/anydb");

  // Bare name and relative argv0 must be ignored and resolve `current_exe`.
  assert_eq!(
    resolve_reexec_bin_from(
      None,
      Some(PathBuf::from("anydb")),
      Some(deleted_exe.clone()),
      fallback,
    ),
    real_bin
  );
  assert_eq!(
    resolve_reexec_bin_from(
      None,
      Some(PathBuf::from("./anydb")),
      Some(deleted_exe.clone()),
      fallback,
    ),
    real_bin
  );

  // Absolute argv0 still takes precedence over `current_exe`, including ` (deleted)` paths.
  let abs_deleted_argv0 = decoy_dir.join("anydb (deleted)");
  assert_eq!(
    resolve_reexec_bin_from(
      None,
      Some(decoy.clone()),
      Some(deleted_exe.clone()),
      fallback
    ),
    decoy
  );
  assert_eq!(
    resolve_reexec_bin_from(
      None,
      Some(abs_deleted_argv0),
      Some(deleted_exe.clone()),
      fallback,
    ),
    decoy
  );

  // Existing `cli_bin_path` takes precedence over argv0 and `current_exe`.
  assert_eq!(
    resolve_reexec_bin_from(
      Some(decoy.clone()),
      Some(PathBuf::from("anydb")),
      Some(deleted_exe.clone()),
      fallback,
    ),
    decoy
  );

  // Missing `cli_bin_path` falls through to `current_exe`.
  assert_eq!(
    resolve_reexec_bin_from(
      Some(decoy_dir.join("missing")),
      None,
      Some(deleted_exe),
      fallback,
    ),
    real_bin
  );
  OK
}
