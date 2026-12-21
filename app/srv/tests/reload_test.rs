use std::{
  cell::{Cell, RefCell},
  ffi::OsString,
  io,
  path::{Path, PathBuf},
  rc::Rc,
  thread,
  time::Duration,
};

use anydb_srv::reload::{ReloadCfg, ReloadController, ReloadOutcome};
use sd_reload::{Error as ReloadErr, GracefulReload, ListenFd, Result as ReloadRes, Signal, WarnReload};

#[derive(Default)]
struct MockState {
  pending: Option<Signal>,
  install_cnt: u32,
  ready_cnt: u32,
  reloading_cnt: u32,
  stopping_cnt: u32,
  status_li: Vec<String>,
  reexec_li: Vec<(PathBuf, Vec<OsString>)>,
  fail_reexec: bool,
}

#[derive(Clone, Default)]
struct MockReload {
  state: Rc<RefCell<MockState>>,
}

impl MockReload {
  fn with_signal(sig: Signal) -> Self {
    let mock = Self::default();
    mock.state.borrow_mut().pending = Some(sig);
    mock
  }
}

impl GracefulReload for MockReload {
  fn install_signals(&self) -> ReloadRes<()> {
    self.state.borrow_mut().install_cnt += 1;
    Ok(())
  }

  fn poll_signal(&self) -> Option<Signal> {
    self.state.borrow().pending
  }

  fn take_signal(&self) -> Option<Signal> {
    self.state.borrow_mut().pending.take()
  }

  fn clear_signal(&self) {
    self.state.borrow_mut().pending = None;
  }

  fn notify_ready(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().ready_cnt += 1;
    Ok(true)
  }

  fn notify_reloading(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().reloading_cnt += 1;
    Ok(true)
  }

  fn notify_stopping(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().stopping_cnt += 1;
    Ok(true)
  }

  fn notify_status(&self, text: &str) -> ReloadRes<bool> {
    self.state.borrow_mut().status_li.push(text.to_owned());
    Ok(true)
  }

  fn notify_watchdog(&self) -> ReloadRes<bool> {
    Ok(true)
  }

  fn listen_fd_li(&self) -> Vec<ListenFd> {
    Vec::new()
  }

  fn reexec(&self, bin_path: &Path, arg_li: &[OsString]) -> ReloadRes<()> {
    let mut state = self.state.borrow_mut();
    state.reexec_li.push((bin_path.to_path_buf(), arg_li.to_vec()));
    if state.fail_reexec {
      return Err(ReloadErr::Io(io::Error::other("exec failed")));
    }
    Ok(())
  }
}

fn sample_cfg(drain_timeout: Duration) -> ReloadCfg {
  ReloadCfg {
    bin_path: PathBuf::from("/opt/bin/anydbd"),
    arg_li: vec![OsString::from("--config"), OsString::from("/etc/anydb.nt")],
    drain_timeout,
  }
}

#[test]
fn warn_reload_boot_and_poll_do_not_panic() {
  let ctrl = ReloadController::new(WarnReload, sample_cfg(Duration::from_millis(50)));
  assert!(!ctrl.arm_and_ready("ready").unwrap());
  assert_eq!(ctrl.poll_once(|| Ok(())), ReloadOutcome::Idle);
  assert!(!ctrl.gate().is_draining());
}

#[test]
fn reload_drain_timeout_and_prepare_failure_recovers_gate() {
  let mock = MockReload::with_signal(Signal::Reload);
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(15)));
  assert!(ctrl.arm_and_ready("ready").unwrap());

  let _in_flight = ctrl.gate().enter().expect("gate starts open");
  let outcome = ctrl.poll_once(|| Err(ReloadErr::Io(io::Error::other("handoff failed"))));
  assert!(matches!(outcome, ReloadOutcome::ReloadAborted(_)));

  // Drain gate is reopened so new traffic continues uninterrupted.
  assert!(!ctrl.gate().is_draining());
  assert!(ctrl.gate().enter().is_some());

  let state = mock.state.borrow();
  assert_eq!(state.install_cnt, 1);
  assert_eq!(state.reloading_cnt, 1);
  assert_eq!(state.ready_cnt, 2);
  assert!(state.reexec_li.is_empty());
}

#[test]
fn reload_reexec_failure_cancels_drain_and_stays_online() {
  let mock = MockReload::with_signal(Signal::Reload);
  mock.state.borrow_mut().fail_reexec = true;
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(50)));
  assert!(ctrl.arm_and_ready("ready").unwrap());

  let outcome = ctrl.poll_once(|| Ok(()));
  assert!(matches!(outcome, ReloadOutcome::ReloadAborted(_)));
  assert!(!ctrl.gate().is_draining());

  let state = mock.state.borrow();
  assert_eq!(state.reloading_cnt, 1);
  assert_eq!(state.ready_cnt, 2);
  assert_eq!(state.reexec_li.len(), 1);
}

#[test]
fn reload_success_waits_for_inflight_guard_and_invokes_handoff() {
  let mock = MockReload::with_signal(Signal::Reload);
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(500)));
  let guard = ctrl.gate().enter().expect("gate starts open");
  let saw_zero = Cell::new(false);

  let outcome = thread::scope(|scope| {
    let releaser = scope.spawn(move || {
      thread::sleep(Duration::from_millis(20));
      drop(guard);
    });
    let res = ctrl.poll_once(|| {
      saw_zero.set(ctrl.gate().in_flight() == 0);
      Ok(())
    });
    releaser.join().unwrap();
    res
  });

  assert_eq!(outcome, ReloadOutcome::Reloaded);
  assert!(saw_zero.get());
  let state = mock.state.borrow();
  assert_eq!(state.reexec_li.len(), 1);
  assert_eq!(state.reexec_li[0].0, PathBuf::from("/opt/bin/anydbd"));
  assert_eq!(
    state.reexec_li[0].1,
    vec![OsString::from("--config"), OsString::from("/etc/anydb.nt")]
  );
}

#[test]
fn shutdown_signal_notifies_stopping_and_drains() {
  let mock = MockReload::with_signal(Signal::Shutdown);
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(50)));
  assert_eq!(ctrl.poll_once(|| Ok(())), ReloadOutcome::Shutdown);
  assert!(ctrl.gate().is_draining());
  assert_eq!(mock.state.borrow().stopping_cnt, 1);
}
