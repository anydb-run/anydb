use core::cell::RefCell;
use std::{
  env, error,
  ffi::OsString,
  fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use sd_reload::{Error as ReloadErr, GracefulReload, ListenFd, Result as ReloadRes, Signal};

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_if125_{tag}_{}_{}", process::id(), nanos));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

#[derive(Default)]
pub(super) struct MockState {
  pub(super) pending: Option<Signal>,
  pub(super) install_cnt: u32,
  pub(super) ready_cnt: u32,
  pub(super) reloading_cnt: u32,
  pub(super) stopping_cnt: u32,
  pub(super) status_li: Vec<String>,
  pub(super) reexec_li: Vec<(PathBuf, Vec<OsString>)>,
  pub(super) fail_reexec: bool,
}

#[derive(Clone, Default)]
pub(super) struct MockReload {
  pub(super) state: Rc<RefCell<MockState>>,
}

impl MockReload {
  pub(super) fn with_signal(sig: Signal) -> Self {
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
    state
      .reexec_li
      .push((bin_path.to_path_buf(), arg_li.to_vec()));
    if state.fail_reexec {
      return Err(ReloadErr::Io(io::Error::other("simulated execve failure")));
    }
    Ok(())
  }
}
