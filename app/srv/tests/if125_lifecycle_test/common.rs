use core::cell::RefCell;
#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::{
  env, error,
  ffi::OsString,
  fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "role-obj")]
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "role-obj")]
use hio::PlatDriver;
#[cfg(feature = "role-obj")]
use hio_quic_plain::PlainConn;
#[cfg(feature = "role-obj")]
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask, RpcClient};
use sd_reload::{Error as ReloadErr, GracefulReload, ListenFd, Result as ReloadRes, Signal};

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
#[cfg(feature = "role-obj")]
pub(super) fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}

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
