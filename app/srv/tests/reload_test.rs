use std::{
  cell::{Cell, RefCell},
  env,
  error::Error,
  ffi::OsString,
  fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Duration,
};

use anydb_net::Shutdown;
use anydb_srv::{
  reload::{ConfReloadGuard, ReloadCfg, ReloadController, ReloadOutcome},
  role::CompiledRoleMask,
};
use hio::Runtime;
use sd_reload::{
  Error as ReloadErr, GracefulReload, ListenFd, Result as ReloadRes, Signal, WarnReload,
};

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
    state
      .reexec_li
      .push((bin_path.to_path_buf(), arg_li.to_vec()));
    if state.fail_reexec {
      return Err(ReloadErr::Io(io::Error::other("exec failed")));
    }
    Ok(())
  }
}

fn sample_cfg(drain_timeout: Duration) -> ReloadCfg {
  ReloadCfg {
    bin_path: PathBuf::from("/opt/bin/anydbd"),
    arg_li: vec![OsString::from("--conf-dir"), OsString::from("/etc/anydb")],
    drain_timeout,
  }
}

#[test]
fn warn_reload_boot_and_poll_do_not_panic() {
  let ctrl = ReloadController::new(WarnReload, sample_cfg(Duration::from_millis(50)));
  ctrl.arm().unwrap();
  assert!(!ctrl.notify_ready("ready").unwrap());
  assert_eq!(ctrl.poll_once(|| Ok(())), ReloadOutcome::Idle);
  assert!(!ctrl.gate().is_draining());
}

#[test]
fn reload_drain_timeout_and_prepare_failure_recovers_gate() {
  let mock = MockReload::with_signal(Signal::Reload);
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(15)));
  ctrl.arm().unwrap();
  assert!(ctrl.notify_ready("ready").unwrap());

  let _in_flight = ctrl.gate().enter().expect("gate starts open");
  let outcome = ctrl.poll_once(|| Err(ReloadErr::Io(io::Error::other("handoff failed"))));
  assert!(matches!(outcome, ReloadOutcome::ReloadAborted(_)));

  // Drain gate is reopened so new traffic continues uninterrupted.
  assert!(!ctrl.gate().is_draining());
  assert!(ctrl.gate().enter().is_some());

  let state = mock.state.borrow();
  assert_eq!(state.install_cnt, 1);
  assert_eq!(state.reloading_cnt, 1);
  assert_eq!(state.ready_cnt, 1);
  assert!(state.reexec_li.is_empty());
}

#[test]
fn reload_reexec_failure_cancels_drain_and_stays_online() {
  let mock = MockReload::with_signal(Signal::Reload);
  mock.state.borrow_mut().fail_reexec = true;
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(50)));
  ctrl.arm().unwrap();
  assert!(ctrl.notify_ready("ready").unwrap());

  let outcome = ctrl.poll_once(|| Ok(()));
  assert!(matches!(outcome, ReloadOutcome::ReloadAborted(_)));
  assert!(!ctrl.gate().is_draining());

  let state = mock.state.borrow();
  assert_eq!(state.reloading_cnt, 1);
  assert_eq!(state.ready_cnt, 1);
  assert_eq!(state.reexec_li.len(), 1);
}

#[test]
fn reload_success_begins_drain_and_invokes_handoff() {
  let mock = MockReload::with_signal(Signal::Reload);
  let ctrl = ReloadController::new(mock.clone(), sample_cfg(Duration::from_millis(500)));
  let _guard = ctrl.gate().enter().expect("gate starts open");
  let saw_in_flight = Cell::new(0);

  let outcome = ctrl.poll_once(|| {
    saw_in_flight.set(ctrl.gate().in_flight());
    Ok(())
  });

  assert_eq!(outcome, ReloadOutcome::Reloaded);
  assert_eq!(saw_in_flight.get(), 1);
  assert!(ctrl.gate().is_draining());
  let state = mock.state.borrow();
  assert_eq!(state.reexec_li.len(), 1);
  assert_eq!(state.reexec_li[0].0, PathBuf::from("/opt/bin/anydbd"));
  assert_eq!(
    state.reexec_li[0].1,
    vec![OsString::from("--conf-dir"), OsString::from("/etc/anydb")]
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

fn temp_conf_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let dir = env::temp_dir().join(format!("anydb-srv-reload-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn write_reload_conf(
  dir: &Path,
  node_id: u32,
  shard_count: u32,
  grace_ms: u64,
  ec: &str,
) -> Result<(), Box<dyn Error>> {
  fs::write(
    dir.join("node.nt"),
    format!(
      concat!(
        "node_id: {id}\n",
        "data_dir: {data}\n",
        "admin_listen: 127.0.0.1:19100\n",
        "peer_listen: 127.0.0.1:19200\n",
        "shutdown_grace_ms: {grace}\n",
        "kv_enabled: false\n",
        "consensus_enabled: false\n",
        "consensus:\n",
        "  cluster_id: 11\n",
        "  shard_count: {shards}\n",
      ),
      id = node_id,
      data = dir.join("data").display(),
      grace = grace_ms,
      shards = shard_count,
    ),
  )?;
  fs::write(
    dir.join("obj.nt"),
    format!(
      "enabled: true\npool_li:\n  - name: hot\n    ec: {ec}\nnvme_li:\n  - path: {}\n",
      dir.join("nvme0").display()
    ),
  )?;
  Ok(())
}

#[test]
fn sighup_conf_dir_rejects_immutable_changes_without_draining_or_reexec()
-> Result<(), Box<dyn Error>> {
  let dir = temp_conf_dir("immutable")?;
  write_reload_conf(&dir, 7, 64, 5000, "1+2")?;
  let arg_li = vec![OsString::from("--conf-dir"), dir.as_os_str().to_os_string()];
  let mask = CompiledRoleMask {
    obj: true,
    ..CompiledRoleMask::current()
  };
  let guard = ConfReloadGuard::capture(dir.clone(), arg_li.clone(), mask)?;

  // Whitelisted tuning edit (`shutdown_grace_ms`) succeeds and triggers reexec.
  write_reload_conf(&dir, 7, 64, 9000, "1+2")?;
  let ok_mock = MockReload::with_signal(Signal::Reload);
  let ok_ctrl = ReloadController::new(
    ok_mock.clone(),
    ReloadCfg {
      bin_path: PathBuf::from("/opt/bin/anydbd"),
      arg_li: arg_li.clone(),
      drain_timeout: Duration::from_millis(50),
    },
  )
  .with_conf_reload_guard(guard.clone());
  assert_eq!(ok_ctrl.poll_once(|| Ok(())), ReloadOutcome::Reloaded);
  assert_eq!(ok_mock.state.borrow().reexec_li.len(), 1);

  // Immutable changes (`node_id`, `shard_count`, `K+M`) abort before drain or reexec.
  for (node_id, shard_count, ec, needle) in [
    (8, 64, "1+2", "node_id"),
    (7, 128, "1+2", "consensus.shard_count"),
    (7, 64, "4+2", "obj.pool_li.ec"),
  ] {
    write_reload_conf(&dir, node_id, shard_count, 9000, ec)?;
    let mock = MockReload::with_signal(Signal::Reload);
    let ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: arg_li.clone(),
        drain_timeout: Duration::from_millis(50),
      },
    )
    .with_conf_reload_guard(guard.clone());
    let outcome = ctrl.poll_once(|| Ok(()));
    assert!(
      matches!(&outcome, ReloadOutcome::ReloadAborted(msg) if msg.contains(needle)),
      "expected ReloadAborted containing `{needle}`, got {outcome:?}"
    );
    assert!(!ctrl.gate().is_draining());
    assert!(mock.state.borrow().reexec_li.is_empty());
    assert_eq!(mock.state.borrow().reloading_cnt, 0);
  }

  // Async signal path also rejects immutable changes before draining or reexec.
  write_reload_conf(&dir, 8, 64, 9000, "1+2")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mock = MockReload::default();
    let ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li,
        drain_timeout: Duration::from_millis(50),
      },
    )
    .with_conf_reload_guard(guard);
    let stop = Shutdown::new();
    let out = ctrl
      .handle_signal_async(Signal::Reload, &stop, &[], || 0, |_, _, _| async { Ok(()) })
      .await;
    assert!(matches!(out, ReloadOutcome::ReloadAborted(ref msg) if msg.contains("node_id")));
    assert!(!ctrl.gate().is_draining());
    assert_eq!(mock.state.borrow().reloading_cnt, 0);
  }));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
